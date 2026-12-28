//! A task whose socket ops always complete immediately should not keep the
//! timers and other tasks from running.

#![cfg(unix)]

use std::{
    io::{Read, Write},
    os::unix::net::UnixStream as StdStream,
    time::{Duration, Instant},
};

use compio_io::{AsyncRead, AsyncWrite};
use compio_net::UnixStream;
use compio_runtime::{spawn, time::sleep};

const LIMIT: Duration = Duration::from_secs(10);

fn pair() -> (UnixStream, StdStream) {
    let (a, b) = StdStream::pair().unwrap();
    (UnixStream::from_std(a).unwrap(), b)
}

/// Run some timers beside a busy task.
async fn run_timers() {
    let start = Instant::now();
    for _ in 0..20 {
        sleep(Duration::from_millis(2)).await;
    }
    let elapsed = start.elapsed();
    assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
}

#[compio_macros::test]
async fn busy_send() {
    let (mut tx, mut rx) = pair();
    let peer = std::thread::spawn(move || {
        let mut buf = vec![0; 65536];
        while rx.read(&mut buf).unwrap() > 0 {}
    });
    let busy = spawn(async move {
        let start = Instant::now();
        let mut buf = vec![1; 64];
        while start.elapsed() < LIMIT {
            (_, buf) = tx.write(buf).await.unwrap();
        }
    });
    run_timers().await;
    drop(busy);
    sleep(Duration::from_millis(1)).await;
    peer.join().unwrap();
}

#[compio_macros::test]
async fn busy_recv() {
    let (mut rx, mut tx) = pair();
    let peer = std::thread::spawn(move || {
        let buf = vec![1; 4096];
        while tx.write_all(&buf).is_ok() {}
    });
    let busy = spawn(async move {
        let start = Instant::now();
        let mut buf = Vec::with_capacity(64);
        while start.elapsed() < LIMIT {
            buf.clear();
            (_, buf) = rx.read(buf).await.unwrap();
        }
    });
    run_timers().await;
    drop(busy);
    sleep(Duration::from_millis(1)).await;
    peer.join().unwrap();
}
