//! Named and anonymous pipes.

#![cfg(unix)]

use std::{
    io::{Read, Write},
    path::PathBuf,
    time::{Duration, Instant},
};

use compio_driver::ProactorBuilder;
use compio_fs::pipe::{OpenOptions, anonymous};
use compio_io::{AsyncReadExt, AsyncWriteExt};
use compio_runtime::{
    Runtime,
    time::{sleep, timeout},
};
use nix::{sys::stat::Mode, unistd::mkfifo};
use tempfile::TempDir;

const SHORT: Duration = Duration::from_millis(50);
const TIMEOUT: Duration = Duration::from_secs(5);

fn fifo() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fifo");
    mkfifo(&path, Mode::S_IRWXU).unwrap();
    (dir, path)
}

fn is_polling() -> bool {
    Runtime::with_current(|r| r.driver_type()).is_polling()
}

#[compio_macros::test]
async fn sender_without_reader() {
    let (_dir, path) = fifo();
    if !is_polling() {
        // io_uring waits for a reader.
        return;
    }
    let res = timeout(TIMEOUT, OpenOptions::new().open_sender(&path)).await;
    let error = res.expect("it should not wait").unwrap_err();
    assert_eq!(
        error.raw_os_error(),
        Some(nix::errno::Errno::ENXIO as i32),
        "{error}"
    );
}

/// The first read waits for a writer, and there is no EOF before that.
#[compio_macros::test]
async fn receiver_without_writer() {
    let (_dir, path) = fifo();
    if !is_polling() {
        // io_uring waits for a writer.
        return;
    }
    let mut rx = timeout(TIMEOUT, OpenOptions::new().open_receiver(&path))
        .await
        .expect("it should not wait")
        .unwrap();
    let read = compio_runtime::spawn(async move {
        let (_, data) = rx.read_to_end(Vec::with_capacity(16)).await.unwrap();
        data
    });
    sleep(SHORT).await;
    assert!(!read.is_finished());

    let mut tx = OpenOptions::new().open_sender(&path).await.unwrap();
    sleep(SHORT).await;
    assert!(!read.is_finished());
    tx.write_all("test").await.unwrap();
    sleep(SHORT).await;
    assert!(!read.is_finished());
    drop(tx);
    if cfg!(target_vendor = "apple") {
        // Neither kqueue nor `poll()` reports EOF of a FIFO.
        return;
    }
    let data = timeout(TIMEOUT, read).await.unwrap().unwrap();
    assert_eq!(data, b"test");
}

/// A cancelled open neither delays the drop of the runtime, nor opens the FIFO
/// later.
#[test]
fn cancelled_open() {
    let (_dir, path) = fifo();
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        for _ in 0..4 {
            timeout(SHORT, OpenOptions::new().open_sender(&path))
                .await
                .ok();
        }
    });
    let start = Instant::now();
    drop(runtime);
    assert!(start.elapsed() < Duration::from_secs(2));

    // The reader doesn't get EOF from an abandoned sender.
    let writer_path = path.clone();
    let writer = std::thread::spawn(move || {
        std::thread::sleep(SHORT);
        let mut file = std::fs::File::options()
            .write(true)
            .open(writer_path)
            .unwrap();
        std::thread::sleep(SHORT);
        file.write_all(b"test").unwrap();
    });
    let mut data = Vec::new();
    std::fs::File::open(&path)
        .unwrap()
        .read_to_end(&mut data)
        .unwrap();
    writer.join().unwrap();
    assert_eq!(data, b"test");
}

/// It doesn't need the thread pool.
#[test]
fn anonymous_without_threads() {
    let mut proactor = ProactorBuilder::new();
    proactor.thread_pool_limit(0);
    let runtime = Runtime::builder().with_proactor(proactor).build().unwrap();
    if !runtime.driver_type().is_polling() {
        return;
    }
    runtime.block_on(async {
        let (mut rx, mut tx) = anonymous().await.unwrap();
        tx.write_all("test").await.unwrap();
        let (_, data) = rx.read_exact(Vec::with_capacity(4)).await.unwrap();
        assert_eq!(data, b"test");
    });
}
