//! All ready fds should be handled, even if the driver handles them in several
//! batches and the external event loop doesn't report the driver again.

#![cfg(unix)]

use std::{io::Write, os::unix::net::UnixStream as StdStream, task::Poll, time::Duration};

use compio_compat::{RuntimeCompat, TokioAdapter};
use compio_io::AsyncReadExt;
use compio_net::UnixStream;
use compio_runtime::Runtime;
use futures_util::future::join_all;

const TIMEOUT: Duration = Duration::from_secs(10);

fn pair() -> (StdStream, UnixStream) {
    let (tx, rx) = StdStream::pair().unwrap();
    (tx, UnixStream::from_std(rx).unwrap())
}

async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

async fn wait_pending() {
    compio_runtime::time::sleep(Duration::from_millis(5)).await;
}

async fn execute(f: impl Future<Output = ()>) {
    let runtime = RuntimeCompat::<TokioAdapter>::new(Runtime::new().unwrap()).unwrap();
    tokio::time::timeout(TIMEOUT, runtime.execute(f))
        .await
        .expect("some of the fds are not handled");
}

#[tokio::test]
async fn burst() {
    for n in [1, 15, 16, 17, 40, 100] {
        execute(async {
            let (mut tx, rx): (Vec<_>, Vec<_>) = (0..n).map(|_| pair()).unzip();
            let tasks = rx
                .into_iter()
                .map(|mut rx| {
                    compio_runtime::spawn(async move {
                        rx.read_exact(vec![0u8; 1]).await.unwrap();
                    })
                })
                .collect::<Vec<_>>();
            wait_pending().await;
            for tx in &mut tx {
                tx.write_all(b"x").unwrap();
            }
            for res in join_all(tasks).await {
                res.unwrap();
            }
        })
        .await;
    }
}

/// `a` makes `b` ready, while many fds without readers are ready as well.
#[tokio::test]
async fn burst_without_readers() {
    for n in [0, 14, 20, 40, 100] {
        execute(async {
            let (mut a_tx, mut a_rx) = pair();
            let (mut b_tx, mut b_rx) = pair();
            let mut idle = (0..n).map(|_| pair()).collect::<Vec<_>>();
            for (tx, rx) in &mut idle {
                // Wait for the fd once.
                let write = async {
                    wait_pending().await;
                    tx.write_all(b"1").unwrap();
                };
                let (res, ()) = futures_util::join!(rx.read_exact(vec![0u8; 1]), write);
                res.unwrap();
            }

            let b = compio_runtime::spawn(async move {
                b_rx.read_exact(vec![0u8; 1]).await.unwrap();
            });
            let a = compio_runtime::spawn(async move {
                a_rx.read_exact(vec![0u8; 1]).await.unwrap();
                b_tx.write_all(b"b").unwrap();
                b_tx
            });
            wait_pending().await;
            a_tx.write_all(b"a").unwrap();
            for (tx, _) in &mut idle {
                tx.write_all(b"2").unwrap();
            }
            b.await.unwrap();
            drop(a.await.unwrap());
        })
        .await;
    }
}

/// A busy runtime should not keep tokio from polling its own driver.
#[tokio::test]
async fn busy_runtime_gives_way() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let busy = tokio::task::spawn_local(execute(async {
                loop {
                    std::thread::sleep(Duration::from_millis(1));
                    yield_now().await;
                }
            }));
            let start = std::time::Instant::now();
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            // It takes more than a second if tokio polls the driver once every
            // 61 polls of the task.
            let elapsed = start.elapsed();
            busy.abort();
            assert!(elapsed < Duration::from_millis(700), "{elapsed:?}");
        })
        .await;
}
