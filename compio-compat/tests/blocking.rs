//! The completion of a blocking op must not hide other events, or be hidden by
//! them.

use std::{
    future::poll_fn,
    net::UdpSocket as StdSocket,
    task::Poll,
    time::{Duration, Instant},
};

use compio_buf::BufResult;
use compio_compat::{Adapter, RuntimeCompat, TokioAdapter};
use compio_driver::op::Asyncify;
use compio_net::UdpSocket;
use compio_runtime::Runtime;

const TIMEOUT: Duration = Duration::from_secs(10);

fn runtime() -> RuntimeCompat<TokioAdapter> {
    RuntimeCompat::new(Runtime::new().unwrap()).unwrap()
}

async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

fn blocking(delay: Duration) -> impl Future<Output = ()> {
    let op = Asyncify::new(move || {
        let start = Instant::now();
        if delay >= Duration::from_millis(1) {
            std::thread::sleep(delay);
        }
        // Sleeping takes too long for short delays.
        while start.elapsed() < delay {
            std::hint::spin_loop();
        }
        BufResult(Ok(0), ())
    });
    let op = compio_runtime::submit(op);
    async move {
        op.await.0.unwrap();
    }
}

/// Start a blocking op and give it up. Its completion wakes nothing.
async fn abandon(delay: Duration) {
    let mut op = Box::pin(blocking(delay));
    poll_fn(|cx| {
        assert!(op.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await
}

/// An abandoned blocking op completes together with a socket.
#[tokio::test]
async fn abandoned_op_and_socket() {
    for _ in 0..10 {
        let future = async {
            let rx = StdSocket::bind("127.0.0.1:0").unwrap();
            let addr = rx.local_addr().unwrap();
            let tx = StdSocket::bind("127.0.0.1:0").unwrap();
            let rx = UdpSocket::from_std(rx).unwrap();
            let task = compio_runtime::spawn(async move {
                rx.recv_from(Vec::with_capacity(1)).await.0.unwrap();
            });
            compio_runtime::time::sleep(Duration::from_millis(5)).await;
            compio_runtime::spawn(abandon(Duration::from_millis(5))).detach();
            yield_now().await;
            // Both complete while the runtime is busy.
            std::thread::sleep(Duration::from_millis(20));
            tx.send_to(b"x", addr).unwrap();
            task.await.unwrap();
        };
        tokio::time::timeout(TIMEOUT, runtime().execute(future))
            .await
            .expect("the socket is not handled");
    }
}

/// The blocking ops complete at any time, including when the driver is polling.
#[tokio::test]
async fn blocking_ops() {
    let future = async {
        for i in 0..5000 {
            abandon(Duration::ZERO).await;
            blocking(Duration::from_micros(i % 50)).await;
        }
    };
    tokio::time::timeout(TIMEOUT * 3, runtime().execute(future))
        .await
        .expect("a blocking op is not handled");
}

/// The driver is not polled before the runtime waits for the first time.
#[tokio::test]
async fn first_op() {
    let future = async { blocking(Duration::from_millis(50)).await };
    tokio::time::timeout(TIMEOUT, runtime().execute(future))
        .await
        .expect("the blocking op is not handled");
}

/// The timeout is 0 if the milliseconds are truncated to 32 bits.
#[tokio::test]
async fn long_timeout() {
    let adapter = TokioAdapter::new(Runtime::new().unwrap()).unwrap();
    adapter.poll_with(Some(Duration::ZERO));
    adapter.clear().unwrap();
    adapter.flush();
    let wait = async {
        // Skip the notifications of the initialization.
        while adapter
            .wait(Some(Duration::from_millis(1 << 32)))
            .await
            .is_ok()
        {
            adapter.clear().unwrap();
            adapter.poll_with(Some(Duration::ZERO));
            adapter.flush();
        }
    };
    tokio::time::timeout(Duration::from_millis(200), wait)
        .await
        .expect_err("the adapter doesn't wait");
}
