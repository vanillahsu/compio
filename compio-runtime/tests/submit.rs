//! `Submit` drops the op exactly once, whatever happens to the future.

use std::{
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Waker},
    time::Duration,
};

use compio_buf::BufResult;
use compio_driver::op::Asyncify;
use compio_runtime::Runtime;
use futures_util::future::{FusedFuture, FutureExt};

#[derive(Clone, Default)]
struct Counter(Arc<AtomicUsize>);

impl Counter {
    fn dropped(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    /// An op which takes a while in the thread pool.
    fn op(
        &self,
        panics: bool,
    ) -> Asyncify<impl FnOnce() -> BufResult<usize, OnDrop> + Send + 'static, OnDrop> {
        let data = OnDrop(self.clone());
        Asyncify::new(move || {
            std::thread::sleep(Duration::from_millis(20));
            assert!(!panics, "expected");
            BufResult(Ok(7), data)
        })
    }
}

struct OnDrop(Counter);

impl Drop for OnDrop {
    fn drop(&mut self) {
        self.0.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn poll_pending<F: Future + Unpin>(f: &mut F) {
    let mut cx = Context::from_waker(Waker::noop());
    assert!(pin!(f).poll(&mut cx).is_pending());
}

#[test]
fn drop_before_submitted() {
    let counter = Counter::default();
    let runtime = Runtime::new().unwrap();

    let f = runtime.submit(counter.op(false));
    assert!(!f.is_terminated());
    drop(f);
    assert_eq!(counter.dropped(), 1);

    let f = runtime.submit(counter.op(false)).with_extra();
    assert!(!f.is_terminated());
    assert_eq!(counter.dropped(), 1);

    // The future may outlive the runtime.
    drop(runtime);
    drop(f);
    assert_eq!(counter.dropped(), 2);
}

#[test]
fn drop_while_pending() {
    let counter = Counter::default();
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let mut f = runtime.submit(counter.op(false));
        poll_pending(&mut f);
        drop(f);
    });
    drop(runtime);
    // It may be running in the thread pool.
    for _ in 0..500 {
        if counter.dropped() != 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(counter.dropped(), 1);
}

#[test]
fn with_extra_while_pending() {
    let counter = Counter::default();
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let mut f = runtime.submit(counter.op(false));
        poll_pending(&mut f);

        let mut f = f.with_extra();
        assert!(!f.is_terminated());
        let (BufResult(res, op), _extra) = (&mut f).await;
        assert_eq!(res.unwrap(), 7);
        assert!(f.is_terminated());

        assert_eq!(counter.dropped(), 0);
        drop(op);
        drop(f);
        assert_eq!(counter.dropped(), 1);
    });
}

#[test]
fn panic_in_op() {
    let counter = Counter::default();
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let mut f = runtime.submit(counter.op(true));
        assert!(AssertUnwindSafe(&mut f).catch_unwind().await.is_err());
        assert!(f.is_terminated());
        drop(f);
        assert_eq!(counter.dropped(), 1);
    });
}
