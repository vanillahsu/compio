//! A wakeup from the external event loop must always reach the runtime, even if
//! a task has consumed the notification of the driver.

use std::{
    cell::RefCell,
    future::poll_fn,
    rc::Rc,
    task::{Poll, Waker},
    time::Duration,
};

use compio_compat::{RuntimeCompat, TokioAdapter};
use compio_runtime::Runtime;

async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

/// `f` runs in a task which has just woken itself, so the driver is notified.
/// Then wake another task from tokio while the runtime is waiting for the
/// driver.
async fn test_impl(f: impl FnOnce(&Runtime) + 'static) {
    let runtime = RuntimeCompat::<TokioAdapter>::new(Runtime::new().unwrap()).unwrap();
    // The driver is polled at least once.
    runtime.execute(yield_now()).await;

    let slot = Rc::new(RefCell::new(None::<Waker>));
    let task = runtime.spawn({
        let slot = slot.clone();
        let mut polled = false;
        poll_fn(move |cx| {
            if polled {
                return Poll::Ready(());
            }
            polled = true;
            *slot.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
    });
    let mut f = Some(f);
    runtime
        .spawn(poll_fn(move |cx| {
            let Some(f) = f.take() else {
                return Poll::Ready(());
            };
            cx.waker().wake_by_ref();
            Runtime::with_current(f);
            Poll::Pending
        }))
        .detach();

    tokio::task::spawn_local(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        slot.borrow_mut().take().unwrap().wake();
    });
    tokio::time::timeout(Duration::from_secs(10), runtime.execute(task))
        .await
        .expect("the wakeup is lost")
        .unwrap();
}

fn run(f: impl FnOnce(&Runtime) + 'static) {
    let tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&tokio, test_impl(f));
}

#[test]
fn wake() {
    run(|_| {});
}

#[test]
fn wake_after_poll_in_task() {
    run(|runtime| runtime.poll_with(Some(Duration::ZERO)));
}

#[test]
fn wake_after_flush_in_task() {
    run(|runtime| {
        runtime.flush();
    });
}

/// The future is woken in another thread, while a task calls `block_on`, which
/// consumes the notification of the driver.
#[tokio::test(flavor = "current_thread")]
async fn wake_in_nested_block_on() {
    fn remote(delay: Duration) -> impl Future<Output = ()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            std::thread::sleep(delay);
            tx.send(()).ok();
        });
        async move { rx.await.unwrap() }
    }

    let runtime = RuntimeCompat::<TokioAdapter>::new(Runtime::new().unwrap()).unwrap();
    let future = runtime.execute(async {
        compio_runtime::spawn(async {
            Runtime::with_current(|r| r.block_on(remote(Duration::from_millis(100))))
        })
        .detach();
        remote(Duration::from_millis(20)).await;
    });
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("the wakeup is lost");
}
