//! `block_on` in a task, which runs other tasks and may see the wakeup of the
//! outer task.

use std::{future::poll_fn, panic::catch_unwind, task::Poll, thread, time::Duration};

use compio_runtime::{
    Runtime, spawn,
    time::{sleep, timeout},
};

fn nested<F: Future>(fut: F) -> F::Output {
    Runtime::with_current(|rt| rt.block_on(fut))
}

#[test]
fn woken_before_nested() {
    Runtime::new().unwrap().block_on(async {
        spawn(poll_fn(|cx| {
            cx.waker().wake_by_ref();
            nested(async {});
            Poll::Ready(())
        }))
        .await
        .unwrap();
    });
}

/// The task is woken by a timer while the nested `block_on` is waiting.
#[test]
fn woken_in_nested() {
    Runtime::new().unwrap().block_on(async {
        spawn(async {
            futures_util::join!(sleep(Duration::from_millis(20)), async {
                nested(sleep(Duration::from_millis(60)))
            });
        })
        .await
        .unwrap();
    });
}

/// The wakeup seen by the nested `block_on` should run the task again.
#[test]
fn wakeup_is_kept() {
    Runtime::new().unwrap().block_on(async {
        let mut polls = 0;
        let task = spawn(poll_fn(move |cx| {
            polls += 1;
            if polls == 3 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            nested(sleep(Duration::from_millis(5)));
            Poll::Pending
        }));
        timeout(Duration::from_secs(5), task)
            .await
            .expect("the wakeup is lost")
            .unwrap();
    });
}

/// The other tasks still run in the nested `block_on`.
#[test]
fn others_run_in_nested() {
    Runtime::new().unwrap().block_on(async {
        spawn(poll_fn(|cx| {
            let other = spawn(async { 42 });
            cx.waker().wake_by_ref();
            assert_eq!(nested(other).unwrap(), 42);
            Poll::Ready(())
        }))
        .await
        .unwrap();
    });
}

/// Complete in another thread.
fn remote(delay: Duration) -> impl Future<Output = ()> {
    let (tx, rx) = oneshot::channel::<()>();
    thread::spawn(move || {
        thread::sleep(delay);
        tx.send(()).ok();
    });
    async move { rx.await.unwrap() }
}

/// Run the test in another thread, and don't hang if it never completes.
fn run_or_fail(test: fn()) {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        test();
        tx.send(()).ok();
    });
    // Printing the backtrace of a panic takes several seconds with ASan.
    rx.recv_timeout(Duration::from_secs(60))
        .expect("it never completes, or panics");
}

/// The outer future is woken while the nested `block_on` is waiting.
#[test]
fn outer_future_is_woken() {
    const SHORT: Duration = Duration::from_millis(20);
    const LONG: Duration = Duration::from_millis(100);

    run_or_fail(|| {
        Runtime::new().unwrap().block_on(async {
            spawn(async { nested(remote(LONG)) }).detach();
            sleep(SHORT).await;
        })
    });
    run_or_fail(|| {
        Runtime::new().unwrap().block_on(async {
            spawn(async { nested(remote(LONG)) }).detach();
            remote(SHORT).await;
        })
    });
    run_or_fail(|| {
        Runtime::new().unwrap().block_on(async {
            let other = spawn(sleep(SHORT));
            spawn(async { nested(remote(LONG)) }).detach();
            other.await.unwrap();
        })
    });
}

/// All tasks are dropped if a nested `block_on` panics, including the one which
/// catches it.
#[test]
fn caught_panic() {
    run_or_fail(|| {
        let res = Runtime::new().unwrap().block_on(async {
            spawn(poll_fn(|_| {
                catch_unwind(|| nested(async { panic!("expected") })).unwrap_err();
                Poll::<()>::Pending
            }))
            .await
        });
        assert!(res.is_err());
    });
}

/// A nested `block_on` shouldn't wake the outer future if nothing happens.
#[test]
fn no_busy_loop() {
    let mut polls = 0;
    Runtime::new().unwrap().block_on(async {
        // Not a timer, because its precision depends on the platform.
        let mut remote = std::pin::pin!(remote(Duration::from_millis(100)));
        poll_fn(|cx| {
            polls += 1;
            nested(async {});
            remote.as_mut().poll(cx)
        })
        .await
    });
    assert!(polls < 10, "polled {polls} times");
}

/// The outer future waits for a task which is cleared by a nested panic. It
/// should find that out even if other nested calls consume the notification.
#[test]
fn cleared_task_is_noticed() {
    fn panic_in_nested() {
        catch_unwind(|| nested(async { panic!("expected") })).unwrap_err();
    }

    run_or_fail(|| {
        let res = Runtime::new().unwrap().block_on(async {
            let other = spawn(std::future::pending::<()>());
            spawn(async {
                panic_in_nested();
                nested(remote(Duration::from_millis(30)));
            })
            .detach();
            other.await
        });
        assert!(res.is_err());
    });
    // One more level.
    run_or_fail(|| {
        let res = Runtime::new().unwrap().block_on(async {
            let other = spawn(std::future::pending::<()>());
            spawn(async {
                nested(async {
                    let other = spawn(std::future::pending::<()>());
                    spawn(async { panic_in_nested() }).detach();
                    other.await.unwrap_err();
                });
            })
            .detach();
            other.await
        });
        assert!(res.is_err());
    });
}
