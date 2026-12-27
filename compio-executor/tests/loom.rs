#![cfg(loom)]

use std::{
    future::{Future, poll_fn, ready},
    pin::Pin,
    task::{Context, Poll, Waker},
};

use compio_executor::{Executor, ExecutorConfig};
use loom::thread;

fn block_on<F: Future + 'static>(exe: &Executor, f: F) -> F::Output {
    let cx = &mut Context::from_waker(Waker::noop());
    let mut f = std::pin::pin!(f);
    loop {
        if let Poll::Ready(res) = f.as_mut().poll(cx) {
            return res;
        }
        exe.tick();
        thread::yield_now();
    }
}

struct Yield(bool);

impl Future for Yield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

struct CrossThreadWake(bool);

impl Future for CrossThreadWake {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            let waker = cx.waker().clone();
            thread::spawn(move || waker.wake());
            Poll::Pending
        }
    }
}

async fn yield_now() {
    Yield(false).await
}

#[test]
fn test_spawn_and_run() {
    loom::model(|| {
        let exe = Executor::new();
        let handle = exe.spawn(async {
            yield_now().await;
            42usize
        });

        let res = block_on(&exe, handle);
        assert_eq!(res.unwrap(), 42);
    });
}

#[test]
fn test_concurrent_cancel_and_run() {
    loom::model(|| {
        let exe = Executor::new();

        let handle = exe.spawn(async {
            yield_now().await;
            42usize
        });

        let drop_thread = thread::spawn(move || {
            drop(handle);
        });

        // Keep ticking until there are no more tasks
        while exe.has_task() {
            exe.tick();
        }

        drop_thread.join().unwrap();
    });
}

#[test]
fn concurrent_detach_drops_result_before_last_waker() {
    use std::{cell::Cell, rc::Rc};

    use loom::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct Output(Arc<AtomicUsize>);

    impl Drop for Output {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    loom::model(|| {
        let exe = Executor::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let count = drops.clone();
        let waker = Rc::new(Cell::new(None));
        let saved = waker.clone();
        let handle = exe.spawn(poll_fn(move |cx| {
            saved.set(Some(cx.waker().clone()));
            Poll::Ready(Output(count.clone()))
        }));

        let detach = thread::spawn(move || handle.detach());
        exe.tick();
        detach.join().unwrap();

        let last = waker.take().unwrap();
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        drop(last);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    });
}

#[test]
fn test_cross_thread_wake() {
    loom::model(|| {
        let exe = Executor::new();

        let handle = exe.spawn(CrossThreadWake(false));
        block_on(&exe, handle).unwrap();
    });
}

/// Regression test for <https://github.com/compio-rs/compio/issues/948>.
///
/// Exercises the real `Executor` / `Remote::schedule` path with two
/// concurrent cross-thread wakes. A message-pump task parks after each
/// wake; loom exhaustively checks that no interleaving strands the task
/// (W2's wake lost because W1 is still inside `wake`).
#[test]
fn test_no_lost_cross_thread_wake() {
    use std::{
        cell::{Cell, RefCell},
        rc::Rc,
    };

    loom::model(|| {
        let exe = Executor::new();
        let polls = Rc::new(Cell::new(0));
        let waker = Rc::new(RefCell::new(None));

        let handle = exe.spawn({
            let (polls, waker) = (polls.clone(), waker.clone());
            poll_fn(move |cx| {
                let n = polls.get() + 1;
                polls.set(n);
                *waker.borrow_mut() = Some(cx.waker().clone());
                if n >= 3 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        });

        exe.tick();
        assert_eq!(polls.get(), 1, "spawned task did not run on first tick");

        let w1: Waker = waker.borrow().clone().unwrap();
        let t1 = thread::spawn(move || w1.wake());

        loop {
            exe.tick();
            if polls.get() >= 2 {
                break;
            }
            thread::yield_now();
        }

        let w2: Waker = waker.borrow().clone().unwrap();
        let t2 = thread::spawn(move || w2.wake());
        t2.join().unwrap();
        t1.join().unwrap();

        for _ in 0..4 {
            exe.tick();
        }

        assert_eq!(
            polls.get(),
            3,
            "lost wake: both wake() calls returned, yet the task was never re-polled (parked \
             forever with a message pending)",
        );

        drop(handle);
    });
}

#[test]
fn test_clear_while_replacing_join_waker() {
    use std::{cell::Cell, rc::Rc, sync::Arc, task::Wake};

    struct Waiter(Waker);

    impl Wake for Waiter {
        fn wake(self: Arc<Self>) {
            self.0.wake_by_ref();
        }
    }

    loom::model(|| {
        let exe = Executor::new();
        let task_waker = Rc::new(Cell::new(None));
        let mut handle = exe.spawn({
            let task_waker = task_waker.clone();
            poll_fn(move |cx| {
                task_waker.set(Some(cx.waker().clone()));
                Poll::<()>::Pending
            })
        });
        exe.tick();

        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut handle).poll(&mut cx).is_pending());

        // The replacement points back to the task. Waiting for the final
        // task reference to drop it would leave both alive forever.
        let waiter = Arc::new(Waiter(task_waker.take().unwrap()));
        let weak = Arc::downgrade(&waiter);
        let joiner = thread::spawn(move || {
            let waker = Waker::from(waiter);
            let _ = Pin::new(&mut handle).poll(&mut Context::from_waker(&waker));
            handle
        });

        exe.clear();
        drop(joiner.join().unwrap());
        assert!(weak.upgrade().is_none(), "task retained its join waker");
    });
}

#[test]
fn test_join_while_complete() {
    for repoll in [false, true] {
        loom::model(move || {
            let exe = Executor::new();
            let mut handle = exe.spawn(ready(42));

            let joiner = thread::spawn(move || {
                let mut repoll = repoll;
                // Wait for a real wake after Pending. One extra wake exercises
                // registration with the same waker already in the slot.
                loom::future::block_on(poll_fn(|cx| {
                    let res = Pin::new(&mut handle).poll(cx);
                    if repoll && res.is_pending() {
                        repoll = false;
                        cx.waker().wake_by_ref();
                    }
                    res
                }))
            });

            exe.tick();
            assert_eq!(joiner.join().unwrap().unwrap(), 42);
        });
    }
}

/// Wakes nothing, but fails if it is used after the executor has released it.
/// Its allocation stays valid, since the test has another reference.
struct ExecutorWaker(loom::sync::atomic::AtomicUsize);

impl std::task::Wake for ExecutorWaker {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        // The test stores to it after `end`, so loom tries both orders.
        self.0.load(loom::sync::atomic::Ordering::Relaxed);
        assert!(
            std::sync::Arc::strong_count(self) > 1,
            "the waker of the executor is used after it is dropped",
        );
    }
}

/// Wake a task `N` times, each in another thread, while `end` runs. The task
/// returns `Ready` in its second poll.
fn wake_during<const N: usize>(end: fn(Executor)) {
    use std::{cell::Cell, rc::Rc, sync::Arc};

    // Without the bound, three threads take minutes.
    let mut model = loom::model::Builder::new();
    if N > 1 {
        model.preemption_bound = Some(3);
    }
    model.check(move || {
        let exe_waker = Arc::new(ExecutorWaker(loom::sync::atomic::AtomicUsize::new(0)));
        let exe = Executor::with_config(ExecutorConfig {
            local_queue_size: 1,
            waker: Some(exe_waker.clone().into()),
            ..Default::default()
        });

        let waker = Rc::new(Cell::new(None::<Waker>));
        let saved = waker.clone();
        let mut polled = false;
        exe.spawn(poll_fn(move |cx| {
            if polled {
                return Poll::Ready(());
            }
            polled = true;
            saved.set(Some(cx.waker().clone()));
            Poll::Pending
        }))
        .detach();
        exe.tick();

        let waker = waker.take().unwrap();
        let threads = [(); N].map(|_| {
            let waker = waker.clone();
            thread::spawn(move || waker.wake())
        });
        drop(waker);

        end(exe);
        exe_waker.0.store(1, loom::sync::atomic::Ordering::Relaxed);
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(
            Arc::strong_count(&exe_waker),
            1,
            "the executor is not freed"
        );
    });
}

#[test]
fn test_wake_while_executor_drops() {
    wake_during::<1>(drop);
}

#[test]
fn test_two_wakes_while_executor_drops() {
    wake_during::<2>(drop);
}

#[test]
fn test_wake_while_task_completes() {
    wake_during::<1>(|exe| {
        exe.tick();
        drop(exe);
    });
}

/// Drop the handle in another thread. If `wake` is true, another one wakes the
/// task at the same time.
fn remote_cancel(wake: bool) {
    use std::{cell::Cell, rc::Rc};

    // Without the bound, three threads take minutes.
    let mut model = loom::model::Builder::new();
    if wake {
        model.preemption_bound = Some(3);
    }
    model.check(move || {
        let exe = Executor::new();
        let waker = Rc::new(Cell::new(None::<Waker>));
        let saved = waker.clone();
        let handle = exe.spawn(poll_fn(move |cx| {
            saved.set(Some(cx.waker().clone()));
            Poll::<()>::Pending
        }));
        exe.tick();

        let waker = waker.take().unwrap();
        let waking = wake.then(|| thread::spawn(move || waker.wake()));
        let cancel = thread::spawn(move || drop(handle));
        exe.tick();

        cancel.join().unwrap();
        if let Some(waking) = waking {
            waking.join().unwrap();
        }
        exe.tick();
        assert_eq!(exe.num_alive_tasks(), 0, "the cancellation is lost");
    });
}

#[test]
fn test_remote_cancel_while_running() {
    remote_cancel(false);
}

#[test]
fn test_remote_cancel_and_wake_while_running() {
    remote_cancel(true);
}
