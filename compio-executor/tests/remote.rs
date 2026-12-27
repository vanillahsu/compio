//! Wakes and cancellations from other threads.

use std::{
    any::Any,
    cell::Cell,
    future::{Future, poll_fn},
    pin::pin,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{Receiver, Sender, channel},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::Duration,
};

use compio_executor::{Executor, ExecutorConfig, JoinHandle};

/// A waker of the executor which can block a wake from another thread.
///
/// The test keeps a reference, so it can be checked safely whether the executor
/// has released the waker too early.
struct Gate {
    armed: AtomicBool,
    entered: Mutex<Sender<()>>,
    leave: Mutex<Receiver<()>>,
    released_early: AtomicBool,
    timed_out: AtomicBool,
}

impl Wake for Gate {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.lock().unwrap().send(()).unwrap();
            let leave = self.leave.lock().unwrap();
            if leave.recv_timeout(Duration::from_secs(10)).is_err() {
                self.timed_out.store(true, Ordering::SeqCst);
            }
        }
        if Arc::strong_count(self) == 1 {
            self.released_early.store(true, Ordering::SeqCst);
        }
    }
}

/// Run `remote` in another thread, and `local` while `remote` is blocked in the
/// waker of the executor.
fn while_blocked(
    gate: &Arc<Gate>,
    entered: &Receiver<()>,
    leave: &Sender<()>,
    remote: impl FnOnce() + Send + 'static,
    local: impl FnOnce(),
) {
    gate.armed.store(true, Ordering::SeqCst);
    let remote = thread::spawn(remote);
    entered.recv().unwrap();
    local();
    // It fails if the other thread has timed out, which is checked below.
    leave.send(()).ok();
    remote.join().unwrap();

    assert!(
        !gate.timed_out.load(Ordering::SeqCst),
        "the executor waits for the other thread"
    );
    assert!(
        !gate.released_early.load(Ordering::SeqCst),
        "the executor is freed while another thread uses it"
    );
}

fn gated_executor() -> (Executor, Arc<Gate>, Receiver<()>, Sender<()>) {
    let (entered_tx, entered) = channel();
    let (leave, leave_rx) = channel();
    let gate = Arc::new(Gate {
        armed: AtomicBool::new(false),
        entered: Mutex::new(entered_tx),
        leave: Mutex::new(leave_rx),
        released_early: AtomicBool::new(false),
        timed_out: AtomicBool::new(false),
    });
    let exe = Executor::with_config(ExecutorConfig {
        waker: Some(gate.clone().into()),
        ..Default::default()
    });
    (exe, gate, entered, leave)
}

/// Spawn a task which gives its waker away in the first poll, and calls `then`
/// in the following ones.
fn spawn_with_waker(
    exe: &Executor,
    mut then: impl FnMut() -> Poll<()> + 'static,
) -> (JoinHandle<()>, Waker) {
    let waker = Rc::new(Cell::new(None));
    let saved = waker.clone();
    let mut polled = false;
    let handle = exe.spawn(poll_fn(move |cx| {
        if polled {
            return then();
        }
        polled = true;
        saved.set(Some(cx.waker().clone()));
        Poll::Pending
    }));
    exe.tick();
    (handle, waker.take().unwrap())
}

#[test]
fn drop_executor_during_wake() {
    let (exe, gate, entered, leave) = gated_executor();
    let (handle, waker) = spawn_with_waker(&exe, || Poll::Pending);
    handle.detach();

    while_blocked(
        &gate,
        &entered,
        &leave,
        move || waker.wake(),
        move || drop(exe),
    );
    assert_eq!(Arc::strong_count(&gate), 1);
}

#[test]
fn drop_executor_during_two_wakes() {
    let (exe, gate, entered, leave) = gated_executor();
    let (handle, waker) = spawn_with_waker(&exe, || Poll::Pending);
    handle.detach();

    let second = waker.clone();
    while_blocked(
        &gate,
        &entered,
        &leave,
        move || waker.wake(),
        move || {
            thread::spawn(move || second.wake()).join().unwrap();
            drop(exe);
        },
    );
    assert_eq!(Arc::strong_count(&gate), 1);
}

#[test]
fn drop_executor_after_completion_during_wake() {
    let (exe, gate, entered, leave) = gated_executor();
    let (handle, waker) = spawn_with_waker(&exe, || Poll::Ready(()));
    handle.detach();

    while_blocked(
        &gate,
        &entered,
        &leave,
        move || waker.wake(),
        move || {
            exe.tick();
            assert_eq!(exe.num_alive_tasks(), 0);
            drop(exe);
        },
    );
    assert_eq!(Arc::strong_count(&gate), 1);
}

#[test]
fn clear_in_task_during_wake() {
    let (exe, gate, entered, leave) = gated_executor();
    let exe = Rc::new(exe);
    let inner = Rc::downgrade(&exe);
    let (handle, waker) = spawn_with_waker(&exe, move || {
        inner.upgrade().unwrap().clear();
        Poll::Pending
    });
    handle.detach();

    while_blocked(
        &gate,
        &entered,
        &leave,
        move || waker.wake(),
        move || {
            exe.tick();
            assert_eq!(exe.num_alive_tasks(), 0);
            drop(exe);
        },
    );
    assert_eq!(Arc::strong_count(&gate), 1);
}

#[test]
fn stale_wakers_dont_keep_executor_waker() {
    let (exe, gate, ..) = gated_executor();
    let (handle, waker) = spawn_with_waker(&exe, || Poll::Pending);
    drop(exe);
    assert_eq!(Arc::strong_count(&gate), 1);

    waker.wake_by_ref();
    thread::spawn(move || waker.wake()).join().unwrap();
    assert!(handle.is_finished());
}

#[test]
fn wake_after_join_waker_panicked() {
    // Not zero-sized, or the waker would point behind the allocation of the
    // `Arc`, and sanitizers would see a leak.
    struct Panics(#[allow(dead_code)] u8);

    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("intentional panic");
        }
    }

    let (exe, gate, ..) = gated_executor();
    let (handle, waker) = spawn_with_waker(&exe, || Poll::Ready(()));
    let mut handle = Box::pin(handle);
    let panics = Waker::from(Arc::new(Panics(0)));
    let mut cx = Context::from_waker(&panics);
    assert!(handle.as_mut().poll(&mut cx).is_pending());

    waker.wake_by_ref();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| exe.tick()));
    assert!(res.is_err());
    drop(exe);
    assert_eq!(Arc::strong_count(&gate), 1);

    // The executor doesn't have the task any more, but it is not dropped. The
    // wake must not access the executor.
    waker.wake_by_ref();
    assert!(!gate.released_early.load(Ordering::SeqCst));
    // The waker which panicked is still in the task, so don't free it. It is
    // not a leak for sanitizers if it is reachable.
    static KEEP: Mutex<Option<Box<dyn Any + Send>>> = Mutex::new(None);
    *KEEP.lock().unwrap() = Some(Box::new((waker, handle)));
}

/// `cancel` runs in another thread, and the task runs before it returns.
fn remote_cancel(cancel: fn(JoinHandle<()>)) {
    let (exe, gate, entered, leave) = gated_executor();
    let (handle, _waker) = spawn_with_waker(&exe, || Poll::Pending);

    while_blocked(
        &gate,
        &entered,
        &leave,
        move || cancel(handle),
        || {
            exe.tick();
        },
    );
    exe.tick();
    assert_eq!(exe.num_alive_tasks(), 0, "the cancellation is lost");
}

#[test]
fn remote_drop_of_handle_while_running() {
    remote_cancel(drop);
}

#[test]
fn remote_cancel_while_running() {
    remote_cancel(|handle| {
        let mut cx = Context::from_waker(Waker::noop());
        let res = pin!(handle.cancel()).poll(&mut cx);
        assert!(matches!(res, Poll::Ready(None)));
    });
}

/// Two threads wake and cancel tasks, while the executor runs and drops them.
#[test]
fn stress_remote_wake_and_cancel() {
    /// Counts the uses after the executor has released it.
    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            // Give the executor time to run or to be dropped now.
            thread::yield_now();
            if Arc::strong_count(self) == 1 {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    const ROUNDS: usize = if cfg!(miri) { 10 } else { 5000 };

    type Job = Box<dyn FnOnce() + Send>;

    let (done, finished) = channel();
    let workers = [(); 2].map(|_| {
        let (tx, rx) = channel::<Job>();
        let done = done.clone();
        let thread = thread::spawn(move || {
            for job in rx {
                job();
                done.send(()).unwrap();
            }
        });
        (tx, thread)
    });
    let run = |jobs: [Job; 2]| {
        for ((tx, _), job) in workers.iter().zip(jobs) {
            tx.send(job).unwrap();
        }
    };

    for round in 0..ROUNDS {
        let counter = Arc::new(Counter(AtomicUsize::new(0)));
        let exe = Executor::with_config(ExecutorConfig {
            waker: Some(counter.clone().into()),
            ..Default::default()
        });

        // Drop one handle while another thread wakes the task.
        let (handle, waker) = spawn_with_waker(&exe, || Poll::Pending);
        run([
            Box::new(move || drop(handle)),
            Box::new(move || waker.wake()),
        ]);
        for _ in 0..2 {
            while finished.try_recv().is_err() {
                exe.tick();
                thread::yield_now();
            }
        }
        exe.tick();
        assert_eq!(exe.num_alive_tasks(), 0, "the cancellation is lost");

        // Drop the executor while two threads wake its tasks.
        let (pending, pending_waker) = spawn_with_waker(&exe, || Poll::Pending);
        let (ready, ready_waker) = spawn_with_waker(&exe, || Poll::Ready(()));
        pending.detach();
        ready.detach();
        run([(); 2].map(|_| {
            let (pending, ready) = (pending_waker.clone(), ready_waker.clone());
            Box::new(move || {
                ready.wake();
                pending.wake();
            }) as Job
        }));
        drop((pending_waker, ready_waker));
        // Once a task has completed, a thread may still be waking it.
        while round % 2 == 0 && exe.num_alive_tasks() == 2 {
            exe.tick();
            thread::yield_now();
        }
        drop(exe);
        for _ in 0..2 {
            finished.recv().unwrap();
        }
        assert_eq!(counter.0.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&counter), 1);
    }

    for (tx, thread) in workers {
        drop(tx);
        thread.join().unwrap();
    }
}
