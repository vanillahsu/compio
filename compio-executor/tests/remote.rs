//! Wakes from other threads.

use std::{
    any::Any,
    cell::Cell,
    future::{Future, poll_fn},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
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
