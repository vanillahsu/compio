use std::{
    cell::Cell,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use crate::Runtime;

struct State {
    woken: AtomicBool,
    runtime: Waker,
}

impl Wake for State {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.runtime.wake_by_ref();
    }
}

/// The waker of the future which is not a task, such as the one in
/// [`Runtime::block_on`].
///
/// It wakes up the driver, but a task may call `block_on` as well, which shares
/// the driver and consumes the notification. Hence it remembers the wakeup, and
/// [`RootWaker::is_woken`] should be checked before waiting for the driver.
#[doc(hidden)]
pub struct RootWaker {
    state: Arc<State>,
    waker: Waker,
    /// The number of times that the tasks were cleared before the last poll.
    clears: Cell<usize>,
}

impl RootWaker {
    /// Create [`RootWaker`] for a future run by the runtime.
    pub fn new(runtime: &Runtime) -> Self {
        let state = Arc::new(State {
            woken: AtomicBool::new(false),
            runtime: runtime.waker(),
        });
        Self {
            waker: Waker::from(state.clone()),
            state,
            clears: Cell::new(0),
        }
    }

    /// Poll the future with the waker.
    pub fn poll<F: Future>(&self, runtime: &Runtime, future: Pin<&mut F>) -> Poll<F::Output> {
        self.clears.set(runtime.scheduler.clears.get());
        self.state.woken.swap(false, Ordering::Acquire);
        future.poll(&mut Context::from_waker(&self.waker))
    }

    /// Whether the future should be polled again.
    pub fn is_woken(&self, runtime: &Runtime) -> bool {
        // All tasks are cleared if a nested `block_on` panics. The future may
        // wait for them, but they don't wake it.
        self.state.woken.load(Ordering::Acquire)
            || self.clears.get() != runtime.scheduler.clears.get()
    }
}
