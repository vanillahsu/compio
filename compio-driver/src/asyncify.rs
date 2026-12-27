use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker, ready},
    thread,
    time::{Duration, Instant},
};

use compio_log::warn;
pub use compio_task::{JoinError, ResumeUnwind};
use flume::{Receiver, RecvTimeoutError, Sender, unbounded};
use futures_channel::oneshot;
use futures_util::FutureExt;

use crate::{
    Carry, Entry, ProactorBuilder,
    key::{ErasedKey, FrozenKey, RawOp},
    panic::catch_unwind_io,
};

type Job = Box<dyn FnOnce() + Send>;

/// A blocking task that can run on an [`AsyncifyPool`] worker.
pub trait Dispatchable: Send + 'static {
    /// The value returned to the submitting thread.
    type Output: Send + 'static;

    /// Run the task on the worker.
    fn run(self) -> Self::Output;
}

impl<F, R> Dispatchable for F
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    type Output = R;

    fn run(self) -> R {
        self()
    }
}

/// Selects which task outputs a pool accepts and how it delivers them.
pub trait Callback {
    /// The value delivered to the callback for a task returning `T`.
    /// Use `thread::Result<T>` to accept any task, or `thread::Result<R>`
    /// to accept only tasks returning a fixed `R`.
    type Input<T>;

    /// What [`AsyncifyPool::dispatch`] returns to the caller.
    type Handle<T>;

    /// Prepare the caller's handle and the worker's completion callback.
    fn prepare<T: Send + 'static>(
        &self,
    ) -> (
        Self::Handle<T>,
        impl FnOnce(Self::Input<T>) + Send + 'static,
    );
}

/// Create a separate [`SpawnHandle`] for each task, regardless of its output
/// type.
#[derive(Debug, Clone, Copy, Default)]
pub struct Oneshot;

impl Callback for Oneshot {
    type Handle<T> = SpawnHandle<T>;
    type Input<T> = thread::Result<T>;

    fn prepare<T: Send + 'static>(
        &self,
    ) -> (
        SpawnHandle<T>,
        impl FnOnce(thread::Result<T>) + Send + 'static,
    ) {
        let (sender, receiver) = oneshot::channel();
        (SpawnHandle(receiver), move |result| {
            _ = sender.send(result);
        })
    }
}

impl<R: Send + 'static> Callback for Sender<Result<R, JoinError>> {
    type Handle<T> = ();
    type Input<T> = thread::Result<R>;

    fn prepare<T: Send + 'static>(&self) -> ((), impl FnOnce(thread::Result<R>) + Send + 'static) {
        let sender = self.clone();
        ((), move |result| {
            _ = sender.send(result.map_err(JoinError::Panicked));
        })
    }
}

/// The result of a task submitted with [`Oneshot`].
///
/// Awaiting the handle returns the task's output, [`JoinError::Panicked`] with
/// the original panic payload, or [`JoinError::Cancelled`] if the task was
/// dropped before it completed. Dropping the handle does not cancel the task.
#[must_use = "dropping the handle discards the task's result"]
#[derive(Debug)]
pub struct SpawnHandle<R>(oneshot::Receiver<thread::Result<R>>);

impl<R> SpawnHandle<R> {
    /// Take the task's result without waiting, or return `Ok(None)` if pending.
    pub fn try_join(&mut self) -> Result<Option<R>, JoinError> {
        self.0
            .try_recv()
            .map_err(|_| JoinError::Cancelled)?
            .transpose()
            .map_err(JoinError::Panicked)
    }
}

impl<R> Future for SpawnHandle<R> {
    type Output = Result<R, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = ready!(self.0.poll_unpin(cx)).map_err(|_| JoinError::Cancelled)?;
        Poll::Ready(result.map_err(JoinError::Panicked))
    }
}

#[derive(Debug)]
struct Workers {
    receiver: Receiver<Job>,
    /// The number of workers. A worker is added after its thread is created,
    /// and removed after it finds that the queue is empty, both with the lock
    /// held. Hence a queued job is always taken if there's a worker.
    count: Mutex<usize>,
    limit: usize,
    timeout: Duration,
}

impl Workers {
    fn count(&self) -> MutexGuard<'_, usize> {
        self.count.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn grow(self: &Arc<Self>) {
        if self.receiver.is_empty() {
            return;
        }

        let mut count = self.count();
        if *count >= self.limit {
            return;
        }
        let workers = self.clone();
        match spawn_thread(move || workers.run()) {
            Ok(()) => *count += 1,
            // There are too many threads, but a worker will take the job.
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && *count > 0 => {
                warn!("failed to spawn a blocking worker: {e}");
            }
            Err(e) => {
                drop(count);
                panic!("failed to spawn a blocking worker: {e}");
            }
        }
    }

    fn run(self: &Arc<Self>) {
        loop {
            let result = catch_unwind(AssertUnwindSafe(|| {
                while let Ok(f) = self.receiver.recv_timeout(self.timeout) {
                    f();
                }
            }));

            let mut count = self.count();
            if let Err(panic) = result {
                *count -= 1;
                drop(count);
                self.grow();
                resume_unwind(panic);
            }
            // A submitter may have seen a full pool as we timed out. Check the
            // queue again before leaving.
            if self.receiver.is_empty() {
                *count -= 1;
                return;
            }
        }
    }
}

fn spawn_thread(f: impl FnOnce() + Send + 'static) -> io::Result<()> {
    #[cfg(test)]
    if tests::FAIL_TO_SPAWN.get() {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    thread::Builder::new().spawn(f).map(drop)
}

/// A thread pool to perform blocking operations in other threads.
#[derive(Debug, Clone)]
pub struct AsyncifyPool<C: Callback = Oneshot> {
    sender: Sender<Job>,
    workers: Arc<Workers>,
    callback: C,
}

impl<C: Callback> AsyncifyPool<C> {
    /// Create a pool with a worker limit, idle timeout and result callback.
    pub fn new(thread_limit: usize, recv_timeout: Duration, callback: C) -> Self {
        let (sender, receiver) = unbounded();
        Self {
            sender,
            callback,
            workers: Arc::new(Workers {
                receiver,
                count: Mutex::new(0),
                limit: thread_limit,
                timeout: recv_timeout,
            }),
        }
    }

    /// Share this pool's queue and worker limit with a different callback.
    ///
    /// [`Oneshot`] returns a handle per task. A [`flume::Sender`] delivers all
    /// results to one channel, so every task must return the same type. A
    /// bounded channel can block workers until the receiver makes space.
    ///
    /// ```
    /// use std::{thread, time::Duration};
    ///
    /// use compio_driver::{AsyncifyPool, Oneshot};
    ///
    /// let timeout = Duration::from_secs(5);
    /// let pool = AsyncifyPool::new(1, timeout, Oneshot);
    /// let mut id = pool.dispatch(|| thread::current().id());
    /// let mut text = pool.dispatch(|| "done");
    ///
    /// let (tx, rx) = flume::unbounded();
    /// let shared = pool.with_callback(tx);
    /// shared.dispatch(|| thread::current().id());
    /// let worker = rx.recv_timeout(timeout).unwrap().unwrap();
    /// assert_eq!(id.try_join().unwrap(), Some(worker));
    /// assert_eq!(text.try_join().unwrap(), Some("done"));
    /// ```
    ///
    /// ```compile_fail,E0271
    /// use compio_driver::{AsyncifyPool, JoinError};
    /// let (tx, _rx) = flume::unbounded::<Result<u32, JoinError>>();
    /// let pool = AsyncifyPool::new(1, std::time::Duration::from_secs(30), tx);
    /// pool.dispatch(|| "not a u32");
    /// ```
    pub fn with_callback<B: Callback>(&self, callback: B) -> AsyncifyPool<B> {
        AsyncifyPool {
            sender: self.sender.clone(),
            workers: self.workers.clone(),
            callback,
        }
    }

    /// Queue a task and return the handle selected by the callback.
    ///
    /// When all workers are busy, tasks wait in an unbounded queue. The
    /// callback receives either the value or the original panic payload.
    ///
    /// # Panics
    ///
    /// Panics if the pool's thread limit is zero, or if no worker is running
    /// and the thread for it cannot be created.
    pub fn dispatch<D: Dispatchable>(&self, task: D) -> C::Handle<D::Output>
    where
        C: Callback<Input<D::Output> = thread::Result<D::Output>>,
    {
        self.dispatch_with(&self.callback, task)
    }

    pub(crate) fn dispatch_with<B, D>(&self, callback: &B, task: D) -> B::Handle<D::Output>
    where
        D: Dispatchable,
        B: Callback<Input<D::Output> = thread::Result<D::Output>>,
    {
        assert!(
            self.workers.limit > 0,
            "the thread pool is needed but no worker thread is running"
        );
        let (handle, callback) = callback.prepare::<D::Output>();
        let job = move || {
            let result = catch_unwind(AssertUnwindSafe(|| task.run()));
            // Even a successful send can drop the result if the receiver exits
            // during wakeup. The destructor's panic payload may also panic.
            if let Err(panic) = catch_unwind(AssertUnwindSafe(|| callback(result))) {
                std::mem::forget(panic);
            }
        };
        self.sender
            .send(Box::new(job))
            .expect("the pool owns a receiver");
        self.workers.grow();
        handle
    }
}

type Completion = (FrozenKey, io::Result<usize>);

pub(crate) struct CompletionQueue {
    sender: Option<Sender<thread::Result<Completion>>>,
    receiver: Receiver<thread::Result<Completion>>,
    waker: Waker,
}

impl Callback for CompletionQueue {
    type Handle<T> = ();
    type Input<T> = thread::Result<Completion>;

    fn prepare<T: Send + 'static>(
        &self,
    ) -> ((), impl FnOnce(thread::Result<Completion>) + Send + 'static) {
        let sender = self.sender.as_ref().expect("driver is running").clone();
        let waker = self.waker.clone();
        ((), move |result| {
            if sender.send(result).is_ok() {
                waker.wake();
            }
        })
    }
}

impl AsyncifyPool<CompletionQueue> {
    pub(crate) fn for_driver(builder: &ProactorBuilder, waker: Waker) -> Self {
        let (sender, receiver) = unbounded();
        builder.pool_builder.create_or_reuse(CompletionQueue {
            sender: Some(sender),
            receiver,
            waker,
        })
    }

    pub(crate) fn drain_for_drop(&mut self, deadline: Instant) {
        // Each pending op holds a sender. Drain here so the last worker
        // cannot drop queued FrozenKeys off their owning thread.
        drop(self.callback.sender.take());
        loop {
            match self.callback.receiver.recv_deadline(deadline) {
                Ok(Ok((key, result))) => key.into_inner().borrow().apply_result(&result),
                Ok(Err(_)) => {}
                Err(RecvTimeoutError::Disconnected) => break,
                Err(RecvTimeoutError::Timeout) => {
                    warn!("leaking in-flight blocking operations on driver drop: timed out");
                    break;
                }
            }
        }
    }

    pub(crate) fn submit(
        &self,
        key: ErasedKey,
        operate: impl FnOnce(&mut RawOp<dyn Carry>) -> io::Result<usize> + Send + 'static,
    ) {
        // SAFETY: Only the worker accesses the operation until completion. Keep
        // the key frozen even if the driver disconnects during the send.
        let mut key = unsafe { key.freeze() };
        self.dispatch(move || {
            let result = catch_unwind_io(AssertUnwindSafe(|| operate(key.as_mut())));
            (key, result)
        });
    }

    #[cfg(polling)]
    pub(crate) fn has_completed(&self) -> bool {
        !self.callback.receiver.is_empty()
    }

    pub(crate) fn poll(&self) -> bool {
        let mut ready = false;
        while let Ok(completion) = self.callback.receiver.try_recv() {
            let (key, result) = completion.unwrap_or_else(|panic| resume_unwind(panic));
            Entry::new(key.into_inner(), result).notify();
            ready = true;
        }
        ready
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    thread_local! {
        pub(super) static FAIL_TO_SPAWN: Cell<bool> = const { Cell::new(false) };
    }

    const TIMEOUT: Duration = Duration::from_secs(10);

    /// The running worker does the jobs if no more threads can be created.
    #[test]
    fn too_many_threads() {
        let (tx, rx) = unbounded();
        let pool = AsyncifyPool::new(4, TIMEOUT, tx);
        let (release, wait) = unbounded::<()>();
        pool.dispatch(move || {
            _ = wait.recv();
            0
        });
        FAIL_TO_SPAWN.set(true);
        for i in 1..=8 {
            pool.dispatch(move || i);
        }
        drop(release);
        let mut results = (0..9)
            .map(|_| rx.recv_timeout(TIMEOUT).unwrap().unwrap())
            .collect::<Vec<_>>();
        results.sort();
        assert_eq!(results, (0..9).collect::<Vec<_>>());
        FAIL_TO_SPAWN.set(false);
    }

    /// The worker may exit at the same time, but no job is lost.
    #[test]
    fn too_many_threads_with_exiting_worker() {
        for i in 0..400 {
            let (tx, rx) = unbounded();
            let pool = AsyncifyPool::new(2, Duration::from_micros(50), tx);
            pool.dispatch(|| 0);
            assert_eq!(rx.recv_timeout(TIMEOUT).unwrap().unwrap(), 0);
            FAIL_TO_SPAWN.set(true);
            for _ in 0..20 {
                // Dispatch when the worker is about to exit.
                let start = Instant::now();
                while start.elapsed() < Duration::from_nanos(40_000 + i * 200) {}
                let res = catch_unwind(AssertUnwindSafe(|| pool.dispatch(|| 1)));
                if res.is_err() {
                    break;
                }
                assert_eq!(rx.recv_timeout(TIMEOUT).unwrap().unwrap(), 1);
            }
            FAIL_TO_SPAWN.set(false);
        }
    }

    #[test]
    #[should_panic(expected = "failed to spawn a blocking worker")]
    fn no_worker() {
        let pool = AsyncifyPool::new(1, TIMEOUT, Oneshot);
        FAIL_TO_SPAWN.set(true);
        _ = pool.dispatch(|| ());
    }
}
