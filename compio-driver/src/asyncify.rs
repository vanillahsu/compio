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

#[cfg(polling)]
mod file;
#[cfg(polling)]
pub(crate) use file::FileAccess;

/// It runs the task, or only reports the error if there's no worker for it.
type Job = Box<dyn FnOnce(Result<(), &io::Error>) + Send>;

/// The error of a task for which no worker could be created.
fn no_worker(e: &io::Error) -> io::Error {
    // Don't keep the kind. It's usually `WouldBlock`, but it doesn't mean that
    // the operation should wait for the fd.
    io::Error::other(format!("failed to spawn a blocking worker: {e}"))
}

/// Deliver a result from the worker.
fn complete<T>(callback: impl FnOnce(T), result: T) {
    // Even a successful send can drop the result if the receiver exits during
    // wakeup. The destructor's panic payload may also panic.
    if let Err(panic) = catch_unwind(AssertUnwindSafe(|| callback(result))) {
        std::mem::forget(panic);
    }
}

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
    /// held. Hence a queued job is always taken if there's a worker. If there's
    /// none and no thread can be created, the queued jobs fail.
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
            // A worker will take the job.
            Err(_e) if *count > 0 => {
                warn!("failed to spawn a blocking worker: {_e}");
            }
            Err(e) => {
                warn!("failed to spawn the only blocking worker: {e}");
                let jobs = self.receiver.drain().collect::<Vec<_>>();
                // The callbacks are not ours.
                drop(count);
                for job in jobs {
                    job(Err(&e));
                }
            }
        }
    }

    fn run(self: &Arc<Self>) {
        loop {
            let result = catch_unwind(AssertUnwindSafe(|| {
                while let Ok(f) = self.receiver.recv_timeout(self.timeout) {
                    f(Ok(()));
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
    /// If no worker is running and the thread for it cannot be created, the
    /// task is dropped, and the callback receives an error. Use
    /// [`JoinError::try_into_spawn_error`] to get the reason.
    ///
    /// # Panics
    ///
    /// Panics if the pool's thread limit is zero.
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
        let (handle, callback) = callback.prepare::<D::Output>();
        self.queue(Box::new(move |worker| {
            let result = match worker {
                Ok(()) => catch_unwind(AssertUnwindSafe(|| task.run())),
                Err(e) => {
                    complete(drop, task);
                    Err(JoinError::no_thread(no_worker(e)))
                }
            };
            complete(callback, result);
        }));
        handle
    }

    fn queue(&self, job: Job) {
        queue_job(&self.sender, &self.workers, job);
    }
}

fn queue_job(sender: &Sender<Job>, workers: &Arc<Workers>, job: Job) {
    assert!(
        workers.limit > 0,
        "the thread pool is needed but no worker thread is running"
    );
    sender.send(job).expect("the pool owns a receiver");
    workers.grow();
}

type Completion = (FrozenKey, io::Result<usize>);

pub(crate) struct CompletionQueue {
    sender: Option<Sender<thread::Result<Completion>>>,
    receiver: Receiver<thread::Result<Completion>>,
    waker: Waker,
    /// Created for the first file.
    #[cfg(polling)]
    files: std::cell::OnceCell<Option<file::FileQueues>>,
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
            #[cfg(polling)]
            files: std::cell::OnceCell::new(),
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
        self.queue(Box::new(self.job(key, operate)));
    }

    /// The same as [`AsyncifyPool::submit`] for an operation which reads or
    /// writes a whole file.
    #[cfg(polling)]
    pub(crate) fn submit_file(
        &self,
        access: FileAccess,
        key: ErasedKey,
        operate: impl FnOnce(&mut RawOp<dyn Carry>) -> io::Result<usize> + Send + 'static,
    ) {
        let files = self
            .callback
            .files
            .get_or_init(|| file::FileQueues::new(&self.sender, &self.workers));
        match files {
            Some(files) => files.submit(access, self.job(key, operate)),
            None => self.submit(key, operate),
        }
    }

    /// The returned job never panics.
    fn job(
        &self,
        key: ErasedKey,
        operate: impl FnOnce(&mut RawOp<dyn Carry>) -> io::Result<usize> + Send + 'static,
    ) -> impl FnOnce(Result<(), &io::Error>) + Send + 'static {
        // SAFETY: Only the worker accesses the operation until completion. Keep
        // the key frozen even if the driver disconnects during the send.
        let mut key = unsafe { key.freeze() };
        let ((), callback) = self.callback.prepare::<Completion>();
        move |worker| {
            let result = match worker {
                Ok(()) => catch_unwind_io(AssertUnwindSafe(|| operate(key.as_mut()))),
                Err(e) => Err(no_worker(e)),
            };
            complete(callback, Ok((key, result)));
        }
    }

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
                pool.dispatch(|| 1);
                match rx.recv_timeout(TIMEOUT).unwrap() {
                    Ok(res) => assert_eq!(res, 1),
                    // It has exited.
                    res => {
                        assert!(spawn_error(res));
                        break;
                    }
                }
            }
            FAIL_TO_SPAWN.set(false);
        }
    }

    fn spawn_error(res: Result<impl Sized, JoinError>) -> bool {
        match res {
            Err(e) => e
                .try_into_spawn_error()
                .is_ok_and(|e| e.to_string().contains("failed to spawn")),
            Ok(_) => false,
        }
    }

    /// The task fails, but the pool can be used again.
    #[test]
    fn no_worker() {
        let pool = AsyncifyPool::new(1, TIMEOUT, Oneshot);
        let task = Arc::new(());
        FAIL_TO_SPAWN.set(true);
        let t = task.clone();
        let mut handle = pool.dispatch(move || drop(t));
        assert!(spawn_error(handle.try_join()));
        assert_eq!(Arc::strong_count(&task), 1);

        // Other callbacks get the error, too.
        let (tx, rx) = unbounded();
        pool.with_callback(tx).dispatch(|| ());
        assert!(spawn_error(rx.try_recv().unwrap()));

        FAIL_TO_SPAWN.set(false);
        let (tx, rx) = unbounded();
        pool.with_callback(tx).dispatch(|| 1);
        assert_eq!(rx.recv_timeout(TIMEOUT).unwrap().unwrap(), 1);
    }

    /// Submit an operation, and wait for the result.
    fn run<T: crate::OpCode + 'static>(
        driver: &mut crate::Proactor,
        op: T,
    ) -> compio_buf::BufResult<usize, T> {
        use crate::PushEntry;

        let mut key = match driver.push(op) {
            PushEntry::Pending(key) => key,
            PushEntry::Ready(res) => return res,
        };
        let start = Instant::now();
        loop {
            // It should not wait for the timeout.
            driver.poll(Some(TIMEOUT)).unwrap();
            assert!(start.elapsed() < TIMEOUT / 2);
            match driver.pop(key) {
                PushEntry::Pending(k) => key = k,
                PushEntry::Ready(res) => return res,
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn no_worker_for_op() {
        use compio_buf::BufResult;

        let mut driver = crate::Proactor::new().unwrap();
        let op = || crate::op::Asyncify::new(|| BufResult(Ok(1), ()));
        FAIL_TO_SPAWN.set(true);
        let e = run(&mut driver, op()).0.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::Other);
        assert!(e.to_string().contains("failed to spawn"));
        FAIL_TO_SPAWN.set(false);
        assert_eq!(run(&mut driver, op()).0.unwrap(), 1);
    }

    /// The file is closed even if the operation can't run.
    #[test]
    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    fn no_worker_for_close() {
        use std::{io::Read, os::unix::net::UnixStream};

        let mut driver = crate::Proactor::new().unwrap();
        for fail in [true, false] {
            let (a, mut b) = UnixStream::pair().unwrap();
            b.set_read_timeout(Some(TIMEOUT)).unwrap();
            FAIL_TO_SPAWN.set(fail);
            let res = run(&mut driver, crate::op::CloseFile::new(a.into())).0;
            FAIL_TO_SPAWN.set(false);
            // io_uring doesn't need a thread.
            if !driver.driver_type().is_iouring() {
                assert_eq!(res.is_err(), fail);
            }
            assert_eq!(b.read(&mut [0]).unwrap(), 0);
        }
    }

    /// The entry for the ring is created, but the kernel never runs it.
    #[test]
    #[cfg(io_uring)]
    fn close_not_run_by_kernel() {
        use std::{io::Read, os::unix::net::UnixStream};

        use crate::{DriverType, Proactor, op::CloseFile};

        // The ring doesn't support it, and there's no thread.
        let mut builder = Proactor::builder();
        builder.driver_type(DriverType::IoUring).iopoll(true);
        let Ok(mut driver) = builder.build() else {
            return;
        };
        let (a, mut b) = UnixStream::pair().unwrap();
        b.set_read_timeout(Some(TIMEOUT)).unwrap();
        FAIL_TO_SPAWN.set(true);
        let res = run(&mut driver, CloseFile::new(a.into())).0;
        FAIL_TO_SPAWN.set(false);
        assert!(res.is_err());
        assert_eq!(b.read(&mut [0]).unwrap(), 0);
    }
}
