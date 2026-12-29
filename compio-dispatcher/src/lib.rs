//! Multithreading dispatcher.

#![allow(unused_features)]
#![warn(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![doc(
    html_logo_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]
#![doc(
    html_favicon_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]

mod error;
mod task;

use std::{
    cell::Cell,
    collections::HashSet,
    future::poll_fn,
    io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
    rc::Rc,
    sync::mpsc,
    task::Poll,
    thread::{self, available_parallelism},
};

use compio_driver::{AsyncifyPool, Callback, Oneshot, ProactorBuilder};
pub use compio_driver::{JoinError, SpawnHandle};
use compio_runtime::{ResumeUnwind, Runtime, SpawnMeta};
use flume::{Receiver, RecvError, Sender, r#async::RecvFut, unbounded};

pub use crate::error::DispatchError;
use crate::task::Spawning;

/// The dispatcher. It manages the threads and dispatches the tasks.
///
/// # Scheduling
///
/// The workers share one queue. A worker which is ready for more tasks takes
/// its share of the queue, i.e. the length divided by the number of workers,
/// and lets the runtime run ready tasks for one tick before it takes others. A
/// task never moves to another worker after it is taken.
///
/// That divides a burst among the workers, and a worker which is blocked by a
/// task doesn't keep the rest of the queue. It has a cost if all workers
/// already have many ready tasks: a burst of very short tasks takes longer
/// than if the first worker took all of them, because each worker has to run
/// its other tasks first.
///
/// A task should not block its worker. If it does, the tasks which the worker
/// has already taken wait for it. If the worker was waiting for tasks when it
/// was blocked, it may also delay one task in the queue until more tasks are
/// dispatched or it is ready again, even if another worker is idle.
///
/// In particular, a task should not wait for another dispatched task in a
/// nested [`Runtime::block_on`]. If all workers do that, nobody runs the tasks
/// which are dispatched later. If a nested one panics, the tasks of the worker
/// and the ones in the queue may be cancelled.
///
/// If [`DispatcherBuilder::concurrent`] is `false`, a worker takes only one
/// task, and finishes it before it takes the next one.
#[derive(Debug)]
pub struct Dispatcher {
    sender: Sender<Spawning>,
    workers: Vec<SpawnHandle<()>>,
    pool: AsyncifyPool,
}

impl Dispatcher {
    /// Build the dispatcher with builder.
    #[track_caller]
    pub(crate) fn build(builder: DispatcherBuilder) -> io::Result<Self> {
        let DispatcherBuilder {
            nthreads,
            concurrent,
            stack_size,
            mut thread_affinity,
            mut names,
            mut proactor_builder,
        } = builder;
        proactor_builder.force_reuse_thread_pool();
        let pool = proactor_builder.create_or_get_thread_pool();
        let (sender, receiver) = unbounded::<Spawning>();
        // Captured out here, since `#[track_caller]` does not reach into the
        // closures the threads run, and every worker belongs to this call.
        let meta = SpawnMeta::capture().named("dispatcher::worker");

        let (started, starting) = mpsc::channel::<io::Result<()>>();
        let mut spawn_error = None;
        let mut workers = Vec::with_capacity(nthreads);
        for index in 0..nthreads {
            let proactor_builder = proactor_builder.clone();
            let receiver = receiver.clone();
            let started = started.clone();

            let thread_builder = thread::Builder::new();
            let thread_builder = if let Some(s) = stack_size {
                thread_builder.stack_size(s)
            } else {
                thread_builder
            };
            let thread_builder = if let Some(f) = &mut names {
                thread_builder.name(f(index))
            } else {
                thread_builder
            };

            let cpus = if let Some(f) = &mut thread_affinity {
                f(index)
            } else {
                HashSet::new()
            };
            let (handle, callback) = Oneshot.prepare::<()>();
            let worker = move || {
                let runtime = catch_unwind(AssertUnwindSafe(|| {
                    Runtime::builder()
                        .with_proactor(proactor_builder)
                        .thread_affinity(cpus)
                        .build()
                }))
                .unwrap_or_else(|panic| {
                    std::mem::forget(panic);
                    Err(io::Error::other("a dispatcher worker panicked at start"))
                });
                let runtime = match runtime {
                    Ok(runtime) => runtime,
                    Err(e) => {
                        started.send(Err(e)).ok();
                        return;
                    }
                };
                started.send(Ok(())).ok();
                runtime.block_on_at(
                    async move {
                        if concurrent {
                            run_concurrently(receiver, nthreads, meta).await;
                        } else {
                            while let Ok(spawning) = recv(&receiver).await {
                                spawning.spawn().await.ok();
                            }
                        }
                    },
                    meta,
                );
                // `build` waits for it if another worker can't start.
                drop(runtime);
                drop(started);
            };
            let res = thread_builder.spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(worker));
                ignore_panic(|| callback(result));
            });
            if let Err(e) = res {
                spawn_error = Some(e);
                break;
            }
            workers.push(handle);
        }
        drop(started);

        // Each worker sends one result.
        let error = spawn_error.or_else(|| {
            starting
                .iter()
                .take(workers.len())
                .find_map(|result| result.err())
        });
        if let Some(e) = error {
            // Stop the other workers, and wait until their resources are
            // released.
            drop(sender);
            starting.iter().for_each(drop);
            return Err(e);
        }

        Ok(Self {
            sender,
            workers,
            pool,
        })
    }

    /// Create the dispatcher with default config. See
    /// [`DispatcherBuilder::build`] for the errors.
    #[track_caller]
    pub fn new() -> io::Result<Self> {
        Self::builder().build()
    }

    /// Create a builder to build a dispatcher.
    pub fn builder() -> DispatcherBuilder {
        DispatcherBuilder::default()
    }

    /// Dispatch a task to the threads
    ///
    /// The provided `f` should be [`Send`] because it will be send to another
    /// thread before calling. The returned [`Future`] need not to be [`Send`]
    /// because it will be executed on only one thread.
    ///
    /// # Error
    ///
    /// If all threads have panicked, this method will return an error with the
    /// sent closure.
    #[track_caller]
    pub fn dispatch<F, R>(&self, f: F) -> Result<SpawnHandle<R>, DispatchError<F>>
    where
        F: AsyncFnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let meta = SpawnMeta::capture().named("dispatch");
        Spawning::send(&self.sender, f, meta)
    }

    /// Dispatch a blocking task to the threads.
    ///
    /// Blocking pool of the dispatcher will be obtained from the proactor
    /// builder. So any configuration of the proactor's blocking pool will be
    /// applied to the dispatcher.
    ///
    /// If all workers are busy, the task is queued without waiting. If there's
    /// no worker, and no thread can be created, the handle returns an error.
    ///
    /// # Panics
    ///
    /// Panics if the pool's thread limit is zero.
    pub fn dispatch_blocking<Fn, R>(&self, f: Fn) -> SpawnHandle<R>
    where
        Fn: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.pool.dispatch(f)
    }

    /// Stop the dispatcher and wait for all worker runtimes to shut down.
    ///
    /// This does not wait for the dispatched tasks: the ones which are not
    /// finished are cancelled, and their [`SpawnHandle`]s return
    /// [`JoinError::Cancelled`]. Await the handles first if the tasks should
    /// finish. But if [`DispatcherBuilder::concurrent`] is `false`, this waits
    /// for all of them, including the ones in the queue. It always waits for a
    /// task which blocks its worker.
    ///
    /// The tasks of [`dispatch_blocking`](Self::dispatch_blocking) are neither
    /// awaited nor cancelled.
    ///
    /// This does not wait for thread-local destructors, which may themselves
    /// need the calling runtime to make progress.
    ///
    /// # Panics
    ///
    /// If a worker runtime panicked, resume its panic after all runtimes have
    /// stopped. Task panics are reported through their [`SpawnHandle`]s.
    pub async fn join(self) -> io::Result<()> {
        drop(self.sender);
        let mut result = Ok(());
        for worker in self.workers {
            let Err(error) = worker.await else {
                continue;
            };
            if result.is_ok() {
                result = Err(error);
            } else {
                ignore_panic(|| drop(error));
            }
        }
        result
            .resume_unwind()
            .ok_or_else(|| io::Error::other("dispatcher stopped without a result"))
    }
}

/// A builder for [`Dispatcher`].
pub struct DispatcherBuilder {
    nthreads: usize,
    concurrent: bool,
    stack_size: Option<usize>,
    thread_affinity: Option<Box<dyn FnMut(usize) -> HashSet<usize>>>,
    names: Option<Box<dyn FnMut(usize) -> String>>,
    proactor_builder: ProactorBuilder,
}

impl DispatcherBuilder {
    /// Create a builder with default settings.
    pub fn new() -> Self {
        Self {
            nthreads: available_parallelism().map(|n| n.get()).unwrap_or(1),
            concurrent: true,
            stack_size: None,
            thread_affinity: None,
            names: None,
            proactor_builder: ProactorBuilder::new(),
        }
    }

    /// If execute tasks concurrently. Default to be `true`.
    ///
    /// When set to `false`, tasks are executed sequentially without any
    /// concurrency within the thread.
    pub fn concurrent(mut self, concurrent: bool) -> Self {
        self.concurrent = concurrent;
        self
    }

    /// Set the number of worker threads of the dispatcher. The default value is
    /// the CPU number. If the CPU number could not be retrieved, the
    /// default value is 1.
    pub fn worker_threads(mut self, nthreads: NonZeroUsize) -> Self {
        self.nthreads = nthreads.get();
        self
    }

    /// Set the size of stack of the worker threads.
    pub fn stack_size(mut self, s: usize) -> Self {
        self.stack_size = Some(s);
        self
    }

    /// Set the thread affinity for the dispatcher.
    pub fn thread_affinity(mut self, f: impl FnMut(usize) -> HashSet<usize> + 'static) -> Self {
        self.thread_affinity = Some(Box::new(f));
        self
    }

    /// Provide a function to assign names to the worker threads.
    pub fn thread_names(mut self, f: impl (FnMut(usize) -> String) + 'static) -> Self {
        self.names = Some(Box::new(f) as _);
        self
    }

    /// Set the proactor builder for the inner runtimes.
    pub fn proactor_builder(mut self, builder: ProactorBuilder) -> Self {
        self.proactor_builder = builder;
        self
    }

    /// Build the [`Dispatcher`], and wait until its workers are started.
    ///
    /// # Error
    ///
    /// If the thread or the runtime of a worker cannot be created, the other
    /// workers are stopped, and the error is returned.
    #[track_caller]
    pub fn build(self) -> io::Result<Dispatcher> {
        Dispatcher::build(self)
    }
}

impl Default for DispatcherBuilder {
    fn default() -> Self {
        Self::new()
    }
}

fn ignore_panic(f: impl FnOnce()) {
    if let Err(panic) = catch_unwind(AssertUnwindSafe(f)) {
        // Dropping a discarded result or panic payload can itself panic.
        std::mem::forget(panic);
    }
}

/// Take the tasks from the queue, and run them concurrently.
async fn run_concurrently(receiver: Receiver<Spawning>, nthreads: usize, meta: SpawnMeta) {
    let receiver = Rc::new(receiver);
    // The number of times that this future has continued after `run_tasks`.
    let turn = Rc::new(Cell::new(0usize));
    while let Ok(spawning) = recv(&receiver).await {
        spawn_share(spawning, &receiver, nthreads);
        // `join` cancels the tasks, so don't run more of them then.
        if receiver.is_disconnected() {
            continue;
        }
        if !receiver.is_empty() {
            // A nested `block_on` in a task doesn't poll this future, but it
            // may wait for a task in the queue. All workers may be in one, so
            // take the tasks in a spawned task until this future continues.
            let queue = NestedQueue {
                receiver: receiver.clone(),
                turn: turn.clone(),
                current: turn.get(),
                finished: Cell::new(false),
            };
            compio_runtime::spawn_at(
                async move {
                    while queue.is_current()
                        && let Ok(spawning) = queue.receiver.try_recv()
                    {
                        spawn_share(spawning, &queue.receiver, nthreads);
                        run_tasks().await;
                    }
                    queue.finished.set(true);
                },
                meta.named("dispatcher::queue"),
            )
            .detach();
        }
        // Run the ready tasks before waiting for others, so that a new task is
        // not sent to this worker while one of them blocks it.
        run_tasks().await;
        turn.set(turn.get().wrapping_add(1));
    }
}

/// The queue while [`run_concurrently`] is not polled.
struct NestedQueue {
    receiver: Rc<Receiver<Spawning>>,
    turn: Rc<Cell<usize>>,
    current: usize,
    finished: Cell<bool>,
}

impl NestedQueue {
    /// Whether [`run_concurrently`] has not continued.
    fn is_current(&self) -> bool {
        self.turn.get() == self.current
    }
}

impl Drop for NestedQueue {
    fn drop(&mut self) {
        // If a nested `block_on` panics, it cancels all tasks of the runtime,
        // including the one with this queue. An outer `block_on` may still wait
        // for a task in the queue, and nobody would take it, so cancel the
        // queue as well.
        if !self.finished.get() && self.is_current() {
            for _ in 0..self.receiver.len() {
                drop(self.receiver.try_recv());
            }
        }
    }
}

/// Spawn the received task, and the rest of this worker's share of the queue.
///
/// The other workers may need some time to wake up, so leave their shares.
fn spawn_share(first: Spawning, receiver: &Receiver<Spawning>, nthreads: usize) {
    first.spawn().detach();
    for _ in 0..receiver.len() / nthreads {
        let Ok(spawning) = receiver.try_recv() else {
            break;
        };
        spawning.spawn().detach();
    }
}

/// Receive a task.
///
/// After a wakeup without a task, [`RecvFut`] registers itself again each time
/// it is polled. Then the senders wake this worker many times instead of the
/// idle ones, so replace it to be registered only once.
async fn recv(receiver: &Receiver<Spawning>) -> Result<Spawning, RecvError> {
    let mut future = pin!(None::<RecvFut<'_, Spawning>>);
    poll_fn(|cx| {
        // If the old one is dropped after a wakeup while there is a task, it
        // wakes another worker. Try to take the task first.
        if let Some(old) = future.as_mut().as_pin_mut()
            && let Poll::Ready(res) = old.poll(cx)
        {
            return Poll::Ready(res);
        }
        future.set(Some(receiver.recv_async()));
        future
            .as_mut()
            .as_pin_mut()
            .expect("it is just set")
            .poll(cx)
    })
    .await
}

/// Let the runtime run ready tasks for one tick before the caller goes on.
///
/// Unlike [`yield_now`](compio_runtime::future::yield_now), it doesn't need the
/// driver to be polled.
async fn run_tasks() {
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
