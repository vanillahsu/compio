//! How the workers divide the tasks.

use std::{
    collections::HashMap,
    future::poll_fn,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{Receiver, RecvTimeoutError, Sender, channel},
    },
    task::Poll,
    thread::{self, ThreadId, sleep},
    time::{Duration, Instant},
};

use compio_dispatcher::{Dispatcher, JoinError};
use compio_runtime::Runtime;
use futures_util::poll;

const TIMEOUT: Duration = Duration::from_secs(20);

fn build(threads: usize, concurrent: bool) -> Dispatcher {
    Dispatcher::builder()
        .worker_threads(NonZeroUsize::new(threads).unwrap())
        .concurrent(concurrent)
        .build()
        .unwrap()
}

/// Run it in another thread, and fail instead of waiting forever.
fn with_timeout<F: AsyncFnOnce() + Send + 'static>(f: F) {
    let (tx, rx) = channel();
    let thread = thread::spawn(move || {
        Runtime::new().unwrap().block_on(f());
        tx.send(()).unwrap();
    });
    if rx.recv_timeout(TIMEOUT) == Err(RecvTimeoutError::Timeout) {
        panic!("timeout");
    }
    thread.join().unwrap();
}

fn join(dispatcher: Dispatcher) {
    with_timeout(async || dispatcher.join().await.unwrap());
}

/// Block a worker until the sender is dropped.
fn block(dispatcher: &Dispatcher) -> Sender<()> {
    let (gate, wait) = channel::<()>();
    let (tx, started) = channel();
    drop(
        dispatcher
            .dispatch(async move || {
                tx.send(()).unwrap();
                wait.recv().ok();
            })
            .unwrap(),
    );
    started.recv_timeout(TIMEOUT).expect("no worker is free");
    gate
}

async fn yield_once() {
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

/// Dispatch tasks which send the ID of their thread after `time`.
fn dispatch_ids(dispatcher: &Dispatcher, n: usize, time: Duration) -> Receiver<ThreadId> {
    let (tx, rx) = channel();
    for _ in 0..n {
        let tx = tx.clone();
        drop(
            dispatcher
                .dispatch(async move || {
                    sleep(time);
                    tx.send(thread::current().id()).unwrap();
                })
                .unwrap(),
        );
    }
    rx
}

/// The first worker doesn't take the whole queue.
#[test]
fn burst_is_divided() {
    const WORKERS: usize = 4;
    const TASKS: usize = 64;

    let dispatcher = build(WORKERS, true);
    let mut gates = (0..WORKERS).map(|_| block(&dispatcher)).collect::<Vec<_>>();
    let rx = dispatch_ids(&dispatcher, TASKS, Duration::from_millis(5));
    // Only one worker can take the tasks until it has run the first one.
    gates.pop();
    let first = rx.recv_timeout(TIMEOUT).unwrap();
    drop(gates);

    let mut counts = HashMap::from([(first, 1)]);
    for _ in 1..TASKS {
        *counts.entry(rx.recv_timeout(TIMEOUT).unwrap()).or_default() += 1;
    }
    let max = *counts.values().max().unwrap();
    assert!(max <= TASKS / 2, "{counts:?}");
    join(dispatcher);
}

/// A worker takes its share at once, but not more.
#[test]
fn share() {
    const TASKS: usize = 40;

    let dispatcher = build(2, true);
    let mut gates = vec![block(&dispatcher), block(&dispatcher)];
    // The first one of these blocks the first worker with its share.
    let (gate, wait) = channel::<()>();
    let (tx, started) = channel();
    drop(
        dispatcher
            .dispatch(async move || {
                tx.send(()).unwrap();
                wait.recv().ok();
            })
            .unwrap(),
    );
    let rx = dispatch_ids(&dispatcher, TASKS - 1, Duration::ZERO);
    gates.pop();
    started.recv_timeout(TIMEOUT).unwrap();
    drop(gates);
    for _ in 0..TASKS / 2 {
        rx.recv_timeout(TIMEOUT).unwrap();
    }
    assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());

    drop(gate);
    for _ in 0..TASKS / 2 - 1 {
        rx.recv_timeout(TIMEOUT).unwrap();
    }
    join(dispatcher);
}

/// A nested `block_on` can wait for a task which is still in the queue, even if
/// no other worker is free.
#[test]
fn nested_block_on() {
    let dispatcher = build(2, true);
    let mut gates = vec![block(&dispatcher), block(&dispatcher)];
    let (tx, rx) = channel();
    let (sender, receiver) = flume::bounded::<()>(1);
    drop(
        dispatcher
            .dispatch(async move || {
                Runtime::with_current(|rt| rt.block_on(receiver.recv_async())).unwrap();
                tx.send(()).unwrap();
            })
            .unwrap(),
    );
    drop(
        dispatcher
            .dispatch(async move || sender.send(()).unwrap())
            .unwrap(),
    );
    gates.pop();
    rx.recv_timeout(TIMEOUT).expect("the task is not taken");
    drop(gates);
    join(dispatcher);
}

/// A nested `block_on` which panics cancels the tasks of the worker, but the
/// worker still takes others.
#[test]
fn nested_panic() {
    let dispatcher = build(1, true);
    for _ in 0..3 {
        let gate = block(&dispatcher);
        for _ in 0..200 {
            drop(
                dispatcher
                    .dispatch(async || {
                        Runtime::with_current(|rt| rt.block_on(async { panic!("expected") }))
                    })
                    .unwrap(),
            );
        }
        drop(gate);
        let rx = dispatch_ids(&dispatcher, 1, Duration::ZERO);
        // It may be cancelled by the others.
        assert_ne!(rx.recv_timeout(TIMEOUT), Err(RecvTimeoutError::Timeout));
        drop(block(&dispatcher));
    }
    join(dispatcher);
}

/// A nested `block_on` which panics doesn't leave the tasks in the queue, if
/// another nested one waits for them.
#[test]
fn nested_panic_with_queue() {
    let dispatcher = build(2, true);
    let mut gates = vec![block(&dispatcher), block(&dispatcher)];
    let (tx, rx) = channel();
    let (sender, receiver) = flume::bounded::<()>(1);
    drop(
        dispatcher
            .dispatch(async move || {
                Runtime::with_current(|rt| rt.block_on(receiver.recv_async())).ok();
                tx.send(()).unwrap();
            })
            .unwrap(),
    );
    drop(
        dispatcher
            .dispatch(async || {
                Runtime::with_current(|rt| rt.block_on(async { panic!("expected") }))
            })
            .unwrap(),
    );
    // The first worker leaves these in the queue.
    let _others = dispatch_ids(&dispatcher, 2, Duration::ZERO);
    drop(
        dispatcher
            .dispatch(async move || {
                sender.send(()).ok();
            })
            .unwrap(),
    );
    gates.pop();
    rx.recv_timeout(TIMEOUT)
        .expect("the task is neither taken nor cancelled");
    drop(gates);
    join(dispatcher);
}

/// A blocked worker doesn't get the tasks which another one could run.
#[test]
fn blocked_worker() {
    let dispatcher = build(2, true);
    for i in 0..20 {
        let gate = block(&dispatcher);
        // The workers get the tasks in turn if both of them wait.
        for _ in 0..2 {
            sleep(Duration::from_millis(1));
            let rx = dispatch_ids(&dispatcher, 1, Duration::ZERO);
            assert!(rx.recv_timeout(TIMEOUT).is_ok(), "round {i}");
        }
        drop(gate);
    }
    join(dispatcher);
}

/// A worker which is polled many times while it waits for tasks isn't woken
/// many times.
#[test]
fn busy_worker_is_registered_once() {
    const BURST: usize = 8;

    let dispatcher = build(2, true);
    for i in 0..10 {
        let slow = Arc::new(AtomicBool::new(true));
        let polls = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (gate, wait) = channel::<()>();
        let (tx, blocked) = channel();
        drop(
            dispatcher
                .dispatch({
                    let (slow, polls, stop) = (slow.clone(), polls.clone(), stop.clone());
                    async move || {
                        while !stop.load(Ordering::Relaxed) {
                            if slow.load(Ordering::Relaxed) {
                                sleep(Duration::from_micros(100));
                            }
                            polls.fetch_add(1, Ordering::Relaxed);
                            yield_once().await;
                        }
                        tx.send(()).unwrap();
                        wait.recv().ok();
                    }
                })
                .unwrap(),
        );
        // The worker waits for tasks after one tick, i.e. 61 polls of this one.
        let start = Instant::now();
        while polls.load(Ordering::Relaxed) < 130 {
            assert!(start.elapsed() < TIMEOUT);
            sleep(Duration::from_millis(1));
        }
        // The busy worker is woken in vain, because the other one is faster
        // and takes all tasks. Then it is polled many times.
        let rx = dispatch_ids(&dispatcher, BURST, Duration::ZERO);
        for _ in 0..BURST {
            rx.recv_timeout(TIMEOUT).unwrap();
        }
        slow.store(false, Ordering::Relaxed);
        sleep(Duration::from_millis(10));
        stop.store(true, Ordering::Relaxed);
        blocked.recv_timeout(TIMEOUT).unwrap();

        // The blocked worker may still get one wakeup, but not more.
        let rxs = (0..4)
            .map(|_| {
                sleep(Duration::from_millis(1));
                dispatch_ids(&dispatcher, 1, Duration::ZERO)
            })
            .collect::<Vec<_>>();
        for rx in rxs {
            assert!(rx.recv_timeout(TIMEOUT).is_ok(), "round {i}");
        }
        drop(gate);
    }
    join(dispatcher);
}

/// The tasks in the queue don't delay `join`.
#[test]
fn join_cancels_the_queue() {
    const TASKS: usize = 400;

    let dispatcher = build(2, true);
    let gates = [block(&dispatcher), block(&dispatcher)];
    let run = Arc::new(AtomicUsize::new(0));
    let handles = (0..TASKS)
        .map(|_| {
            let run = run.clone();
            dispatcher
                .dispatch(async move || {
                    run.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap()
        })
        .collect::<Vec<_>>();

    with_timeout(async move || {
        let mut join = std::pin::pin!(dispatcher.join());
        assert!(poll!(join.as_mut()).is_pending());
        drop(gates);
        join.await.unwrap();

        let mut finished = 0;
        for handle in handles {
            match handle.await {
                Ok(()) => finished += 1,
                Err(JoinError::Cancelled) => {}
                Err(e) => panic!("{e:?}"),
            }
        }
        assert_eq!(finished, run.load(Ordering::Relaxed));
        assert!(finished < TASKS / 2, "{finished}");
    });
}

/// Without concurrency, a task starts after the previous one has finished.
#[test]
fn sequential() {
    let dispatcher = build(1, false);
    let running = Arc::new(AtomicUsize::new(0));
    let handles = (0..50)
        .map(|_| {
            let running = running.clone();
            dispatcher
                .dispatch(async move || {
                    assert_eq!(running.fetch_add(1, Ordering::Relaxed), 0);
                    for _ in 0..3 {
                        yield_once().await;
                    }
                    running.fetch_sub(1, Ordering::Relaxed);
                })
                .unwrap()
        })
        .collect::<Vec<_>>();
    with_timeout(async move || {
        for handle in handles {
            handle.await.unwrap();
        }
        dispatcher.join().await.unwrap();
    });
}

/// Without concurrency, `join` waits for the queue.
#[test]
fn join_waits_if_sequential() {
    const TASKS: usize = 20;

    let dispatcher = build(1, false);
    let gate = block(&dispatcher);
    let rx = dispatch_ids(&dispatcher, TASKS, Duration::ZERO);
    with_timeout(async move || {
        let mut join = std::pin::pin!(dispatcher.join());
        assert!(poll!(join.as_mut()).is_pending());
        drop(gate);
        join.await.unwrap();
    });
    assert_eq!(rx.try_iter().count(), TASKS);
}
