//! The future of `block_on` and a task keep waking each other.

#![cfg(feature = "time")]

use std::{
    cell::Cell,
    future::poll_fn,
    rc::Rc,
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use compio_runtime::{Runtime, spawn, time::sleep};

/// Run `future` in a task while the future of `block_on` never waits.
fn run_busy(future: impl Future<Output = ()> + 'static) {
    const LIMIT: Duration = Duration::from_secs(10);

    Runtime::new().unwrap().block_on(async {
        let done = Rc::new(Cell::new(false));
        let done_2 = done.clone();
        spawn(async move {
            future.await;
            done_2.set(true);
        })
        .detach();

        let wakers = Rc::new(Cell::new([const { None::<Waker> }; 2]));
        let wakers_2 = wakers.clone();
        // Take the waker of the other side, and leave the own one.
        let swap = |wakers: &Cell<[Option<Waker>; 2]>, me: usize, waker: &Waker| {
            let mut both = wakers.take();
            both[me] = Some(waker.clone());
            let other = both[1 - me].take();
            wakers.set(both);
            if let Some(other) = other {
                other.wake();
            }
        };
        let _task = spawn(poll_fn(move |cx| {
            swap(&wakers_2, 1, cx.waker());
            Poll::<()>::Pending
        }));
        let start = Instant::now();
        poll_fn(|cx| {
            if done.get() {
                return Poll::Ready(());
            }
            assert!(start.elapsed() < LIMIT, "the driver is not polled");
            swap(&wakers, 0, cx.waker());
            Poll::Pending
        })
        .await;
    });
}

#[test]
fn timers() {
    run_busy(async {
        for _ in 0..10 {
            sleep(Duration::from_millis(2)).await;
        }
    });
}

/// The driver is polled in every round if the rounds are slow.
#[test]
fn slow_rounds() {
    const ROUNDS: u32 = 24;
    const ROUND: Duration = Duration::from_millis(10);

    Runtime::new().unwrap().block_on(async {
        let expired = Rc::new(Cell::new(0));
        let expired_2 = expired.clone();
        let _task = spawn(async move {
            loop {
                sleep(ROUND * 3 / 2).await;
                expired_2.set(expired_2.get() + 1);
            }
        });
        let mut rounds = 0;
        poll_fn(|cx| {
            if rounds == ROUNDS {
                return Poll::Ready(());
            }
            rounds += 1;
            std::thread::sleep(ROUND);
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
        // The timer is set in a round, expires in the second one after it, and
        // the task runs in the third one.
        assert!(expired.get() >= ROUNDS / 3 - 1, "{}", expired.get());
    });
}
