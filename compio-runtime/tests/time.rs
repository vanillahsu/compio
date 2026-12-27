#![cfg(feature = "time")]

use std::time::Duration;

use compio_runtime::{
    Runtime,
    time::{interval, sleep, timeout},
};
use futures_util::future::{Either, select};

#[test]
fn very_long_duration() {
    Runtime::new().unwrap().block_on(async {
        let value = timeout(Duration::MAX, async {
            sleep(Duration::from_millis(5)).await;
            1
        });
        assert_eq!(value.await, Ok(1));

        let short = std::pin::pin!(sleep(Duration::from_millis(5)));
        let long = std::pin::pin!(sleep(Duration::MAX));
        assert!(matches!(select(short, long).await, Either::Left(_)));

        // The driver waits with a long timeout only.
        let (tx, rx) = oneshot::async_channel();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            tx.send(2).unwrap();
        });
        assert_eq!(timeout(Duration::MAX, rx).await.unwrap(), Ok(2));
    });
}

#[test]
fn very_long_interval() {
    Runtime::new().unwrap().block_on(async {
        let mut interval = interval(Duration::MAX);
        interval.tick().await;
        let next = timeout(Duration::from_millis(5), interval.tick()).await;
        assert!(next.is_err());
    });
}

#[test]
fn interval_keeps_phase() {
    Runtime::new().unwrap().block_on(async {
        let mut interval = interval(Duration::from_millis(20));
        let start = interval.tick().await;
        sleep(Duration::from_millis(50)).await;
        let next = interval.tick().await;
        // The clock may be less precise than a nanosecond.
        let rem = (next - start).as_nanos() % 20_000_000;
        assert!(rem.min(20_000_000 - rem) < 500, "{rem}");
        assert!(next - start >= Duration::from_millis(60));
    });
}
