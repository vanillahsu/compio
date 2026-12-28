//! A busy runtime should not keep the other futures of the thread from running.

#![cfg(unix)]

use std::time::{Duration, Instant};

use compio_compat::{FuturesAdapter, RuntimeCompat};
use compio_runtime::Runtime;
use futures_util::future::{Either, select};

#[test]
fn busy_runtime_gives_way() {
    const LIMIT: Duration = Duration::from_secs(5);

    let runtime = RuntimeCompat::<FuturesAdapter>::new(Runtime::new().unwrap()).unwrap();
    let busy = Box::pin(runtime.execute(async {
        let start = Instant::now();
        while start.elapsed() < LIMIT {
            compio_runtime::yield_now().await;
        }
    }));
    let timers = Box::pin(async {
        for _ in 0..20 {
            async_io::Timer::after(Duration::from_millis(2)).await;
        }
    });
    match futures_executor::block_on(select(busy, timers)) {
        Either::Left(_) => panic!("the timers cannot run"),
        Either::Right(_) => {}
    };
}
