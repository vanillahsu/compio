use std::{
    io::ErrorKind,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Wake, Waker},
    time::{Duration, Instant},
};

use compio_buf::BufResult;
use compio_driver::{Key, OpCode, Proactor, PushEntry, op::Asyncify};

fn take_key<T: OpCode, R>(res: PushEntry<Key<T>, R>) -> Key<T> {
    match res {
        PushEntry::Pending(key) => key,
        PushEntry::Ready(_) => {
            unreachable!()
        }
    }
}

fn wait_for<T: OpCode>(driver: &mut Proactor, mut key: Key<T>) -> BufResult<usize, T> {
    loop {
        _ = driver.poll(Some(Duration::from_millis(1)));
        match driver.pop(key) {
            PushEntry::Pending(k) => key = k,
            PushEntry::Ready(res) => break res,
        }
    }
}

#[test]
fn panic() {
    let mut driver = Proactor::builder().thread_pool_limit(1).build().unwrap();

    // make panicking less noisy
    std::panic::set_hook(Box::new(|_| {}));

    let a = take_key(driver.push(Asyncify::new(|| -> BufResult<usize, ()> {
        panic!("this should not blow up driver's thread pool");
    })));
    let b = take_key(driver.push(Asyncify::new(|| BufResult(Ok(1), ()))));

    let res_b = wait_for(&mut driver, b);
    let res_a = catch_unwind(AssertUnwindSafe(|| wait_for(&mut driver, a)));

    _ = std::panic::take_hook(); // restore to default hook

    assert!(res_b.0.is_ok_and(|res| res == 1));
    assert!(res_a.is_err());
}

#[test]
#[should_panic(expected = "the thread pool is needed but no worker thread is running")]
fn disable() {
    let mut driver = Proactor::builder().thread_pool_limit(0).build().unwrap();

    match driver.push(Asyncify::new(|| -> BufResult<usize, ()> {
        panic!("the asyncify operation should not be executed when the thread pool is disabled");
    })) {
        PushEntry::Pending(_) => {}
        PushEntry::Ready(_) => {
            unreachable!()
        }
    }

    driver.poll(None).unwrap();
}

#[test]
fn small_pool() {
    let mut driver = Proactor::builder().thread_pool_limit(1).build().unwrap();
    let (release, blocked) = mpsc::channel();
    let a = take_key(driver.push(Asyncify::new(move || {
        blocked
            .recv_timeout(Duration::from_secs(2))
            .expect("submission must not wait for the occupied worker");
        BufResult(Ok(1), ())
    })));
    let b = take_key(driver.push(Asyncify::new(|| BufResult(Ok(2), ()))));
    release.send(()).unwrap();

    assert_eq!(wait_for(&mut driver, a).0.unwrap(), 1);
    assert_eq!(wait_for(&mut driver, b).0.unwrap(), 2);
}

/// A panic payload which counts its drops, and panics again in each of them.
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        // Unlike the message of `panic!`, this payload isn't allocated. It is
        // leaked on purpose, which the address sanitizer would report.
        std::panic::resume_unwind(Box::new(()));
    }
}

fn bomb(drops: &Arc<AtomicUsize>) -> impl FnOnce() -> BufResult<usize, ()> + Send + 'static {
    let payload = Bomb(drops.clone());
    move || std::panic::panic_any(payload)
}

/// Fail if the closure panics. A [`Bomb`] should not reach the test harness,
/// which waits forever then.
fn no_panic<T>(f: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|panic| {
        std::mem::forget(panic);
        panic!("it should not panic")
    })
}

struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Poll the driver until the condition is met.
fn poll_until(driver: &mut Proactor, cond: impl Fn() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < Duration::from_secs(10));
        _ = no_panic(|| driver.poll(Some(Duration::from_millis(1))));
    }
}

/// Wait until the op has a result, but don't take it.
fn wait_result<T: OpCode>(driver: &mut Proactor, key: &Key<T>) {
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    driver.update_waker(key, &Waker::from(flag.clone()));
    poll_until(driver, || flag.0.load(Ordering::SeqCst));
}

/// Cancelling is what destructors do, so it reports the panic as an error.
#[test]
fn cancel_panicked() {
    let mut driver = Proactor::new().unwrap();
    let drops = Arc::new(AtomicUsize::new(0));

    let key = take_key(driver.push(Asyncify::new(bomb(&drops))));
    wait_result(&mut driver, &key);
    let BufResult(res, _op) = no_panic(|| driver.cancel(key)).expect("the op is completed");
    let err = res.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Other);
    assert!(err.to_string().contains("panicked"), "{err}");

    assert_eq!(drops.load(Ordering::SeqCst), 0);
    no_panic(|| drop(err));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// The next poll drops the result of an op nobody waits for. It should not
/// affect the others.
#[test]
fn panic_after_cancel() {
    let mut driver = Proactor::new().unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let (release, blocked) = mpsc::channel::<()>();

    let panics = bomb(&drops);
    let key = take_key(driver.push(Asyncify::new(move || {
        _ = blocked.recv();
        panics()
    })));
    assert!(driver.cancel(key).is_none());
    release.send(()).unwrap();
    poll_until(&mut driver, || drops.load(Ordering::SeqCst) == 1);

    let key = take_key(driver.push(Asyncify::new(|| BufResult(Ok(1), ()))));
    assert_eq!(wait_for(&mut driver, key).0.unwrap(), 1);
}

/// The same, but the driver is dropped before it gets the result.
#[test]
fn panic_when_driver_drops() {
    let mut driver = Proactor::new().unwrap();
    let drops = Arc::new(AtomicUsize::new(0));

    let key = take_key(driver.push(Asyncify::new(bomb(&drops))));
    assert!(driver.cancel(key).is_none());
    no_panic(|| drop(driver));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
