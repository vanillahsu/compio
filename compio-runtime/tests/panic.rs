use std::{
    cell::Cell,
    panic::{AssertUnwindSafe, catch_unwind, panic_any},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Wake, Waker},
    time::{Duration, Instant},
};

use compio_buf::BufResult;
use compio_driver::op::Asyncify;
use compio_runtime::time::sleep;

#[test]
#[should_panic]
fn panic_spawn() {
    compio_runtime::Runtime::new().unwrap().block_on(async {
        let _handle = compio_runtime::spawn(async {
            sleep(Duration::from_millis(100)).await;
            panic!("test panic in spawn");
        });
        sleep(Duration::from_millis(100)).await;
        panic!("another panic");
    })
}

struct DropGuard(Rc<Cell<bool>>);

impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

#[test]
fn panic_clears_spawned_tasks() {
    let dropped = Rc::new(Cell::new(false));
    let observed = dropped.clone();
    let runtime = compio_runtime::Runtime::new().unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async move {
            compio_runtime::spawn(async move {
                let _guard = DropGuard(dropped);
                sleep(Duration::from_secs(1)).await;
            })
            .detach();

            sleep(Duration::from_millis(10)).await;
            panic!("panic while a spawned task is pending");
        });
    }));

    let dropped_before_runtime_drop = observed.get();
    drop(runtime);

    assert!(result.is_err());
    assert!(
        dropped_before_runtime_drop,
        "pending task was not dropped before the panic resumed"
    );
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

struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn wait_until(cond: impl Fn() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < Duration::from_secs(10));
        sleep(Duration::from_millis(1)).await;
    }
}

/// Submit a blocking op which panics, and wait until it completes. The result
/// is still in the returned future.
async fn submit_panicking(drops: &Arc<AtomicUsize>) -> impl Future + use<> {
    let payload = Bomb(drops.clone());
    let mut op = Box::pin(compio_runtime::submit(Asyncify::new(
        move || -> BufResult<usize, ()> { panic_any(payload) },
    )));
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(flag.clone());
    assert!(
        op.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    wait_until(|| flag.0.load(Ordering::SeqCst)).await;
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    op
}

/// Nobody waits for the op, so the panic is dropped with it.
#[test]
fn drop_task_with_panicked_op() {
    let drops = Arc::new(AtomicUsize::new(0));
    compio_runtime::Runtime::new().unwrap().block_on(async {
        let completed = Rc::new(Cell::new(false));
        let task = compio_runtime::spawn({
            let (drops, completed) = (drops.clone(), completed.clone());
            async move {
                let _op = submit_panicking(&drops).await;
                completed.set(true);
                std::future::pending::<()>().await;
            }
        });
        wait_until(|| completed.get()).await;
        drop(task);
        wait_until(|| drops.load(Ordering::SeqCst) == 1).await;
    });
}

/// The op is dropped by another panic, which should not be replaced and should
/// not abort the process.
#[test]
fn unwind_with_panicked_op() {
    let drops = Arc::new(AtomicUsize::new(0));
    let runtime = compio_runtime::Runtime::new().unwrap();
    let panic = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async {
            let _op = submit_panicking(&drops).await;
            panic_any("another panic");
        })
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref(), Some(&"another panic"));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// The one who waits for the op gets the original panic.
#[test]
fn await_panicked_op() {
    let panic = catch_unwind(|| {
        compio_runtime::Runtime::new().unwrap().block_on(async {
            _ = compio_runtime::submit(Asyncify::new(|| -> BufResult<usize, ()> {
                panic_any("original panic")
            }))
            .await;
        })
    })
    .unwrap_err();
    assert_eq!(panic.downcast_ref(), Some(&"original panic"));
}
