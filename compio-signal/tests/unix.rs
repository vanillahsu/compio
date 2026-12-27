#![cfg(unix)]

//! The signals are shared by the process, so each test uses its own one.

use std::{
    future::Future,
    mem::MaybeUninit,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, ThreadId},
    time::Duration,
};

use compio_runtime::Runtime;
use nix::{
    libc,
    sys::signal::{SaFlags, SigAction, SigHandler, SigSet, Signal, raise, sigaction},
};

fn set_action(sig: Signal, handler: SigHandler) {
    let action = SigAction::new(handler, SaFlags::empty(), SigSet::empty());
    unsafe { sigaction(sig, &action) }.unwrap();
}

fn current_action(sig: Signal) -> usize {
    let mut action = MaybeUninit::<libc::sigaction>::uninit();
    let res = unsafe { libc::sigaction(sig as _, std::ptr::null(), action.as_mut_ptr()) };
    assert_eq!(res, 0);
    unsafe { action.assume_init() }.sa_sigaction
}

fn poll_once(fut: &mut (impl Future + Unpin)) -> bool {
    std::pin::Pin::new(fut)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
}

#[test]
fn wake_outside_of_the_handler() {
    struct RecordThread(Mutex<mpsc::Sender<ThreadId>>);

    impl Wake for RecordThread {
        fn wake(self: Arc<Self>) {
            self.0.lock().unwrap().send(thread::current().id()).unwrap();
        }
    }

    let sig = Signal::SIGWINCH;
    let (tx, rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(RecordThread(Mutex::new(tx))));
    let mut cx = Context::from_waker(&waker);
    let mut first = pin!(compio_signal::unix::signal(sig as _));
    let mut second = pin!(compio_signal::unix::signal(sig as _));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());

    raise(sig).unwrap();
    for _ in 0..2 {
        let id = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_ne!(id, thread::current().id());
    }
    assert!(matches!(first.poll(&mut cx), Poll::Ready(Ok(()))));
    assert!(matches!(second.poll(&mut cx), Poll::Ready(Ok(()))));
}

/// The signals interrupt the executor at any point.
#[test]
fn busy_runtime() {
    const COUNT: usize = 2000;

    let sig = Signal::SIGUSR1;
    // Also ignore it between two listeners.
    set_action(sig, SigHandler::SigIgn);

    let (tx, rx) = mpsc::channel();
    let received = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    thread::spawn({
        let received = received.clone();
        move || {
            let target = unsafe { libc::pthread_self() } as usize;
            tx.send(Some(target)).unwrap();
            Runtime::new().unwrap().block_on(async {
                let done = std::rc::Rc::new(std::cell::Cell::new(false));
                for _ in 0..4 {
                    let done = done.clone();
                    compio_runtime::spawn(async move {
                        while !done.get() {
                            compio_runtime::spawn(async {}).await.unwrap();
                        }
                    })
                    .detach();
                }
                for _ in 0..COUNT {
                    compio_signal::unix::signal(sig as _).await.unwrap();
                    received.fetch_add(1, Ordering::Relaxed);
                }
                done.set(true);
            });
            tx.send(None).unwrap();
            // Keep the thread alive for the sender.
            thread::park();
        }
    });
    let target = rx.recv().unwrap().unwrap();
    let sender = thread::spawn({
        let stop = stop.clone();
        move || {
            while !stop.load(Ordering::Relaxed) {
                unsafe { libc::pthread_kill(target as libc::pthread_t, sig as _) };
                thread::sleep(Duration::from_micros(20));
            }
        }
    });
    let res = rx.recv_timeout(Duration::from_secs(60));
    stop.store(true, Ordering::Relaxed);
    sender.join().unwrap();
    let received = received.load(Ordering::Relaxed);
    assert!(res.is_ok(), "stopped after {received} signals");
}

#[test]
fn restore_action() {
    let sig = Signal::SIGUSR2;
    set_action(sig, SigHandler::SigIgn);

    let mut first = Box::pin(compio_signal::unix::signal(sig as _));
    let mut second = Box::pin(compio_signal::unix::signal(sig as _));
    assert!(!poll_once(&mut first));
    assert!(!poll_once(&mut second));
    assert_ne!(current_action(sig), libc::SIG_IGN);

    let installed = current_action(sig);
    drop(first);
    assert_eq!(current_action(sig), installed);
    drop(second);
    assert_eq!(current_action(sig), libc::SIG_IGN);
    // It is ignored instead of killing the process.
    raise(sig).unwrap();
}

#[test]
fn keep_action_of_others() {
    extern "C" fn handler(_: i32) {}

    let sig = Signal::SIGALRM;
    let mut listener = Box::pin(compio_signal::unix::signal(sig as _));
    assert!(!poll_once(&mut listener));
    set_action(sig, SigHandler::Handler(handler));
    drop(listener);
    assert_eq!(current_action(sig), handler as *const () as usize);
}

#[test]
fn register_after_replaced() {
    let sig = Signal::SIGURG;
    let mut first = Box::pin(compio_signal::unix::signal(sig as _));
    assert!(!poll_once(&mut first));
    set_action(sig, SigHandler::SigIgn);

    let mut second = Box::pin(compio_signal::unix::signal(sig as _));
    assert!(!poll_once(&mut second));
    raise(sig).unwrap();
    futures_executor::block_on(second).unwrap();
    drop(first);
    assert_eq!(current_action(sig), libc::SIG_IGN);
}

/// The waker of a listener may own another listener.
#[test]
fn drop_nested_listener() {
    struct Nested(#[allow(dead_code)] Mutex<Option<Box<dyn Send>>>);

    // It has to own the listener.
    #[allow(clippy::manual_noop_waker)]
    impl Wake for Nested {
        fn wake(self: Arc<Self>) {}
    }

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut inner = Box::pin(compio_signal::unix::signal(Signal::SIGCHLD as _));
        assert!(!poll_once(&mut inner));
        let waker = Waker::from(Arc::new(Nested(Mutex::new(Some(Box::new(inner))))));
        let mut outer = Box::pin(compio_signal::unix::signal(Signal::SIGCONT as _));
        assert!(
            outer
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        drop(outer);
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
}
