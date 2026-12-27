//! Unix-specific types for signal handling.

use std::{
    io::{self, Read},
    os::{fd::IntoRawFd, unix::net::UnixStream},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicI32, AtomicU64, Ordering},
    },
    thread,
};

use nix::{
    errno::Errno,
    libc,
    sys::signal::{SaFlags, SigAction, SigHandler, SigSet, SigmaskHow, Signal, sigaction},
};
use slab::Slab;
use synchrony::sync::async_flag::{AsyncFlag as Event, AsyncFlagHandle as EventHandle};

/// The signals which are received but not handled by the notifier thread.
static PENDING: AtomicU64 = AtomicU64::new(0);
/// The socket to wake up the notifier thread. It is never closed.
static WRITER: AtomicI32 = AtomicI32::new(-1);
static REGISTRY: Mutex<Registry> = Mutex::new(Registry {
    listeners: Slab::new(),
    old_actions: Vec::new(),
    notifier: None,
});

struct Registry {
    listeners: Slab<(Signal, EventHandle)>,
    /// The actions to restore when there are no more listeners of the signals.
    old_actions: Vec<(Signal, SigAction)>,
    /// The process which has the notifier thread. A forked child doesn't have
    /// it.
    notifier: Option<u32>,
}

fn registry() -> MutexGuard<'static, Registry> {
    REGISTRY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The bit of a signal in [`PENDING`]. Only the signals of [`Signal`] can be
/// registered, and they are less than 64. Real-time signals are rejected.
fn mask(sig: i32) -> u64 {
    1 << sig
}

/// It may interrupt any code, including the executor. Wakers are not
/// async-signal-safe, so leave them to the notifier thread.
extern "C" fn signal_handler(sig: i32) {
    let errno = Errno::last_raw();
    // The thread is waked up already if there's another pending signal.
    if PENDING.fetch_or(mask(sig), Ordering::SeqCst) == 0 {
        // SAFETY: the buffer is valid. The socket is non-blocking, and if it is
        // full, the thread will wake up anyway.
        unsafe { libc::write(WRITER.load(Ordering::SeqCst), [0u8].as_ptr().cast(), 1) };
    }
    Errno::set_raw(errno);
}

fn is_signal_handler(action: &SigAction) -> bool {
    matches!(action.handler(), SigHandler::Handler(f) if f as usize == signal_handler as *const () as usize)
}

fn run_notifier(mut reader: UnixStream) {
    let mut buf = [0u8; 64];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
        // Wakers may run any code, so don't call them with the lock.
        let handles = {
            let registry = registry();
            // With the lock, the signals are only handled by the listeners
            // which are registered before them.
            let pending = PENDING.swap(0, Ordering::SeqCst);
            registry
                .listeners
                .iter()
                .filter(|(_, (sig, _))| pending & mask(*sig as i32) != 0)
                .map(|(_, (_, handle))| handle.clone())
                .collect::<Vec<_>>()
        };
        for handle in handles {
            _ = catch_unwind(AssertUnwindSafe(|| handle.notify()));
        }
    }
}

impl Registry {
    fn start_notifier(&mut self) -> io::Result<()> {
        let pid = std::process::id();
        if self.notifier == Some(pid) {
            return Ok(());
        }
        let (reader, writer) = UnixStream::pair()?;
        writer.set_nonblocking(true)?;
        // The thread inherits the mask. It should not take the signals which
        // are blocked by the other threads.
        let old_mask = SigSet::all().thread_swap_mask(SigmaskHow::SIG_SETMASK)?;
        let res = thread::Builder::new()
            .name("compio-signal".into())
            .spawn(move || run_notifier(reader));
        old_mask.thread_set_mask()?;
        res?;
        WRITER.store(writer.into_raw_fd(), Ordering::SeqCst);
        // It may be inherited from the parent process.
        PENDING.store(0, Ordering::SeqCst);
        self.notifier = Some(pid);
        Ok(())
    }

    fn has_listener(&self, sig: Signal) -> bool {
        self.listeners.iter().any(|(_, (s, _))| *s == sig)
    }

    fn register(&mut self, sig: Signal, handle: EventHandle) -> io::Result<usize> {
        self.start_notifier()?;
        if !self.has_listener(sig) {
            // Ignore the signal received for the previous listeners.
            PENDING.fetch_and(!mask(sig as i32), Ordering::SeqCst);
        }
        let action = SigAction::new(
            SigHandler::Handler(signal_handler),
            SaFlags::SA_RESTART,
            SigSet::empty(),
        );
        // The action may be replaced by others after the last registration.
        // SAFETY: the handler is async-signal-safe.
        let old = unsafe { sigaction(sig, &action) }?;
        if !is_signal_handler(&old) {
            self.old_actions.retain(|(s, _)| *s != sig);
            self.old_actions.push((sig, old));
        }
        Ok(self.listeners.insert((sig, handle)))
    }

    /// The handle is returned to be dropped without the lock.
    fn unregister(&mut self, sig: Signal, key: usize) -> EventHandle {
        let (_, handle) = self.listeners.remove(key);
        if !self.has_listener(sig)
            && let Some(index) = self.old_actions.iter().position(|(s, _)| *s == sig)
        {
            let (_, old) = self.old_actions.swap_remove(index);
            // SAFETY: the action was installed before.
            if let Ok(current) = unsafe { sigaction(sig, &old) }
                && !is_signal_handler(&current)
            {
                // It is replaced by others.
                // SAFETY: the action was installed just now.
                _ = unsafe { sigaction(sig, &current) };
            }
        }
        handle
    }
}

/// A listener to unix signal event.
#[derive(Debug)]
struct SignalListener {
    sig: Signal,
    key: usize,
    event: Option<Event>,
}

impl SignalListener {
    fn new(sig: i32) -> io::Result<Self> {
        let sig = Signal::try_from(sig)?;
        let event = Event::new();
        let key = registry().register(sig, event.handle())?;
        Ok(Self {
            sig,
            key,
            event: Some(event),
        })
    }

    async fn wait(mut self) {
        self.event
            .take()
            .expect("event could not be None")
            .wait()
            .await
    }
}

impl Drop for SignalListener {
    fn drop(&mut self) {
        // The handle may drop the waker, and then other listeners, so don't
        // drop it with the lock.
        let handle = registry().unregister(self.sig, self.key);
        drop(handle);
    }
}

/// Creates a new listener which will receive notifications when the current
/// process receives the specified signal.
///
/// The previous action of the signal is restored after the last listener of it
/// is dropped.
///
/// The listeners don't work in a forked child process, unless another one is
/// created there.
pub async fn signal(sig: i32) -> io::Result<()> {
    let fd = SignalListener::new(sig)?;
    fd.wait().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_uncatchable_signal_does_not_leak_handler() {
        let err = SignalListener::new(Signal::SIGKILL as i32).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!registry().has_listener(Signal::SIGKILL));
        assert!(registry().old_actions.is_empty());
    }

    #[test]
    fn signals_fit_in_mask() {
        assert!(Signal::iterator().all(|sig| (1..64).contains(&(sig as i32))));
        for sig in [-1, 0, 64, 65, 126] {
            let err = SignalListener::new(sig).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
    }
}
