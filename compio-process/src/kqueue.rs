use std::{
    collections::HashMap,
    io, mem,
    os::fd::OwnedFd,
    process,
    sync::{Arc, Mutex, OnceLock, PoisonError},
    thread,
};

use compio_driver::{
    SharedFd,
    op::{Interest, PollOnce},
};
use rustix::{
    event::kqueue::{Event, EventFilter, EventFlags, ProcessEvents, kevent, kqueue},
    process::Pid,
};

/// Watch the exit of the child. It fails if the child has already exited on
/// some platforms.
fn watch_exit(kq: &OwnedFd, child: &process::Child) -> io::Result<()> {
    let filter = EventFilter::Proc {
        pid: Pid::from_child(child),
        flags: ProcessEvents::EXIT,
    };
    let event = Event::new(
        filter,
        EventFlags::ADD | EventFlags::ONESHOT,
        std::ptr::null_mut(),
    );
    // SAFETY: The event doesn't refer to any fd.
    unsafe { kevent(kq, &[event], &mut [] as &mut [Event], None) }?;
    Ok(())
}

/// Create a kqueue which becomes readable when the child exits.
fn exit_queue(child: &process::Child) -> io::Result<OwnedFd> {
    let kq = kqueue()?;
    watch_exit(&kq, child)?;
    Ok(kq)
}

/// Reaps the children which nobody waits for, all in one thread.
struct Reaper {
    kq: OwnedFd,
    children: Mutex<HashMap<Pid, process::Child>>,
}

impl Reaper {
    fn get() -> Option<&'static Arc<Self>> {
        static REAPER: OnceLock<Arc<Reaper>> = OnceLock::new();
        static STARTING: Mutex<()> = Mutex::new(());

        if REAPER.get().is_none() {
            let _guard = STARTING.lock().unwrap_or_else(PoisonError::into_inner);
            if REAPER.get().is_none() {
                // If it fails, try again for the next child.
                REAPER.set(Self::start().ok()?).ok();
            }
        }
        REAPER.get()
    }

    fn start() -> io::Result<Arc<Self>> {
        let this = Arc::new(Self {
            kq: kqueue()?,
            children: Mutex::default(),
        });
        let reaper = this.clone();
        thread::Builder::new()
            .name("compio-process-reaper".into())
            .spawn(move || reaper.run())?;
        Ok(this)
    }

    fn take(&self, pid: Pid) -> Option<process::Child> {
        self.children
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&pid)
    }

    fn run(&self) {
        let mut events = Vec::with_capacity(16);
        loop {
            events.clear();
            // SAFETY: The events don't refer to any fd.
            let res = unsafe {
                kevent(
                    &self.kq,
                    &[],
                    rustix::buffer::spare_capacity(&mut events),
                    None,
                )
            };
            match res {
                Ok(_) | Err(rustix::io::Errno::INTR) => {}
                Err(e) => unreachable!("cannot wait for the children: {e}"),
            }
            for event in &events {
                if let EventFilter::Proc { pid, .. } = event.filter()
                    && let Some(mut child) = self.take(pid)
                {
                    child.wait().ok();
                }
            }
        }
    }

    /// Returns the child if it cannot be watched.
    fn reap(&self, child: process::Child) -> Result<(), process::Child> {
        let pid = Pid::from_child(&child);
        // The thread may receive the event before `watch_exit` returns, so it
        // should be able to find the child. The pid is not reused until the
        // child is reaped.
        let mut children = self.children.lock().unwrap_or_else(PoisonError::into_inner);
        match watch_exit(&self.kq, &child) {
            Ok(()) => {
                children.insert(pid, child);
                Ok(())
            }
            Err(_) => Err(child),
        }
    }
}

/// The children which could not be reaped because the resources were exhausted.
/// They are tried again when another child is waited for or dropped.
static ORPHANS: Mutex<Vec<process::Child>> = Mutex::new(Vec::new());

/// Try again to reap the children in [`ORPHANS`].
fn reap_orphans() {
    let orphans = mem::take(&mut *ORPHANS.lock().unwrap_or_else(PoisonError::into_inner));
    orphans.into_iter().for_each(reap);
}

/// Reap the child in background.
fn reap(mut child: process::Child) {
    // The status is cached, so it is cheap if the child has been waited for.
    if let Ok(Some(_)) = child.try_wait() {
        return;
    }
    let res = match Reaper::get() {
        Some(reaper) => reaper.reap(child),
        None => Err(child),
    };
    let Err(child) = res else {
        return;
    };
    // It is exiting, or the resources are exhausted.
    let child = Arc::new(Mutex::new(Some(child)));
    let take = |child: &Mutex<Option<process::Child>>| {
        child.lock().unwrap_or_else(PoisonError::into_inner).take()
    };
    let shared = child.clone();
    let res = thread::Builder::new().spawn(move || take(&shared).map(|mut child| child.wait()));
    if res.is_err()
        && let Some(child) = take(&child)
    {
        ORPHANS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(child);
    }
}

/// Reaps the child in background if it is dropped before the child exits.
struct ReapOnDrop(Option<process::Child>);

impl ReapOnDrop {
    fn get_mut(&mut self) -> &mut process::Child {
        self.0.as_mut().expect("the child is only taken in drop")
    }
}

impl Drop for ReapOnDrop {
    fn drop(&mut self) {
        if let Some(child) = self.0.take() {
            reap_orphans();
            reap(child);
        }
    }
}

pub async fn child_wait(child: process::Child) -> io::Result<process::ExitStatus> {
    reap_orphans();
    let mut child = ReapOnDrop(Some(child));
    match exit_queue(child.get_mut()) {
        Ok(kq) => {
            let op = PollOnce::new(SharedFd::new(kq), Interest::Readable);
            compio_runtime::submit(op).await.0?;
            // The event may come slightly earlier than the status, so don't use
            // `try_wait`.
            child.get_mut().wait()
        }
        Err(_) => {
            if let Some(status) = child.get_mut().try_wait()? {
                return Ok(status);
            }
            // It is still reaped if the closure is dropped without running.
            unix::blocking_wait(move || child.get_mut().wait()).await
        }
    }
}

// For trait impls and fallback.
#[path = "unix.rs"]
mod unix;

#[cfg(test)]
mod tests {
    use std::{fs::File, process::Command};

    use super::*;

    /// Run the test in a new process, because the reaper is global.
    fn in_child(name: &str, script: &str) -> bool {
        const VAR: &str = "COMPIO_TEST_REAPER";
        if std::env::var_os(VAR).is_some() {
            return true;
        }
        let output = Command::new("sh")
            .args(["-c", &format!("{script} exec \"$0\" \"$@\"")])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture", "--test-threads=1"])
            .env(VAR, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        false
    }

    /// The reaper is started later if there is no fd for it.
    #[test]
    fn restart() {
        if !in_child("sys::tests::restart", "ulimit -n 64;") {
            return;
        }
        let mut files = Vec::new();
        while let Ok(file) = File::open("/dev/null") {
            files.push(file);
        }
        assert!(Reaper::get().is_none());
        drop(files);
        assert!(Reaper::get().is_some());
    }

    /// A child which runs until its stdin is dropped.
    fn spawn() -> (process::ChildStdin, process::Child) {
        let mut child = Command::new("cat")
            .stdin(process::Stdio::piped())
            .spawn()
            .unwrap();
        (child.stdin.take().unwrap(), child)
    }

    fn orphans() -> usize {
        ORPHANS.lock().unwrap().len()
    }

    fn wait_for_orphans() {
        let start = std::time::Instant::now();
        while orphans() > 0 {
            assert!(start.elapsed() < std::time::Duration::from_secs(10));
            thread::sleep(std::time::Duration::from_millis(10));
            reap_orphans();
        }
    }

    /// The child is not lost if neither fd nor thread is available, or if the
    /// wait is cancelled in this case.
    #[test]
    fn exhausted() {
        let script = "ulimit -n 64; export RUST_MIN_STACK=1125899906842624;";
        if !in_child("sys::tests::exhausted", script) {
            return;
        }
        let runtime = compio_runtime::Runtime::new().unwrap();
        let (a_stdin, a) = spawn();
        let (b_stdin, b) = spawn();
        let mut files = Vec::new();
        while let Ok(file) = File::open("/dev/null") {
            files.push(file);
        }
        runtime.block_on(async {
            child_wait(a).await.unwrap_err();
            assert_eq!(orphans(), 1);
            let mut wait = std::pin::pin!(child_wait(b));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
        });
        drop(runtime);
        assert_eq!(orphans(), 2);
        drop((files, a_stdin, b_stdin));
        wait_for_orphans();
    }

    /// The child is not lost if no thread can be created.
    #[test]
    fn no_thread() {
        // The default stack is larger than the address space.
        let script = "export RUST_MIN_STACK=1125899906842624;";
        if !in_child("sys::tests::no_thread", script) {
            return;
        }
        let (stdin, child) = spawn();
        drop(ReapOnDrop(Some(child)));
        assert_eq!(orphans(), 1);
        // It is still running.
        reap_orphans();
        assert_eq!(orphans(), 1);
        drop(stdin);
        wait_for_orphans();
    }
}
