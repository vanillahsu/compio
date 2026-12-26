use std::{
    collections::HashMap,
    io,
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
        static REAPER: OnceLock<Option<Arc<Reaper>>> = OnceLock::new();

        REAPER.get_or_init(|| Self::start().ok()).as_ref()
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

/// Reaps the child in background if it is dropped before the child exits.
struct ReapOnDrop(Option<process::Child>);

impl ReapOnDrop {
    fn get_mut(&mut self) -> &mut process::Child {
        self.0.as_mut().expect("the child is only taken in drop")
    }
}

impl Drop for ReapOnDrop {
    fn drop(&mut self) {
        // The status is cached, so it is cheap if the child has been waited
        // for.
        let Some(mut child) = self.0.take() else {
            return;
        };
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        let res = match Reaper::get() {
            Some(reaper) => reaper.reap(child),
            None => Err(child),
        };
        if let Err(mut child) = res {
            // It is exiting, or the resources are exhausted.
            thread::Builder::new().spawn(move || child.wait()).ok();
        }
    }
}

pub async fn child_wait(child: process::Child) -> io::Result<process::ExitStatus> {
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
            let child = child.0.take().expect("the child is only taken in drop");
            unix::child_wait(child).await
        }
    }
}

// For trait impls and fallback.
#[path = "unix.rs"]
mod unix;
