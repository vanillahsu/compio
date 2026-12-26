use std::{
    collections::VecDeque,
    io,
    os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    sync::Arc,
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use super::op::*;
use crate::{
    AsyncifyPool, CompletionQueue, Entry,
    sys::{driver::AwakeFlag, extra::PollExtra, prelude::*},
};

const NOTIFY_IDENT: libc::uintptr_t = 0;

#[inline]
fn make_kevent(
    ident: libc::uintptr_t,
    filter: i16,
    flags: u16,
    fflags: u32,
    udata: *mut libc::c_void,
) -> libc::kevent {
    let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
    ev.ident = ident;
    ev.filter = filter;
    ev.flags = flags;
    ev.fflags = fflags;
    ev.data = 0;
    ev.udata = udata;
    ev
}

#[derive(Debug, Default)]
struct FdSlot {
    read_head: Option<ErasedKey>,
    read_tail: Option<Box<VecDeque<ErasedKey>>>,
    write_head: Option<ErasedKey>,
    write_tail: Option<Box<VecDeque<ErasedKey>>>,
    read_armed: bool,
    write_armed: bool,
}

impl FdSlot {
    #[inline]
    fn has_read(&self) -> bool {
        self.read_head.is_some()
    }

    #[inline]
    fn has_write(&self) -> bool {
        self.write_head.is_some()
    }

    #[inline]
    fn push_read(&mut self, key: ErasedKey, front: bool) {
        match (&mut self.read_head, front) {
            (slot @ None, _) => *slot = Some(key),
            (Some(h), true) => {
                let prev = std::mem::replace(h, key);
                self.read_tail
                    .get_or_insert_with(Default::default)
                    .push_front(prev);
            }
            (Some(_), false) => self
                .read_tail
                .get_or_insert_with(Default::default)
                .push_back(key),
        }
    }

    #[inline]
    fn push_write(&mut self, key: ErasedKey, front: bool) {
        match (&mut self.write_head, front) {
            (slot @ None, _) => *slot = Some(key),
            (Some(h), true) => {
                let prev = std::mem::replace(h, key);
                self.write_tail
                    .get_or_insert_with(Default::default)
                    .push_front(prev);
            }
            (Some(_), false) => self
                .write_tail
                .get_or_insert_with(Default::default)
                .push_back(key),
        }
    }

    #[inline]
    fn pop_read(&mut self) -> Option<ErasedKey> {
        let out = self.read_head.take();
        if self.read_head.is_none()
            && let Some(tail) = self.read_tail.as_mut()
        {
            self.read_head = tail.pop_front();
        }
        out
    }

    #[inline]
    fn pop_write(&mut self) -> Option<ErasedKey> {
        let out = self.write_head.take();
        if self.write_head.is_none()
            && let Some(tail) = self.write_tail.as_mut()
        {
            self.write_head = tail.pop_front();
        }
        out
    }

    fn remove_key(&mut self, key: &ErasedKey) -> bool {
        let mut removed = false;
        if self.read_head.as_ref() == Some(key) {
            self.read_head = self.read_tail.as_mut().and_then(|t| t.pop_front());
            removed = true;
        } else if let Some(tail) = self.read_tail.as_mut() {
            let n = tail.len();
            tail.retain(|k| k != key);
            removed |= tail.len() != n;
        }
        if self.write_head.as_ref() == Some(key) {
            self.write_head = self.write_tail.as_mut().and_then(|t| t.pop_front());
            removed = true;
        } else if let Some(tail) = self.write_tail.as_mut() {
            let n = tail.len();
            tail.retain(|k| k != key);
            removed |= tail.len() != n;
        }
        removed
    }
}

/// Lock-free, changelist-batched direct `kqueue` driver for macOS and BSD.
///
/// Compared to the generic `polling` backend:
/// - Eliminates `RwLock<HashSet<SourceId>>` on every add/modify/delete.
/// - Eliminates per-call heap allocation in `submit_changes()`.
/// - Uses persistent edge-triggered `EV_ADD | EV_CLEAR` to avoid re-arming
///   and redundant `EV_DELETE` syscalls on every I/O operation.
/// - Updates read and write filters independently.
/// - Batches pending `kevent` registrations into the `wait` syscall so a
///   single `kevent()` handles both submission and completion harvesting.
/// - Uses an O(1) fd-indexed `Vec<FdSlot>` with an inline single-waiter fast
///   path instead of SipHash `HashMap<RawFd, VecDeque>`.
pub(crate) struct Driver {
    notify: Arc<Notify>,
    changes: Vec<libc::kevent>,
    events: Vec<libc::kevent>,
    slots: Vec<FdSlot>,
    pool: AsyncifyPool<CompletionQueue>,
    cancelled: Vec<Entry>,
    drop_timeout: Duration,
}

impl Driver {
    pub fn new(builder: &ProactorBuilder) -> io::Result<Self> {
        let cap = (builder.capacity as usize).max(64);
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw == -1 {
            return Err(io::Error::last_os_error());
        }
        let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
        unsafe {
            let flags = libc::fcntl(kq.as_raw_fd(), libc::F_GETFD);
            if flags != -1 {
                libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }

        // Register EVFILT_USER for lock-free cross-thread wakeups.
        let ev = make_kevent(
            NOTIFY_IDENT,
            libc::EVFILT_USER,
            libc::EV_ADD | libc::EV_CLEAR,
            0,
            std::ptr::null_mut(),
        );
        let r = unsafe {
            libc::kevent(
                kq.as_raw_fd(),
                &ev,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if r == -1 {
            return Err(io::Error::last_os_error());
        }

        let notify = Arc::new(Notify::new(kq));
        let pool = AsyncifyPool::for_driver(builder, Waker::from(notify.clone()));

        Ok(Self {
            notify,
            changes: Vec::with_capacity(cap),
            events: Vec::with_capacity(cap),
            slots: Vec::new(),
            pool,
            cancelled: Vec::new(),
            drop_timeout: builder.drop_timeout,
        })
    }

    pub fn driver_type(&self) -> DriverType {
        DriverType::Poll
    }

    pub fn blocking_pool(&self) -> &AsyncifyPool<CompletionQueue> {
        &self.pool
    }

    pub(in crate::sys) fn default_extra(&self) -> PollExtra {
        PollExtra::new()
    }

    #[inline]
    fn arm_read(changes: &mut Vec<libc::kevent>, fd: RawFd, slot: &mut FdSlot) {
        if !slot.read_armed && slot.has_read() {
            changes.push(make_kevent(
                fd as libc::uintptr_t,
                libc::EVFILT_READ,
                libc::EV_ADD | libc::EV_CLEAR,
                0,
                std::ptr::null_mut(),
            ));
            slot.read_armed = true;
        }
    }

    #[inline]
    fn arm_write(changes: &mut Vec<libc::kevent>, fd: RawFd, slot: &mut FdSlot) {
        if !slot.write_armed && slot.has_write() {
            changes.push(make_kevent(
                fd as libc::uintptr_t,
                libc::EVFILT_WRITE,
                libc::EV_ADD | libc::EV_CLEAR,
                0,
                std::ptr::null_mut(),
            ));
            slot.write_armed = true;
        }
    }

    #[inline]
    fn queue_submit(&mut self, key: ErasedKey, arg: WaitArg, front: bool) {
        let fd = arg.fd;
        let idx = fd as usize;
        if idx >= self.slots.len() {
            self.slots.resize_with(idx + 1, FdSlot::default);
        }
        let slot = &mut self.slots[idx];
        match arg.interest {
            Interest::Readable => {
                slot.push_read(key, front);
                Self::arm_read(&mut self.changes, fd, slot);
            }
            Interest::Writable => {
                slot.push_write(key, front);
                Self::arm_write(&mut self.changes, fd, slot);
            }
        }
    }

    fn remove_one(&mut self, key: &ErasedKey, fd: RawFd) -> bool {
        let Some(slot) = self.slots.get_mut(fd as usize) else {
            return false;
        };
        let removed = slot.remove_key(key);

        if !slot.has_read() && slot.read_armed {
            self.changes.push(make_kevent(
                fd as libc::uintptr_t,
                libc::EVFILT_READ,
                libc::EV_DELETE,
                0,
                std::ptr::null_mut(),
            ));
            slot.read_armed = false;
        }
        if !slot.has_write() && slot.write_armed {
            self.changes.push(make_kevent(
                fd as libc::uintptr_t,
                libc::EVFILT_WRITE,
                libc::EV_DELETE,
                0,
                std::ptr::null_mut(),
            ));
            slot.write_armed = false;
        }
        removed
    }

    pub fn attach(&mut self, fd: RawFd) -> io::Result<()> {
        // Reset armed flags in case the OS reused this fd number after close().
        if let Some(slot) = self.slots.get_mut(fd as usize) {
            slot.read_armed = false;
            slot.write_armed = false;
        }
        Ok(())
    }

    pub fn cancel(&mut self, key: ErasedKey) {
        let op_type = key.borrow().carrier.op_type();
        match op_type {
            None => {}
            Some(OpType::Fd(fds)) => {
                let mut pushed = false;
                for fd in fds {
                    if self.remove_one(&key, fd) && !pushed {
                        self.cancelled.push(Entry::new_cancelled(key.clone()));
                        pushed = true;
                    }
                }
            }
            #[cfg(aio)]
            Some(OpType::Aio(aiocbp)) => {
                let aiocb = unsafe { aiocbp.as_ref() };
                let fd = aiocb.aio_fildes;
                syscall!(libc::aio_cancel(fd, aiocbp.as_ptr())).ok();
            }
        }
    }

    pub fn push(&mut self, key: ErasedKey) -> Poll<io::Result<usize>> {
        let mut op = key.borrow();
        let decision = match op.carrier.pre_submit() {
            Ok(d) => d,
            Err(e) => return Poll::Ready(Err(e)),
        };
        match decision {
            Decision::Wait(args) => {
                if args.len() == 1 {
                    let arg = args[0];
                    op.extra_mut().as_poll_mut().set_args(args);
                    drop(op);
                    self.queue_submit(key, arg, false);
                } else {
                    let args_len = args.len();
                    op.extra_mut().as_poll_mut().set_args(args.clone());
                    drop(op);
                    for (i, arg) in args.into_iter().enumerate() {
                        if i + 1 == args_len {
                            self.queue_submit(key, arg, false);
                            break;
                        }
                        self.queue_submit(key.clone(), arg, false);
                    }
                }
                Poll::Pending
            }
            Decision::Completed(res) => Poll::Ready(Ok(res)),
            Decision::Blocking => {
                drop(op);
                self.push_blocking(key);
                Poll::Pending
            }
            #[cfg(aio)]
            Decision::Aio(AioArg { mut aiocbp, submit }) => {
                drop(op);
                let aiocb = unsafe { aiocbp.as_mut() };
                let user_data = key.as_raw();
                #[cfg(freebsd)]
                {
                    aiocb.aio_sigevent.sigev_signo = self.as_raw_fd();
                    aiocb.aio_sigevent.sigev_notify = libc::SIGEV_KEVENT;
                    aiocb.aio_sigevent.sigev_value.sival_ptr = user_data as _;
                }
                match syscall!(submit(aiocbp.as_ptr())) {
                    Ok(_) => {
                        key.into_raw();
                        Poll::Pending
                    }
                    Err(e)
                        if matches!(
                            e.raw_os_error(),
                            Some(libc::EOPNOTSUPP) | Some(libc::EAGAIN)
                        ) =>
                    {
                        self.push_blocking(key);
                        Poll::Pending
                    }
                    Err(e) => Poll::Ready(Err(e)),
                }
            }
        }
    }

    fn push_blocking(&mut self, key: ErasedKey) {
        self.pool.submit(key, |op| match op.carrier.operate() {
            Poll::Pending => unreachable!("this operation is not non-blocking"),
            Poll::Ready(res) => res,
        });
    }

    pub fn flush(&mut self) -> bool {
        self.notify.reset()
    }

    fn poll_completed(&mut self) -> bool {
        let mut ready = self.pool.poll();
        for entry in self.cancelled.drain(..) {
            entry.notify();
            ready = true;
        }
        ready
    }

    fn dispatch_fd_event(&mut self, fd: RawFd, filter: i16) -> io::Result<()> {
        let popped = {
            let Some(slot) = self.slots.get_mut(fd as usize) else {
                return Ok(());
            };
            match filter {
                libc::EVFILT_READ => slot.pop_read(),
                libc::EVFILT_WRITE => slot.pop_write(),
                _ => None,
            }
        };

        if let Some(key) = popped {
            let mut op = key.borrow();
            if op.extra_mut().as_poll_mut().handle_event(fd) {
                match { op.carrier.operate() } {
                    Poll::Pending => {
                        let extra = op.extra_mut().as_poll_mut();
                        extra.reset();
                        if extra.track.len() == 1 {
                            let arg = extra.track[0].arg;
                            drop(op);
                            self.queue_submit(key, arg, true);
                        } else {
                            let track_args: Multi<WaitArg> =
                                extra.track.iter().map(|t| t.arg).collect();
                            let len = track_args.len();
                            drop(op);
                            for (i, arg) in track_args.into_iter().enumerate() {
                                if i + 1 == len {
                                    self.queue_submit(key, arg, true);
                                    break;
                                }
                                self.queue_submit(key.clone(), arg, true);
                            }
                        }
                    }
                    Poll::Ready(res) => {
                        op.set_result(res);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn poll(&mut self, mut timeout: Option<Duration>) -> io::Result<()> {
        let timeout_is_some = timeout.is_some();
        let has_completed = !self.cancelled.is_empty() || self.pool.has_completed();
        let need_wait = !self.notify.reset();
        if !need_wait || has_completed {
            timeout = Some(Duration::ZERO);
        }

        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let tsp = match timeout {
            Some(dur) => {
                ts.tv_sec = dur.as_secs().min(i64::MAX as u64) as libc::time_t;
                ts.tv_nsec = dur.subsec_nanos() as _;
                &ts as *const libc::timespec
            }
            None => std::ptr::null(),
        };

        let nchanges = self.changes.len();
        let changelist = if nchanges == 0 {
            std::ptr::null()
        } else {
            self.changes.as_ptr()
        };

        self.events.clear();
        let nr = unsafe {
            libc::kevent(
                self.notify.kq.as_raw_fd(),
                changelist,
                nchanges as _,
                self.events.as_mut_ptr(),
                self.events.capacity() as _,
                tsp,
            )
        };
        self.changes.clear();
        self.notify.set_awake();

        if nr == -1 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                return Ok(());
            }
            return Err(err);
        }

        unsafe {
            self.events.set_len(nr as usize);
        }

        if nr == 0 {
            if self.poll_completed() {
                return Ok(());
            }
            if timeout_is_some {
                return Err(io::Error::from_raw_os_error(libc::ETIMEDOUT));
            }
            return Ok(());
        } else if has_completed {
            self.poll_completed();
        }

        let events = std::mem::take(&mut self.events);
        let mut first_err = None;
        for ev in events.iter() {
            // Internal cross-thread wakeup event.
            if ev.filter == libc::EVFILT_USER {
                continue;
            }
            // Error returned for a batched changelist entry (e.g. ENOENT/EPIPE on EV_DELETE).
            if (ev.flags & libc::EV_ERROR) != 0 && ev.data != 0 {
                let code = ev.data as i32;
                if code == libc::ENOENT || code == libc::EPIPE || code == libc::EBADF {
                    continue;
                }
            }
            #[cfg(aio)]
            if ev.filter == libc::EVFILT_AIO {
                let key_raw = ev.udata as usize;
                let key = unsafe { crate::key::BorrowedKey::from_raw(key_raw) };
                let mut op = key.borrow();
                if let Some(OpType::Aio(aiocbp)) = op.carrier.op_type() {
                    drop(op);
                    let err = unsafe { libc::aio_error(aiocbp.as_ptr()) };
                    let res = match err {
                        libc::EINPROGRESS => continue,
                        _ => syscall!(libc::aio_return(aiocbp.as_ptr())),
                    };
                    let key = unsafe { ErasedKey::from_raw(key_raw) };
                    Entry::new(key, res).notify();
                }
                continue;
            }
            let fd = ev.ident as RawFd;
            if let Err(e) = self.dispatch_fd_event(fd, ev.filter)
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        self.events = events;
        if let Some(e) = first_err {
            Err(e)
        } else {
            Ok(())
        }
    }

    pub fn waker(&self) -> Waker {
        Waker::from(self.notify.clone())
    }

    pub fn pop_multishot(&mut self, _: &ErasedKey) -> Option<BufResult<usize, crate::sys::Extra>> {
        None
    }
}

impl AsRawFd for Driver {
    fn as_raw_fd(&self) -> RawFd {
        self.notify.kq.as_raw_fd()
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        let deadline = Instant::now() + self.drop_timeout;
        self.pool.drain_for_drop(deadline);
    }
}

impl Entry {
    pub(crate) fn new_cancelled(key: ErasedKey) -> Self {
        Entry::new(key, Err(io::Error::from_raw_os_error(libc::ECANCELED)))
    }
}

pub(crate) struct Notify {
    kq: OwnedFd,
    awake: AwakeFlag,
}

impl Notify {
    fn new(kq: OwnedFd) -> Self {
        Self {
            kq,
            awake: AwakeFlag::new(),
        }
    }

    fn set_awake(&self) {
        self.awake.set();
    }

    fn reset(&self) -> bool {
        self.awake.reset()
    }

    fn trigger(&self) {
        let ev = make_kevent(
            NOTIFY_IDENT,
            libc::EVFILT_USER,
            0,
            libc::NOTE_TRIGGER,
            std::ptr::null_mut(),
        );
        unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                &ev,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            );
        }
    }
}

impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.awake.wake() {
            self.trigger();
        }
    }
}
