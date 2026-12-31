use std::{
    cell::RefCell,
    collections::VecDeque,
    io,
    os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    sync::Arc,
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use rustix::{
    fs::{FileType, fstat},
    io::{FdFlags, fcntl_setfd},
};

use super::{InlineBudget, catch_submit, op::*};
use crate::{
    AsyncifyPool, CompletionQueue, Entry,
    sys::{
        driver::{AwakeFlag, drop_deadline},
        extra::PollExtra,
        prelude::*,
    },
};

const NOTIFY_IDENT: libc::uintptr_t = 0;

/// The bits of `udata` which tell the kind of the change. The kernel reports
/// `udata` back with the errors, so that a failed registration can be told from
/// a failed deletion.
const TAG_MASK: usize = 0b11;
/// The tag of `EV_ADD` changes. The other bits are the sequence number of the
/// registration, see [`WaitQueue::seq`].
const TAG_ADD: usize = 1;
/// The tag of `EV_DELETE` changes.
const TAG_DELETE: usize = 2;
/// The step of the sequence numbers, which leaves the bits for the tag.
const SEQ_STEP: usize = TAG_MASK + 1;

/// The number of pending changes to look at when a registration is deleted.
const MAX_DISARM_LOOKBACK: usize = 4;

/// The number of events to dispatch in one poll.
///
/// The ops are performed when the events are dispatched. If there are many of
/// them, the data received first is not in the cache any more when the tasks
/// run at last, so leave the others to the next polls.
const MAX_EVENTS_PER_POLL: usize = 16;

/// The number of [`Decision::TryInOrder`] ops completed immediately before the
/// next poll. A task that keeps writing never waits if the reader is fast, and
/// neither timers nor other tasks could run.
const MAX_INLINE_OPS: usize = 32;

/// How often to look at the clock among them.
const INLINE_CHECK_INTERVAL: usize = 8;

/// They also stop after this time, because a regular file may be slow.
const MAX_INLINE_TIME: Duration = Duration::from_micros(100);

/// The longest timeout passed to the kernel. macOS rejects timeouts of `2^31`
/// seconds and above, so anything longer than this waits without a timeout.
const MAX_TIMEOUT: Duration = Duration::from_secs(100_000_000);

/// FreeBSD wakes up later than asked for to save power, by 5% of the timeout or
/// more by default, see the sysctl `kern.timecounter.alloweddeviation`. Being
/// late doesn't matter much for the timeouts up to this one: 10 ms were 0.6 ms
/// late, but 20 ms were 2.3 ms late. The longer ones are waited for in parts,
/// see [`Driver::wait_in_parts`].
#[cfg(freebsd)]
const MAX_WAIT_AT_ONCE: Duration = Duration::from_millis(10);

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

#[inline]
fn filter_of(interest: Interest) -> i16 {
    match interest {
        Interest::Readable => libc::EVFILT_READ,
        Interest::Writable => libc::EVFILT_WRITE,
    }
}

thread_local! {
    /// The kqueue of [`write_space`]. It is closed with the driver.
    ///
    /// Like the driver, it can't be used in a forked child.
    static PROBE: RefCell<Option<OwnedFd>> = const { RefCell::new(None) };
}

/// The space reported by `EVFILT_WRITE`, or 0 if the fd is not writable now.
pub(crate) fn write_space(fd: BorrowedFd<'_>) -> io::Result<usize> {
    PROBE
        .try_with(|probe| {
            let mut probe = probe.borrow_mut();
            // Don't touch the registration in the kqueue of the driver.
            let kq = match &*probe {
                Some(kq) => kq,
                None => probe.insert(new_kqueue()?),
            };
            let res = probe_space(kq.as_fd(), fd);
            if res.is_err() {
                // Don't leave a registration in it.
                *probe = None;
            }
            res
        })
        .map_err(io::Error::other)?
}

fn new_kqueue() -> io::Result<OwnedFd> {
    let kq = syscall!(libc::kqueue())? as RawFd;
    // SAFETY: it is just created.
    let kq = unsafe { OwnedFd::from_raw_fd(kq) };
    fcntl_setfd(&kq, FdFlags::CLOEXEC)?;
    Ok(kq)
}

/// `kq` has no registration before and after this.
fn probe_space(kq: BorrowedFd<'_>, fd: BorrowedFd<'_>) -> io::Result<usize> {
    let mut change = make_kevent(
        fd.as_raw_fd() as _,
        libc::EVFILT_WRITE,
        libc::EV_ADD | libc::EV_ONESHOT,
        0,
        std::ptr::null_mut(),
    );
    let mut ev = change;
    let timeout = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let len = syscall!(libc::kevent(
        kq.as_raw_fd(),
        &change,
        1,
        &mut ev,
        1,
        &timeout
    ))?;
    if len == 0 {
        // It would be reported for another fd later.
        change.flags = libc::EV_DELETE;
        syscall!(libc::kevent(
            kq.as_raw_fd(),
            &change,
            1,
            std::ptr::null_mut(),
            0,
            &timeout
        ))?;
        return Ok(0);
    }
    debug_assert!({ ev.ident } == { change.ident });
    if ev.flags & libc::EV_ERROR != 0 && ev.data != libc::EPIPE as _ {
        return Err(io::Error::from_raw_os_error(ev.data as _));
    }
    if ev.flags & (libc::EV_ERROR | libc::EV_EOF) != 0 {
        // The peer is closed, and a write fails immediately.
        return Ok(usize::MAX);
    }
    Ok(ev.data as _)
}

/// Whether the fd is a device, but not a terminal.
fn is_plain_file(fd: RawFd) -> bool {
    // SAFETY: the fd is only borrowed here, and the calls fail if it is closed.
    let stat = fstat(unsafe { BorrowedFd::borrow_raw(fd) });
    stat.is_ok_and(|stat| {
        matches!(
            FileType::from_raw_mode(stat.st_mode as _),
            FileType::CharacterDevice | FileType::BlockDevice | FileType::RegularFile
        )
    }) && unsafe { libc::isatty(fd) } == 0
}

/// Whether an op on a device which can't be registered doesn't have to wait.
fn is_device_ready(fd: RawFd, interest: Interest) -> bool {
    let events = poll_events(fd, interest);
    // macOS doesn't support `poll()` for them either, only `select()`.
    #[cfg(target_vendor = "apple")]
    if events & libc::POLLNVAL != 0 {
        return is_selected(fd, interest);
    }
    events & !libc::POLLNVAL != 0
}

/// Whether `select()` reports the fd as ready now. It doesn't support large
/// fds, which are never ready.
#[cfg(target_vendor = "apple")]
fn is_selected(fd: RawFd, interest: Interest) -> bool {
    if !(0..libc::FD_SETSIZE as RawFd).contains(&fd) {
        return false;
    }
    let mut timeout = libc::timeval {
        tv_sec: 0,
        tv_usec: 0,
    };
    // SAFETY: the set is valid if it's zeroed, and the fd is in its range.
    unsafe {
        let mut set: libc::fd_set = std::mem::zeroed();
        libc::FD_SET(fd, &mut set);
        let null = std::ptr::null_mut();
        let (read, write) = match interest {
            Interest::Readable => (&raw mut set, null),
            Interest::Writable => (null, &raw mut set),
        };
        libc::select(fd + 1, read, write, null, &mut timeout) == 1
    }
}

/// Ops waiting for the same fd and interest, with an inline slot for the first
/// one. The tail is boxed to keep [`FdSlot`] small, as it is rarely used.
#[derive(Debug, Default)]
struct WaitQueue {
    /// Changed on every registration. Some events are not dispatched
    /// immediately, and those with another number were reported before the last
    /// registration, maybe for another file with the same fd.
    seq: usize,
    registration: Registration,
    head: Option<ErasedKey>,
    #[allow(clippy::box_collection)]
    tail: Option<Box<VecDeque<ErasedKey>>>,
}

impl WaitQueue {
    #[inline]
    fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    #[inline]
    fn push(&mut self, key: ErasedKey, front: bool) {
        match (&mut self.head, front) {
            (slot @ None, _) => *slot = Some(key),
            (Some(head), true) => {
                let prev = std::mem::replace(head, key);
                self.tail
                    .get_or_insert_with(Default::default)
                    .push_front(prev);
            }
            (Some(_), false) => self
                .tail
                .get_or_insert_with(Default::default)
                .push_back(key),
        }
    }

    #[inline]
    fn pop(&mut self) -> Option<ErasedKey> {
        let next = self.tail.as_mut().and_then(|tail| tail.pop_front());
        std::mem::replace(&mut self.head, next)
    }

    /// Remove all the occurrences of the key. Returns whether there was any.
    fn remove(&mut self, key: &ErasedKey) -> bool {
        let mut removed = false;
        if let Some(tail) = self.tail.as_mut() {
            let len = tail.len();
            tail.retain(|k| k != key);
            removed = tail.len() != len;
        }
        if self.head.as_ref() == Some(key) {
            self.pop();
            removed = true;
        }
        removed
    }
}

/// The registration of an fd and interest in the kernel.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Registration {
    /// Not registered.
    #[default]
    None,
    /// Registered with `EV_ONESHOT`, and dropped by the kernel once the event
    /// is delivered.
    Oneshot,
    /// Registered with `EV_CLEAR`, and kept until the fd is closed. The kernel
    /// only reports the data received after the last event.
    Edge {
        /// The id of the socket it is registered for, or 0 if it is unknown.
        /// The fd is closed and reused if the id is changed.
        owner: u64,
        /// Whether there will be an event if there is any data. It is false
        /// after an event, until the socket is seen empty. The fd should be
        /// registered again if it is false, and the kernel will check it.
        fresh: bool,
    },
}

#[derive(Debug, Default)]
struct FdSlot {
    read: WaitQueue,
    write: WaitQueue,
}

impl FdSlot {
    #[inline]
    fn queue(&mut self, interest: Interest) -> &mut WaitQueue {
        match interest {
            Interest::Readable => &mut self.read,
            Interest::Writable => &mut self.write,
        }
    }
}

/// Lock-free, changelist-batched direct `kqueue` driver for Apple platforms,
/// FreeBSD and DragonFly BSD.
///
/// Compared to the generic `polling` backend:
/// - Eliminates `RwLock<HashSet<SourceId>>` on every add/modify/delete.
/// - Eliminates per-call heap allocation in `submit_changes()`.
/// - Registers interests with `EV_ADD | EV_ONESHOT`. The kernel checks the
///   readiness on every registration, and drops it once the event is delivered.
///   Hence an fd without waiters never wakes up the driver.
/// - Registers a socket with a unique id only once to receive from it, with
///   `EV_ADD | EV_CLEAR`. The id tells whether the fd is reused. It is
///   registered again only if it may have remaining data. Without waiters, it
///   wakes up the driver twice at most before the registration is dropped.
/// - Updates read and write filters independently.
/// - Batches pending `kevent` registrations into the `wait` syscall so a single
///   `kevent()` handles both submission and completion harvesting.
/// - Uses an O(1) fd-indexed `Vec<FdSlot>` with an inline single-waiter fast
///   path instead of SipHash `HashMap<RawFd, VecDeque>`.
pub(crate) struct Driver {
    notify: Arc<Notify>,
    changes: Vec<libc::kevent>,
    events: Vec<libc::kevent>,
    /// The index of the first event in `events` that is not dispatched.
    next_event: usize,
    /// Whether the events being dispatched were reported by an earlier poll.
    leftover: bool,
    /// Whether the kernel may have more events, although nothing tells it. The
    /// caller of [`Driver::flush`] may have consumed the readiness of the fd
    /// before a poll which didn't ask the kernel for events.
    recheck: bool,
    /// The number of ops completed by [`Decision::TryInOrder`] since the last
    /// poll.
    inline_ops: usize,
    /// The time of the first one of them.
    inline_start: Option<Instant>,
    slots: Vec<FdSlot>,
    pool: AsyncifyPool<CompletionQueue>,
    cancelled: Vec<Entry>,
    inline_budget: InlineBudget,
    /// The number of AIOs in flight. Their keys are leaked.
    #[cfg(aio)]
    aio: usize,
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
            next_event: 0,
            leftover: false,
            recheck: false,
            inline_ops: 0,
            inline_start: None,
            slots: Vec::new(),
            pool,
            cancelled: Vec::new(),
            inline_budget: InlineBudget::default(),
            #[cfg(aio)]
            aio: 0,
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

    /// Queue a registration. It is submitted by the next [`Driver::poll`] or
    /// [`Driver::flush`].
    #[inline]
    fn arm(&mut self, arg: WaitArg) {
        let WaitArg {
            fd,
            interest,
            owner,
        } = arg;
        let queue = self.slots[fd as usize].queue(interest);
        let registration = &mut queue.registration;
        // The kernel doesn't change the mode of an existing registration.
        let edge = match *registration {
            Registration::Edge {
                owner: registered,
                fresh: true,
            } if owner != 0 && owner == registered => return,
            Registration::Edge { .. } => true,
            Registration::Oneshot => false,
            Registration::None => owner != 0,
        };
        let mode = if edge {
            *registration = Registration::Edge { owner, fresh: true };
            libc::EV_CLEAR
        } else {
            *registration = Registration::Oneshot;
            libc::EV_ONESHOT
        };
        queue.seq = queue.seq.wrapping_add(SEQ_STEP);
        let udata = queue.seq | TAG_ADD;
        self.changes.push(make_kevent(
            fd as libc::uintptr_t,
            filter_of(interest),
            libc::EV_ADD | mode,
            0,
            udata as _,
        ));
    }

    /// Queue the deletion of a registration.
    fn disarm(&mut self, fd: RawFd, interest: Interest) {
        let ident = fd as libc::uintptr_t;
        let filter = filter_of(interest);
        // The op is usually cancelled soon after it is submitted. If the
        // registration is still pending, replace it instead of adding a change.
        // Only the last change of the filter decides the final state, and the
        // kernel applies all of them before reporting any event.
        let pending = self
            .changes
            .iter_mut()
            .rev()
            .take(MAX_DISARM_LOOKBACK)
            .find(|ev| ev.ident == ident && ev.filter == filter);
        let change = make_kevent(ident, filter, libc::EV_DELETE, 0, TAG_DELETE as _);
        match pending {
            Some(ev) => *ev = change,
            None => self.changes.push(change),
        }
    }

    #[inline]
    fn queue_submit(&mut self, key: ErasedKey, arg: WaitArg, front: bool) {
        let idx = arg.fd as usize;
        if idx >= self.slots.len() {
            self.slots.resize_with(idx + 1, FdSlot::default);
        }
        self.slots[idx].queue(arg.interest).push(key, front);
        // Don't skip it if there are other waiters: the fd may have been closed
        // and reused since they were queued.
        self.arm(arg);
    }

    /// Submit an op to all fds it waits for.
    fn submit_all(&mut self, key: ErasedKey, args: Multi<WaitArg>, front: bool) {
        let mut args = args.into_iter();
        let Some(last) = args.next_back() else {
            return;
        };
        for arg in args {
            self.queue_submit(key.clone(), arg, front);
        }
        self.queue_submit(key, last, front);
    }

    fn remove_one(&mut self, key: &ErasedKey, fd: RawFd) -> bool {
        let mut removed = false;
        for interest in [Interest::Readable, Interest::Writable] {
            let Some(slot) = self.slots.get_mut(fd as usize) else {
                break;
            };
            let queue = slot.queue(interest);
            if queue.remove(key) {
                removed = true;
                // Keep the registration if it could be used again.
                let keep =
                    matches!(queue.registration, Registration::Edge { owner, .. } if owner != 0);
                if queue.is_empty() && !keep {
                    queue.registration = Registration::None;
                    self.disarm(fd, interest);
                }
            }
        }
        removed
    }

    pub fn attach(&mut self, _fd: RawFd) -> io::Result<()> {
        Ok(())
    }

    pub fn cancel(&mut self, key: ErasedKey) {
        if self.inline_budget.cancel(&key) {
            self.cancelled.push(Entry::new_cancelled(key));
            return;
        }
        let op_type = key.borrow().carrier.op_type();
        match op_type {
            None => {}
            Some(OpType::Fd(fds)) => {
                let mut pushed = false;
                for fd in fds {
                    if self.remove_one(&key, fd) && !pushed {
                        // The socket had no data, or the op would have been
                        // completed. The next receive should wait first.
                        let mut op = key.borrow();
                        let extra = op.extra_mut().as_poll_mut();
                        if extra
                            .track
                            .iter()
                            .all(|t| matches!(t.arg.interest, Interest::Readable))
                        {
                            extra.sock_nonempty = Some(false);
                        }
                        drop(op);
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

    /// Whether new ops should be [delayed](Driver::try_delay).
    #[inline]
    pub fn should_delay(&self) -> bool {
        self.inline_budget.is_exhausted()
    }

    /// See [`InlineBudget::try_delay`].
    pub fn try_delay(&mut self, key: &ErasedKey) -> bool {
        self.inline_budget.try_delay(key)
    }

    /// Submit the ops delayed by the last [`InlineBudget`]. The next poll
    /// reports the completed ones.
    pub fn submit_delayed(&mut self) {
        for _ in 0..self.inline_budget.delayed_len() {
            let Some(key) = self.inline_budget.pop_delayed() else {
                break;
            };
            if let Poll::Ready(res) = catch_submit(|| self.push(key.clone())) {
                self.cancelled.push(Entry::new(key, res));
            }
        }
    }

    /// [Submit](Self::submit_delayed) the delayed ops, and report the completed
    /// ones now.
    fn dispatch_delayed(&mut self) {
        if self.inline_budget.has_delayed() {
            self.submit_delayed();
            self.poll_completed();
        }
    }

    /// Count an op which is completed immediately.
    #[inline]
    pub fn completed_inline(&mut self) {
        self.inline_budget.completed();
    }

    pub fn push(&mut self, key: ErasedKey) -> Poll<io::Result<usize>> {
        let decision = key.borrow().carrier.pre_submit();
        match decision {
            Ok(decision) => self.submit(key, decision),
            Err(e) => {
                self.completed_inline();
                Poll::Ready(Err(e))
            }
        }
    }

    /// Whether an op of [`Decision::TryInOrder`] can be performed now.
    fn can_try_inline(&mut self) -> bool {
        if self.inline_ops >= MAX_INLINE_OPS {
            return false;
        }
        if self.inline_ops.is_multiple_of(INLINE_CHECK_INTERVAL) {
            let now = Instant::now();
            let start = *self.inline_start.get_or_insert(now);
            if now.duration_since(start) >= MAX_INLINE_TIME {
                self.inline_ops = MAX_INLINE_OPS;
                return false;
            }
        }
        true
    }

    /// Submit an op after its [`Decision`] is made.
    pub fn submit(&mut self, key: ErasedKey, decision: Decision) -> Poll<io::Result<usize>> {
        match decision {
            Decision::Wait(args) => {
                if let &[arg] = args.as_slice() {
                    key.borrow().extra_mut().as_poll_mut().set_arg(arg);
                    self.queue_submit(key, arg, false);
                } else {
                    key.borrow()
                        .extra_mut()
                        .as_poll_mut()
                        .set_args(args.clone());
                    self.submit_all(key, args, false);
                }
                Poll::Pending
            }
            Decision::TryInOrder(arg) => {
                let idle = self
                    .slots
                    .get_mut(arg.fd as usize)
                    .is_none_or(|slot| slot.queue(arg.interest).is_empty());
                if idle
                    && self.can_try_inline()
                    && let Poll::Ready(res) = key.borrow().carrier.operate()
                {
                    self.inline_ops += 1;
                    return Poll::Ready(res);
                }
                self.submit(key, Decision::Wait(Multi::from_buf([arg])))
            }
            Decision::Completed(res) => {
                self.completed_inline();
                Poll::Ready(Ok(res))
            }
            Decision::Blocking => {
                self.push_blocking(key);
                Poll::Pending
            }
            Decision::BlockingFile(job) => {
                self.pool.submit_file(job.access, key, job.operate());
                Poll::Pending
            }
            #[cfg(aio)]
            Decision::Aio(AioArg { mut aiocbp, submit }) => {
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
                        self.aio += 1;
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
        self.pool.submit(key, operate_blocking);
    }

    /// Whether there is something to do in the next poll without waiting.
    fn has_completed(&self) -> bool {
        !self.cancelled.is_empty() || self.inline_budget.has_delayed() || self.pool.has_completed()
    }

    /// Submit the pending changes without waiting. The caller may wait for the
    /// fd of the driver after that, so the kernel has to know all of them.
    pub fn flush(&mut self) -> bool {
        if self.has_events() {
            // The next poll won't wait, and the changes are submitted after all
            // events are dispatched.
            self.notify.reset();
            return true;
        }
        let mut need_poll = !self.submit_changes();
        // Pending completions don't make the fd of the driver readable.
        need_poll |= self.has_completed();
        // Reset the flag at last, as failed ops may have woken the driver.
        self.notify.reset() || need_poll || self.recheck
    }

    /// Returns false if some of the changes are not registered, and the driver
    /// should be polled.
    fn submit_changes(&mut self) -> bool {
        if self.changes.is_empty() {
            return true;
        }
        // With `EV_RECEIPT`, the kernel reports the result of each change
        // instead of the pending events, which are left for `poll`.
        for ev in &mut self.changes {
            ev.flags |= libc::EV_RECEIPT;
        }
        if self.kevent(Some(Duration::ZERO)).is_err() {
            // The changes are kept, and `poll` will retry. It should wait for
            // events instead of the results of the changes.
            for ev in &mut self.changes {
                ev.flags &= !libc::EV_RECEIPT;
            }
            return false;
        }
        let mut success = true;
        while self.has_events() {
            let ev = self.events[self.next_event];
            self.next_event += 1;
            if ev.data != 0 {
                success &= self.handle_change_error(&ev);
            }
        }
        success
    }

    /// Submit the pending changes and wait for events.
    fn kevent(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        debug_assert!(!self.has_events());
        self.events.clear();
        self.next_event = 0;
        // A failed change takes a place in the event list. If there's no place
        // left, the kernel fails the call and drops the changes behind it.
        self.events.reserve(self.changes.len());

        let ts = timeout
            .filter(|timeout| *timeout <= MAX_TIMEOUT)
            .map(|timeout| libc::timespec {
                tv_sec: timeout.as_secs() as _,
                tv_nsec: timeout.subsec_nanos() as _,
            });
        // SAFETY: the pointers are valid for the lengths passed.
        let res = unsafe {
            libc::kevent(
                self.notify.kq.as_raw_fd(),
                self.changes.as_ptr(),
                self.changes.len() as _,
                self.events.as_mut_ptr(),
                self.events.capacity() as _,
                ts.as_ref().map_or(std::ptr::null(), |ts| ts as *const _),
            )
        };
        if res == -1 {
            let err = io::Error::last_os_error();
            // Only waiting is interruptible, and the changes are applied before
            // that. Otherwise keep them, as it is fine to apply them twice.
            if err.kind() == io::ErrorKind::Interrupted {
                self.changes.clear();
            }
            return Err(err);
        }
        self.changes.clear();
        // SAFETY: the kernel has initialized `res` events.
        unsafe { self.events.set_len(res as usize) };
        Ok(())
    }

    /// Wait for events. There are none if it times out.
    fn wait(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        #[cfg(freebsd)]
        if let Some(timeout) = timeout.filter(|timeout| *timeout > MAX_WAIT_AT_ONCE) {
            return self.wait_in_parts(timeout);
        }
        self.kevent(timeout)
    }

    /// Wait for most of the time first, so that being late doesn't matter,
    /// and then for the rest of it.
    #[cfg(freebsd)]
    fn wait_in_parts(&mut self, timeout: Duration) -> io::Result<()> {
        let start = Instant::now();
        let mut rest = timeout;
        while rest > MAX_WAIT_AT_ONCE {
            self.kevent(Some(rest - rest / 8))?;
            if self.has_events() {
                return Ok(());
            }
            rest = timeout.saturating_sub(start.elapsed());
        }
        self.kevent(Some(rest))
    }

    /// Handle a change rejected by the kernel. Returns true if it is ignored.
    fn handle_change_error(&mut self, ev: &libc::kevent) -> bool {
        // The fd may be closed, or the event may be delivered already.
        if ev.udata as usize & TAG_MASK != TAG_ADD {
            return true;
        }
        let fd = ev.ident as RawFd;
        let interest = match ev.filter {
            libc::EVFILT_READ => Interest::Readable,
            libc::EVFILT_WRITE => Interest::Writable,
            _ => return true,
        };
        let code = ev.data as i32;
        if let Some(slot) = self.slots.get_mut(fd as usize) {
            slot.queue(interest).registration = Registration::None;
        }
        if code == libc::EPIPE {
            // The peer of the pipe is closed. The op will find it out.
            self.dispatch_fd_event(fd, interest, None);
            return false;
        }
        // Some devices can't be waited for, such as `/dev/urandom`, and
        // `/dev/null` on macOS. Most of them are always ready like regular
        // files, but not all, such as `/dev/sysmouse`. macOS also rejects
        // `/dev/tty`, but reading it blocks. The shared memory objects of
        // FreeBSD look like regular files, but can't be waited for.
        let unsupported =
            matches!(code, libc::EINVAL | libc::ENODEV | libc::EOPNOTSUPP) && is_plain_file(fd);
        // None of the waiters could be woken by the kernel.
        while let Some(key) = self
            .slots
            .get_mut(fd as usize)
            .and_then(|slot| slot.queue(interest).pop())
        {
            let fds: Multi<RawFd> = key
                .borrow()
                .extra()
                .as_poll()
                .track
                .iter()
                .map(|t| t.arg.fd)
                .collect();
            let single = fds.len() == 1;
            for fd in fds {
                self.remove_one(&key, fd);
            }
            let mut res = Poll::Pending;
            if unsupported && single && is_device_ready(fd, interest) {
                res = key.borrow().carrier.operate();
            }
            let res = match res {
                Poll::Ready(res) => res,
                Poll::Pending => Err(io::Error::from_raw_os_error(code)),
            };
            Entry::new(key, res).notify();
        }
        false
    }

    fn poll_completed(&mut self) -> bool {
        let mut ready = self.pool.poll();
        for entry in self.cancelled.drain(..) {
            entry.notify();
            ready = true;
        }
        ready
    }

    /// `ev` is the event reported by the kernel, or [`None`] if there isn't
    /// one.
    fn dispatch_fd_event(&mut self, fd: RawFd, interest: Interest, ev: Option<&libc::kevent>) {
        let Some(slot) = self.slots.get_mut(fd as usize) else {
            return;
        };
        let queue = slot.queue(interest);
        let stale = ev.is_some_and(|ev| ev.udata as usize != queue.seq | TAG_ADD);
        // The event tells nothing about the current file if it is stale.
        let ev = ev.filter(|_| !stale);
        let mut unused = false;
        if stale {
            // The kernel will report the new registration if the fd is ready,
            // but that event may be stale again before it is dispatched if the
            // ops are submitted often. Ask the kernel now, or they may wait
            // forever.
            if queue.is_empty() || !is_ready(fd, interest) {
                return;
            }
            // Other registrations are kept, and will be reported later.
            if queue.registration == Registration::Oneshot {
                queue.registration = Registration::None;
                self.disarm(fd, interest);
            }
        } else {
            match &mut queue.registration {
                // Nobody has read the data since the last event if it is false.
                Registration::Edge { fresh, .. } => unused = !std::mem::replace(fresh, false),
                // The registration is gone with the event.
                registration => *registration = Registration::None,
            }
        }
        let queue = self.slots[fd as usize].queue(interest);
        let Some(key) = queue.pop() else {
            if unused {
                // Don't be woken up by it again.
                queue.registration = Registration::None;
                self.disarm(fd, interest);
            }
            return;
        };
        // The fd may still be ready for other waiters.
        if let Some(next) = &queue.head {
            let owner = next.borrow().extra().as_poll().owner_of(fd);
            self.arm(WaitArg {
                fd,
                interest,
                owner,
            });
        }

        let mut op = key.borrow();
        let owner = op.extra().as_poll().owner_of(fd);
        if !op.extra_mut().as_poll_mut().handle_event(fd) {
            return;
        }
        let error = match ev {
            Some(ev) if ev.flags & libc::EV_EOF != 0 && ev.fflags != 0 => Some(ev.fflags as i32),
            // An error may come while the events before this one are handled,
            // or after an earlier poll.
            Some(_) if self.next_event == 1 && !self.leftover => Some(0),
            _ => None,
        };
        let res = op.carrier.operate_event(error);
        match res {
            // Submit all fds back to the front of the queue.
            Poll::Pending => {
                self.set_empty(fd, interest, owner);
                let extra = op.extra_mut().as_poll_mut();
                extra.reset();
                let args = extra.track.iter().map(|t| t.arg).collect();
                drop(op);
                self.submit_all(key, args, true);
            }
            Poll::Ready(res) => {
                if let (Ok(len), Some(ev), Interest::Readable) = (&res, ev, interest) {
                    let eof = (ev.flags & libc::EV_EOF) != 0;
                    let nonempty = op.carrier.sock_nonempty(*len, ev.data as usize);
                    // The next receive doesn't need to wait if the peer is
                    // closed, even if there is no data.
                    let nonempty = nonempty.filter(|n| *n || !eof);
                    op.extra_mut().as_poll_mut().sock_nonempty = nonempty;
                    if nonempty == Some(false) {
                        self.set_empty(fd, interest, owner);
                    }
                }
                op.set_result(res)
            }
        }
    }

    /// The socket with the id is seen empty after the last event.
    fn set_empty(&mut self, fd: RawFd, interest: Interest, owner: u64) {
        if let Registration::Edge {
            owner: registered,
            fresh,
        } = &mut self.slots[fd as usize].queue(interest).registration
            && *registered == owner
        {
            *fresh = true;
        }
    }

    /// Take the result of a completed AIO.
    #[cfg(aio)]
    fn complete_aio(&mut self, user_data: usize) -> Option<(ErasedKey, io::Result<usize>)> {
        // SAFETY: the key is leaked when the AIO is submitted.
        let key = unsafe { crate::key::BorrowedKey::from_raw(user_data) };
        let op_type = key.borrow().carrier.op_type();
        let Some(OpType::Aio(aiocbp)) = op_type else {
            return None;
        };
        // The event is only reported after the AIO is completed, and the error
        // is returned here as well, so there's no need to call `aio_error`.
        let res = syscall!(libc::aio_return(aiocbp.as_ptr()));
        self.aio -= 1;
        // SAFETY: the AIO is completed, and we take back the leaked key.
        Some((unsafe { ErasedKey::from_raw(user_data) }, res))
    }

    #[cfg(aio)]
    fn dispatch_aio_event(&mut self, user_data: usize) {
        if let Some((key, res)) = self.complete_aio(user_data) {
            Entry::new(key, res).notify();
        }
    }

    /// Wait for the AIOs in flight. The kernel uses their buffers, and it
    /// limits the number of AIOs of the process until their results are taken.
    #[cfg(aio)]
    fn drain_aio_for_drop(&mut self, deadline: Instant) {
        self.changes.clear();
        while self.aio > 0 {
            while self.has_events() {
                let ev = self.events[self.next_event];
                self.next_event += 1;
                if ev.filter == libc::EVFILT_AIO
                    && let Some((key, res)) = self.complete_aio(ev.udata as usize)
                {
                    key.borrow().apply_result(&res);
                }
            }
            if self.aio == 0 {
                break;
            }
            let timeout = deadline.saturating_duration_since(Instant::now());
            match self.kevent(Some(timeout)) {
                Ok(()) if self.has_events() || !timeout.is_zero() => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                _ => {
                    warn!("leaking in-flight AIOs on driver drop: timed out or failed to wait");
                    break;
                }
            }
        }
    }

    fn dispatch(&mut self, ev: &libc::kevent) {
        match ev.filter {
            // It only interrupts the waiting.
            libc::EVFILT_USER => {}
            #[cfg(aio)]
            libc::EVFILT_AIO => self.dispatch_aio_event(ev.udata as usize),
            _ if (ev.flags & libc::EV_ERROR) != 0 => {
                if ev.data != 0 {
                    self.handle_change_error(ev);
                }
            }
            libc::EVFILT_READ => {
                self.dispatch_fd_event(ev.ident as _, Interest::Readable, Some(ev))
            }
            libc::EVFILT_WRITE => {
                self.dispatch_fd_event(ev.ident as _, Interest::Writable, Some(ev))
            }
            _ => {}
        }
    }

    /// Whether some events are left by the last poll.
    #[inline]
    fn has_events(&self) -> bool {
        self.next_event < self.events.len()
    }

    /// Dispatch at most [`MAX_EVENTS_PER_POLL`] events.
    fn dispatch_events(&mut self) {
        let mut count = 0;
        while self.has_events() {
            let ev = self.events[self.next_event];
            // The rejected changes are always reported first. Handle all of
            // them now, or they may fail a new op, whose fd is the same number.
            if (ev.flags & libc::EV_ERROR) == 0 {
                if count == MAX_EVENTS_PER_POLL {
                    break;
                }
                count += 1;
            }
            // Skip the event even if the op panics.
            self.next_event += 1;
            self.dispatch(&ev);
        }
    }

    pub fn poll(&mut self, mut timeout: Option<Duration>) -> io::Result<()> {
        self.inline_ops = 0;
        self.inline_start = None;
        self.inline_budget.reset();
        self.leftover = self.has_events();
        if self.leftover {
            self.recheck = true;
            self.poll_completed();
            self.dispatch_events();
            self.dispatch_delayed();
            self.notify.set_awake();
            return Ok(());
        }

        let timeout_is_some = timeout.is_some();
        let has_delayed = self.inline_budget.has_delayed();
        let has_completed = self.has_completed();
        let need_wait = !self.notify.reset();
        if !need_wait || has_completed {
            timeout = Some(Duration::ZERO);
        }

        // Ask again if the call fails, or if there was no place for more
        // events.
        self.recheck = true;
        let res = self.wait(timeout);
        self.recheck = res.is_err() || self.events.len() == self.events.capacity();
        self.notify.set_awake();
        let interrupted = match res {
            Ok(()) => false,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => true,
            Err(e) => return Err(e),
        };

        // An op may have completed in the thread pool while waiting, whose
        // wakeup has been consumed. Always check the completions.
        let completed = self.poll_completed();
        if self.events.is_empty() && !completed && !has_delayed && !interrupted && timeout_is_some {
            return Err(io::Error::from_raw_os_error(libc::ETIMEDOUT));
        }

        self.dispatch_events();
        self.dispatch_delayed();
        // Clear the notification state to avoid empty loops.
        self.notify.set_awake();
        Ok(())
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
        let deadline = drop_deadline(self.drop_timeout);
        #[cfg(aio)]
        self.drain_aio_for_drop(deadline);
        self.pool.drain_for_drop(deadline);
        PROBE.try_with(RefCell::take).ok();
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

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        os::unix::net::UnixStream,
    };

    use super::*;

    fn fill(mut s: &UnixStream) -> usize {
        s.set_nonblocking(true).unwrap();
        let mut len = 0;
        while let Ok(n) = s.write(&[0; 512]) {
            len += n;
        }
        s.set_nonblocking(false).unwrap();
        len
    }

    /// The answer is never about the fd of an earlier call.
    #[test]
    fn write_space_of_each_fd() {
        let (a, mut a_peer) = UnixStream::pair().unwrap();
        let (b, _b_peer) = UnixStream::pair().unwrap();
        assert!(write_space(a.as_fd()).unwrap() > 0);
        let len = fill(&a);
        fill(&b);
        assert_eq!(write_space(a.as_fd()).unwrap(), 0);

        // Now `a` is writable, but `b` isn't.
        a_peer.read_exact(&mut vec![0; len]).unwrap();
        assert_eq!(write_space(b.as_fd()).unwrap(), 0);
        assert!(write_space(a.as_fd()).unwrap() > 0);

        drop(a_peer);
        assert_eq!(write_space(a.as_fd()).unwrap(), usize::MAX);
        assert_eq!(write_space(b.as_fd()).unwrap(), 0);
    }

    #[test]
    fn probe_is_closed_with_driver() {
        let driver = crate::Proactor::new().unwrap();
        let (a, _b) = UnixStream::pair().unwrap();
        write_space(a.as_fd()).unwrap();
        let kq = PROBE.with_borrow(|kq| kq.as_ref().unwrap().as_raw_fd());
        write_space(a.as_fd()).unwrap();
        assert_eq!(PROBE.with_borrow(|p| p.as_ref().unwrap().as_raw_fd()), kq);
        drop(driver);
        assert!(PROBE.with_borrow(Option::is_none));
    }
}
