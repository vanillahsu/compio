mod op;
pub use op::*;

mod budget;
use budget::{InlineBudget, catch_submit};

#[cfg(kqueue)]
mod kqueue;
#[cfg(kqueue)]
pub(crate) use kqueue::{Driver, write_space};

#[cfg(not(kqueue))]
mod polling_impl {
    use std::{
        collections::{HashMap, VecDeque},
        num::NonZeroUsize,
        sync::Arc,
    };

    use polling::{Event, Events, Poller};

    use super::{InlineBudget, catch_submit, op::*};
    use crate::{
        AsyncifyPool, CompletionQueue, Entry,
        sys::{
            driver::{AwakeFlag, drop_deadline},
            extra::PollExtra,
            prelude::*,
        },
    };

    /// Event key of an fd. AIO events carry the op pointer instead, whose low
    /// bit is always clear.
    fn fd_key(fd: RawFd) -> usize {
        ((fd as usize) << 1) | 1
    }

    fn key_fd(key: usize) -> Option<RawFd> {
        (key & 1 == 1).then_some((key >> 1) as RawFd)
    }

    /// Arms `fd` for the interests in `queue`, adding it to the poller unless
    /// it is `registered` already.
    ///
    /// # Safety
    /// The input fd should be valid.
    unsafe fn arm(poller: &Poller, fd: RawFd, queue: &FdQueue, registered: bool) -> io::Result<()> {
        let event = Event::new(
            fd_key(fd),
            !queue.read_queue.is_empty(),
            !queue.write_queue.is_empty(),
        );
        let fd = unsafe { BorrowedFd::borrow_raw(fd) };
        if registered {
            match poller.modify(fd, event) {
                // The fd was closed and its number reused.
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                res => return res,
            }
        }
        // SAFETY: registrations are kept after their ops finish and may outlive
        // the fd, against the contract of `Poller::add`. epoll and event ports
        // drop them with the file, and `add` and `modify` fall back to each
        // other.
        match unsafe { poller.add(&fd, event) } {
            // epoll kept the registration of a closed duplicate of this file.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => poller.modify(fd, event),
            res => res,
        }
    }

    #[derive(Debug, Default)]
    struct FdQueue {
        read_queue: VecDeque<ErasedKey>,
        write_queue: VecDeque<ErasedKey>,
    }

    /// A token to remove an interest from `FdQueue`.
    ///
    /// It is returned when an interest is pushed, and can be used to remove the
    /// interest later. However do be careful that the index may be invalid or
    /// does not correspond to the one inserted if other interests are added or
    /// removed before it (toctou).
    struct RemoveToken {
        idx: usize,
        is_read: bool,
    }

    impl RemoveToken {
        fn read(idx: usize) -> Self {
            Self { idx, is_read: true }
        }

        fn write(idx: usize) -> Self {
            Self {
                idx,
                is_read: false,
            }
        }
    }

    impl FdQueue {
        fn is_empty(&self) -> bool {
            self.read_queue.is_empty() && self.write_queue.is_empty()
        }

        fn remove_token(&mut self, token: RemoveToken) -> Option<ErasedKey> {
            if token.is_read {
                self.read_queue.remove(token.idx)
            } else {
                self.write_queue.remove(token.idx)
            }
        }

        pub fn push_back_interest(&mut self, key: ErasedKey, interest: Interest) -> RemoveToken {
            match interest {
                Interest::Readable => {
                    self.read_queue.push_back(key);
                    RemoveToken::read(self.read_queue.len() - 1)
                }
                Interest::Writable => {
                    self.write_queue.push_back(key);
                    RemoveToken::write(self.write_queue.len() - 1)
                }
            }
        }

        pub fn push_front_interest(&mut self, key: ErasedKey, interest: Interest) -> RemoveToken {
            let is_read = match interest {
                Interest::Readable => {
                    self.read_queue.push_front(key);
                    true
                }
                Interest::Writable => {
                    self.write_queue.push_front(key);
                    false
                }
            };
            RemoveToken { idx: 0, is_read }
        }

        /// Returns whether it was in the queue.
        pub fn remove(&mut self, key: &ErasedKey) -> bool {
            let len = self.read_queue.len() + self.write_queue.len();
            self.read_queue.retain(|k| k != key);
            self.write_queue.retain(|k| k != key);
            self.read_queue.len() + self.write_queue.len() != len
        }

        pub fn pop_interest(&mut self, event: &Event) -> Option<(ErasedKey, Interest)> {
            if event.readable
                && let Some(key) = self.read_queue.pop_front()
            {
                return Some((key, Interest::Readable));
            }
            if event.writable
                && let Some(key) = self.write_queue.pop_front()
            {
                return Some((key, Interest::Writable));
            }
            None
        }
    }

    /// Low-level driver of polling.
    pub(crate) struct Driver {
        events: Events,
        state: PollState,
        pool: AsyncifyPool<CompletionQueue>,
        cancelled: Vec<Entry>,
        inline_budget: InlineBudget,
        drop_timeout: Duration,
    }

    struct PollState {
        notify: Arc<Notify>,
        registry: HashMap<RawFd, FdQueue>,
    }

    impl Driver {
        pub fn new(builder: &ProactorBuilder) -> io::Result<Self> {
            instrument!(compio_log::Level::TRACE, "new", ?builder);
            trace!("new poll driver");

            let events = if let Some(cap) = NonZeroUsize::new(builder.capacity as _) {
                Events::with_capacity(cap)
            } else {
                Events::new()
            };
            let poll = Poller::new()?;
            let notify = Arc::new(Notify::new(poll));
            let pool = AsyncifyPool::for_driver(builder, Waker::from(notify.clone()));

            Ok(Self {
                events,
                state: PollState {
                    notify,
                    registry: HashMap::new(),
                },
                pool,
                cancelled: Vec::new(),
                inline_budget: InlineBudget::default(),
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
    }

    impl PollState {
        fn poller(&self) -> &Poller {
            &self.notify.poll
        }

        fn try_get_queue(&mut self, fd: RawFd) -> Option<&mut FdQueue> {
            self.registry.get_mut(&fd)
        }

        /// Submit a new operation to the end of the queue.
        ///
        ///  # Safety
        /// The input fd should be valid.
        unsafe fn submit(&mut self, key: ErasedKey, arg: WaitArg) -> io::Result<()> {
            let Self {
                registry, notify, ..
            } = self;
            let registered = registry.contains_key(&arg.fd);
            let queue = registry.entry(arg.fd).or_default();
            let token = queue.push_back_interest(key, arg.interest);
            let res = unsafe { arm(&notify.poll, arg.fd, queue, registered) };
            if res.is_err() {
                // Rollback the push if submission failed.
                queue.remove_token(token);
                // An existing entry may still be registered with the poller.
                if !registered {
                    registry.remove(&arg.fd);
                }
            }

            res
        }

        /// Submit a new operation to the front of the queue.
        ///
        /// # Safety
        /// The input fd should be valid.
        unsafe fn submit_front(&mut self, key: ErasedKey, arg: WaitArg) -> io::Result<()> {
            let registered = self.registry.contains_key(&arg.fd);
            let queue = self.registry.entry(arg.fd).or_default();
            queue.push_front_interest(key, arg.interest);
            unsafe { arm(&self.notify.poll, arg.fd, queue, registered) }
        }

        /// Remove one interest from the queue. Returns whether it was there.
        fn remove_one(&mut self, key: &ErasedKey, fd: RawFd) -> bool {
            let Some(queue) = self.registry.get_mut(&fd) else {
                return false;
            };
            if !queue.remove(key) {
                return false;
            }
            let res = if !queue.is_empty() {
                unsafe { arm(&self.notify.poll, fd, queue, true) }
            } else {
                // Unlike after an event, the registration is still armed.
                match self.poller().delete(unsafe { BorrowedFd::borrow_raw(fd) }) {
                    Ok(()) => {
                        self.registry.remove(&fd);
                        Ok(())
                    }
                    // The registration may already be gone.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        self.registry.remove(&fd);
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            };
            if let Err(_e) = res {
                warn!("failed to deregister fd {fd} of a removed op: {_e}");
            }
            true
        }
    }

    impl Driver {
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
                    // It may have completed, and the result waits for the next
                    // poll. Then it is in none of the queues.
                    let mut removed = false;
                    for fd in fds {
                        removed |= self.state.remove_one(&key, fd);
                    }
                    if removed {
                        self.cancelled.push(Entry::new_cancelled(key));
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
            instrument!(compio_log::Level::TRACE, "push", ?key);
            if self.inline_budget.is_exhausted() {
                if self.inline_budget.try_delay(&key) {
                    return Poll::Pending;
                }
                // It should not overtake the delayed ones, such as a shutdown
                // after a send.
                self.submit_delayed();
            }
            self.push_now(key)
        }

        fn push_now(&mut self, key: ErasedKey) -> Poll<io::Result<usize>> {
            let decision = key.borrow().carrier.pre_submit();
            let decision = match decision {
                Ok(decision) => decision,
                Err(e) => {
                    self.inline_budget.completed();
                    return Poll::Ready(Err(e));
                }
            };
            match decision {
                Decision::Wait(args) => {
                    key.borrow()
                        .extra_mut()
                        .as_poll_mut()
                        .set_args(args.clone());
                    for arg in args.iter().copied() {
                        // SAFETY: fd is from the OpCode.
                        let res = unsafe { self.state.submit(key.clone(), arg) };
                        // if submission fails, remove all previously submitted
                        // fds.
                        if let Err(e) = res {
                            args.into_iter().for_each(|arg| {
                                self.state.remove_one(&key, arg.fd);
                            });
                            return Poll::Ready(Err(e));
                        }
                        trace!("register {:?}", arg);
                    }
                    Poll::Pending
                }
                Decision::Completed(res) => {
                    self.inline_budget.completed();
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
                    debug_assert_eq!(user_data & 1, 0, "op pointers must not look like fd keys");
                    #[cfg(freebsd)]
                    {
                        // sigev_notify_kqueue
                        aiocb.aio_sigevent.sigev_signo = self.as_raw_fd();
                        aiocb.aio_sigevent.sigev_notify = libc::SIGEV_KEVENT;
                        aiocb.aio_sigevent.sigev_value.sival_ptr = user_data as _;
                    }
                    #[cfg(solarish)]
                    let mut notify = libc::port_notify {
                        portnfy_port: self.as_raw_fd(),
                        portnfy_user: user_data as _,
                    };
                    #[cfg(solarish)]
                    {
                        aiocb.aio_sigevent.sigev_notify = libc::SIGEV_PORT;
                        aiocb.aio_sigevent.sigev_value.sival_ptr = &mut notify as *mut _ as _;
                    }
                    match syscall!(submit(aiocbp.as_ptr())) {
                        Ok(_) => {
                            // Key is successfully submitted, leak it on this
                            // side.
                            key.into_raw();
                            Poll::Pending
                        }
                        // FreeBSD:
                        //   * EOPNOTSUPP: It's on a filesystem without AIO
                        //     support. Just fallback to blocking IO.
                        //   * EAGAIN: The process-wide queue is full. No safe
                        //     way to remove the (maybe) dead entries.
                        // Solarish:
                        //   * EAGAIN: Allocation failed.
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

        pub fn flush(&mut self) -> bool {
            // Pending completions don't make the fd of the driver readable.
            let need_poll = self.has_completed();
            self.state.notify.reset() || need_poll
        }

        /// Whether there is something to do in the next poll without waiting.
        fn has_completed(&self) -> bool {
            !self.cancelled.is_empty()
                || self.inline_budget.has_delayed()
                || self.pool.has_completed()
        }

        /// Submit the ops delayed by the last [`InlineBudget`]. The next poll
        /// reports the completed ones.
        fn submit_delayed(&mut self) {
            for _ in 0..self.inline_budget.delayed_len() {
                let Some(key) = self.inline_budget.pop_delayed() else {
                    break;
                };
                if let Poll::Ready(res) = catch_submit(|| self.push_now(key.clone())) {
                    self.cancelled.push(Entry::new(key, res));
                }
            }
        }

        /// [Submit](Self::submit_delayed) the delayed ops, and report the
        /// completed ones now.
        fn dispatch_delayed(&mut self) {
            if self.inline_budget.has_delayed() {
                self.submit_delayed();
                self.poll_completed();
            }
        }

        fn poll_completed(&mut self) -> bool {
            let mut ready = self.pool.poll();
            for entry in self.cancelled.drain(..) {
                entry.notify();
                ready = true;
            }
            ready
        }
    }

    impl PollState {
        #[allow(clippy::blocks_in_conditions)]
        fn poll_one(&mut self, event: Event, fd: RawFd) -> io::Result<()> {
            let Some(queue) = self.try_get_queue(fd) else {
                return Ok(());
            };

            if let Some((key, _)) = queue.pop_interest(&event)
                && let mut op = key.borrow()
                && op.extra_mut().as_poll_mut().handle_event(fd)
            {
                // Add brace here to force `Ref` drop within the scrutinee
                match { op.carrier.operate() } {
                    // Submit all fd's back to the front of the queue
                    Poll::Pending => {
                        let extra = op.extra_mut().as_poll_mut();
                        extra.reset();
                        for t in extra.track.iter() {
                            let res = unsafe { self.submit_front(key.clone(), t.arg) };
                            if let Err(e) = res {
                                // On error, remove all previously submitted
                                // fds.
                                for t in extra.track.iter() {
                                    self.remove_one(&key, t.arg.fd);
                                }
                                return Err(e);
                            }
                        }
                    }
                    Poll::Ready(res) => {
                        drop(op);
                        Entry::new(key, res).notify()
                    }
                };
            }

            // Keep the registration for the next wait.
            let Self {
                registry, notify, ..
            } = self;
            let queue = &registry[&fd];
            if queue.is_empty() {
                return Ok(());
            }
            unsafe { arm(&notify.poll, fd, queue, true) }
        }
    }

    impl Driver {
        pub fn poll(&mut self, mut timeout: Option<Duration>) -> io::Result<()> {
            instrument!(compio_log::Level::TRACE, "poll", ?timeout);
            let timeout_is_some = timeout.is_some();
            self.inline_budget.reset();
            let has_delayed = self.inline_budget.has_delayed();
            let has_completed = self.has_completed();
            let need_wait = !self.state.notify.reset();
            if !need_wait || has_completed {
                timeout = Some(Duration::ZERO);
            }
            // We need to poll the poller first to make sure it handles the
            // internal notify event (if any).
            self.events.clear();
            self.state.poller().wait(&mut self.events, timeout)?;
            self.state.notify.set_awake();
            if self.events.is_empty() {
                let completed = self.poll_completed();
                self.dispatch_delayed();
                if completed || has_delayed {
                    return Ok(());
                }
                if timeout_is_some {
                    return Err(io::Error::from_raw_os_error(libc::ETIMEDOUT));
                }
            } else if has_completed {
                self.poll_completed();
            }
            let res = self.state.poll_events(&self.events);
            self.dispatch_delayed();
            // Clear the notification state to avoid empty loops.
            self.state.notify.set_awake();
            res
        }
    }

    impl PollState {
        fn poll_events(&mut self, events: &Events) -> io::Result<()> {
            for event in events.iter() {
                trace!("receive {} for {:?}", event.key, event);
                match key_fd(event.key) {
                    Some(fd) => self.poll_one(event, fd)?,
                    #[cfg(aio)]
                    None => Self::poll_aio(event.key),
                    #[cfg(not(aio))]
                    None => unreachable!("only fds are registered without AIO"),
                }
            }

            Ok(())
        }

        #[cfg(aio)]
        fn poll_aio(user_data: usize) {
            use crate::key::BorrowedKey;

            // SAFETY: user_data is promised to be valid.
            let key = unsafe { BorrowedKey::from_raw(user_data) };
            let Some(OpType::Aio(aiocbp)) = key.borrow().carrier.op_type() else {
                unreachable!("only AIO ops are registered by pointer");
            };
            let res = match unsafe { libc::aio_error(aiocbp.as_ptr()) } {
                libc::EINPROGRESS => {
                    trace!("op {user_data} is not completed");
                    return;
                }
                _ => syscall!(libc::aio_return(aiocbp.as_ptr())),
            };
            let key = unsafe { ErasedKey::from_raw(user_data) };
            Entry::new(key, res).notify()
        }
    }

    impl Driver {
        pub fn waker(&self) -> Waker {
            Waker::from(self.state.notify.clone())
        }

        pub fn pop_multishot(
            &mut self,
            _: &ErasedKey,
        ) -> Option<BufResult<usize, crate::sys::Extra>> {
            None
        }
    }

    impl AsRawFd for Driver {
        fn as_raw_fd(&self) -> RawFd {
            self.state.poller().as_raw_fd()
        }
    }

    impl Drop for Driver {
        fn drop(&mut self) {
            let deadline = drop_deadline(self.drop_timeout);
            for (fd, queue) in &self.state.registry {
                // Entries without ops may name closed fds.
                if queue.is_empty() {
                    continue;
                }
                let fd = unsafe { BorrowedFd::borrow_raw(*fd) };
                self.state.poller().delete(fd).ok();
            }
            self.pool.drain_for_drop(deadline);
        }
    }

    impl Entry {
        pub(crate) fn new_cancelled(key: ErasedKey) -> Self {
            Entry::new(key, Err(io::Error::from_raw_os_error(libc::ECANCELED)))
        }
    }

    /// A notify handle to the inner driver.
    pub(crate) struct Notify {
        poll: Poller,
        awake: AwakeFlag,
    }

    impl Notify {
        fn new(poll: Poller) -> Self {
            Self {
                poll,
                awake: AwakeFlag::new(),
            }
        }

        fn set_awake(&self) {
            self.awake.set();
        }

        fn reset(&self) -> bool {
            self.awake.reset()
        }
    }

    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            if !self.awake.wake() {
                self.poll.notify().ok();
            }
        }
    }
}
#[cfg(not(kqueue))]
pub(crate) use polling_impl::Driver;
