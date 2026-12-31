pub use self::OpCode as PollOpCode;
use crate::{asyncify::FileAccess, key::RawOp, sys::prelude::*};

/// Represents the filter type of kqueue. `polling` crate doesn't expose such
/// API, and we need to know about it when `cancel` is called.
#[non_exhaustive]
pub enum OpType {
    /// The operation polls an fd.
    Fd(Multi<RawFd>),
    /// The operation submits an AIO.
    #[cfg(aio)]
    Aio(NonNull<libc::aiocb>),
}

/// Used by [`Decision::BlockingFile`].
#[doc(hidden)]
#[derive(Debug)]
pub struct FileJob {
    pub(crate) access: FileAccess,
    /// Perform it even if it is cancelled.
    pub(crate) always: bool,
}

impl FileJob {
    pub(super) fn operate(&self) -> fn(&mut RawOp<dyn crate::Carry>) -> io::Result<usize> {
        if self.always {
            operate_blocking
        } else {
            operate_file
        }
    }
}

/// Result of [`OpCode::pre_submit`].
#[derive(Debug)]
#[non_exhaustive]
pub enum Decision {
    /// Instant operation, no need to submit
    Completed(usize),
    /// Async operation, needs to submit
    Wait(Multi<WaitArg>),
    /// The same as [`Decision::Wait`], but call [`OpCode::operate`] first if no
    /// other operation waits for the same fd and interest.
    #[cfg(kqueue)]
    #[doc(hidden)]
    TryInOrder(WaitArg),
    /// Blocking operation, needs to be spawned in another thread
    Blocking,
    /// The same as [`Decision::Blocking`], but it accesses the file system, and
    /// isn't performed any more if it is cancelled before.
    #[doc(hidden)]
    BlockingFile(FileJob),
    /// AIO operation, needs to be spawned to the kernel.
    #[cfg(aio)]
    Aio(AioArg),
}

impl Decision {
    fn blocking_file(access: FileAccess, always: bool) -> Self {
        Self::BlockingFile(FileJob { access, always })
    }

    pub(crate) fn blocking_read() -> Self {
        Self::blocking_file(FileAccess::Read, false)
    }

    pub(crate) fn blocking_write() -> Self {
        Self::blocking_file(FileAccess::Write, false)
    }

    #[cfg(freebsd)]
    pub(crate) fn blocking_send() -> Self {
        Self::blocking_file(FileAccess::Send, false)
    }

    /// For the operations which release something.
    pub(crate) fn blocking_close() -> Self {
        Self::blocking_file(FileAccess::Read, true)
    }
}

/// Perform an operation in the thread pool.
pub(super) fn operate_blocking(op: &mut RawOp<dyn crate::Carry>) -> io::Result<usize> {
    match op.carrier.operate() {
        Poll::Pending => unreachable!("this operation is not non-blocking"),
        Poll::Ready(res) => res,
    }
}

/// The same as [`operate_blocking`], unless the operation is given up already.
/// It may have waited for a while, and could for example truncate a file which
/// has been written since then.
fn operate_file(op: &mut RawOp<dyn crate::Carry>) -> io::Result<usize> {
    if op.is_cancelled() {
        return Err(io::Error::from_raw_os_error(libc::ECANCELED));
    }
    operate_blocking(op)
}

/// Meta of polling operations.
#[derive(Debug, Clone, Copy)]
pub struct WaitArg {
    /// The raw fd of the operation.
    pub fd: RawFd,
    /// The interest to be registered.
    pub interest: Interest,
    /// See `AsSocketState::socket_id`.
    #[cfg(kqueue)]
    pub(crate) owner: u64,
}

/// Abstraction of operations.
///
/// # Safety
///
/// If `pre_submit` returns `Decision::Wait`, `op_type` must also return
/// `Some(OpType::Fd)` with same fds as the `WaitArg`s. Similarly, if
/// `pre_submit` returns `Decision::Aio`, `op_type` must return
/// `Some(OpType::Aio)` with the correct `aiocb` pointer.
pub unsafe trait OpCode {
    /// Type that contains self-references and other needed info during the
    /// operation
    type Control: Default;

    cfg_select! {
        not(fusion) => {
            /// The fixed buffer whose pool must belong to the submitting
            /// proactor.
            fn fixed_buffer(&self) -> Option<&crate::FixedRef> {
                None
            }
        }
        _ => {}
    }

    /// Initialize the control
    ///
    /// # Safety
    ///
    /// Caller must guarantee that during the lifetime of `ctrl`, `Self` is
    /// unmoved and valid.
    unsafe fn init(&mut self, _: &mut Self::Control) {}

    /// Perform the operation before submit, and return [`Decision`] to
    /// indicate whether submitting the operation to polling is required.
    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision>;

    /// The same as [`OpCode::pre_submit`], but it is called before the
    /// operation is moved to its final address, and there is no control. If it
    /// completes here, there is no need to allocate for it.
    ///
    /// Returns [`None`] if it is not supported, and [`OpCode::pre_submit`] will
    /// be called later. Otherwise [`OpCode::pre_submit`] won't be called, and
    /// neither will [`OpCode::set_result`] if the operation has completed.
    ///
    /// The decision must not contain any pointer to the operation, so it can't
    /// be `Decision::Aio`.
    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        None
    }

    /// Get the operation type when an event is occurred.
    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        None
    }

    /// Perform the operation after received corresponding
    /// event. If this operation is blocking, the return value should be
    /// [`Poll::Ready`].
    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>>;

    /// Perform the operation after the driver has received an event. `error` is
    /// the error of the socket reported by it, or 0 if there is none. It is
    /// [`None`] if the event may be outdated.
    #[cfg(kqueue)]
    fn operate_event(
        &mut self,
        control: &mut Self::Control,
        error: Option<i32>,
    ) -> Poll<io::Result<usize>> {
        let _ = error;
        self.operate(control)
    }

    /// Whether there is more data to read from the socket, or more clients to
    /// accept, after [`OpCode::operate`] returns `len`, or [`None`] if it is
    /// unknown. `readable` is the count of bytes or clients reported by the
    /// event, which is a snapshot before the operation.
    #[cfg(kqueue)]
    fn sock_nonempty(&mut self, len: usize, readable: usize) -> Option<bool> {
        let _ = (len, readable);
        None
    }

    /// Set the result when it completes.
    /// The operation stores the result and is responsible to release it if
    /// the operation is cancelled.
    ///
    /// # Safety
    ///
    /// The params must be the result coming from this operation.
    unsafe fn set_result(
        &mut self,
        _: &mut Self::Control,
        _: &io::Result<usize>,
        _: &crate::Extra,
    ) {
    }
}

pub(crate) trait Carry {
    fn pre_submit(&mut self) -> io::Result<Decision>;
    fn op_type(&mut self) -> Option<OpType>;
    fn operate(&mut self) -> Poll<io::Result<usize>>;
    #[cfg(kqueue)]
    fn operate_event(&mut self, error: Option<i32>) -> Poll<io::Result<usize>>;
    #[cfg(kqueue)]
    fn sock_nonempty(&mut self, len: usize, readable: usize) -> Option<bool>;
    unsafe fn set_result(&mut self, _: &io::Result<usize>, _: &crate::Extra);
}

impl OpType {
    /// Create an [`OpType::Fd`] with one [`RawFd`].
    pub fn fd(fd: RawFd) -> Self {
        Self::Fd(Multi::from_buf([fd]))
    }

    /// Create an [`OpType::Fd`] with multiple [`RawFd`]s.
    pub fn multi_fd<I: IntoIterator<Item = RawFd>>(fds: I) -> Self {
        Self::Fd(Multi::from_iter(fds))
    }
}

impl<T: crate::OpCode> Carry for Carrier<T> {
    fn pre_submit(&mut self) -> io::Result<Decision> {
        let (op, control) = self.as_poll();
        op.pre_submit(control)
    }

    fn op_type(&mut self) -> Option<OpType> {
        let (op, control) = self.as_poll();
        op.op_type(control)
    }

    fn operate(&mut self) -> Poll<io::Result<usize>> {
        let (op, control) = self.as_poll();
        op.operate(control)
    }

    #[cfg(kqueue)]
    fn operate_event(&mut self, error: Option<i32>) -> Poll<io::Result<usize>> {
        let (op, control) = self.as_poll();
        op.operate_event(control, error)
    }

    #[cfg(kqueue)]
    fn sock_nonempty(&mut self, len: usize, readable: usize) -> Option<bool> {
        let (op, _) = self.as_poll();
        OpCode::sock_nonempty(op, len, readable)
    }

    unsafe fn set_result(&mut self, res: &io::Result<usize>, extra: &crate::Extra) {
        let (op, control) = self.as_poll();
        unsafe { OpCode::set_result(op, control, res, extra) }
    }
}

impl Decision {
    /// Decide to wait for the given fd with the given interest.
    pub fn wait_for(fd: RawFd, interest: Interest) -> Self {
        Self::Wait(Multi::from_buf([WaitArg {
            fd,
            interest,
            #[cfg(kqueue)]
            owner: 0,
        }]))
    }

    /// Set the id of the socket to wait for, see `AsSocketState::socket_id`.
    #[cfg(kqueue)]
    pub(crate) fn with_owner(mut self, id: u64) -> Self {
        if let Self::Wait(args) = &mut self
            && let [arg] = args.as_mut_slice()
        {
            arg.owner = id;
        }
        self
    }

    /// Decide to wait for many fds.
    pub fn wait_for_many<I: IntoIterator<Item = WaitArg>>(args: I) -> Self {
        Self::Wait(Multi::from_iter(args))
    }

    /// Decide to wait for the given fd to be readable.
    pub fn wait_readable(fd: RawFd) -> Self {
        Self::wait_for(fd, Interest::Readable)
    }

    /// Decide to wait for the given fd to be writable.
    pub fn wait_writable(fd: RawFd) -> Self {
        Self::wait_for(fd, Interest::Writable)
    }

    /// Decide to spawn an AIO operation. `submit` is a method like
    /// `aio_read`.
    #[cfg(aio)]
    pub fn aio(
        cb: &mut libc::aiocb,
        submit: unsafe extern "C" fn(*mut libc::aiocb) -> i32,
    ) -> Self {
        Self::Aio(AioArg {
            aiocbp: NonNull::from(cb),
            submit,
        })
    }
}

impl WaitArg {
    /// Create a new readable `WaitArg`.
    pub fn readable(fd: RawFd) -> Self {
        Self {
            fd,
            interest: Interest::Readable,
            #[cfg(kqueue)]
            owner: 0,
        }
    }

    /// Create a new writable `WaitArg`.
    pub fn writable(fd: RawFd) -> Self {
        Self {
            fd,
            interest: Interest::Writable,
            #[cfg(kqueue)]
            owner: 0,
        }
    }
}
