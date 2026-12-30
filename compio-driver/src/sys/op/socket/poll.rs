use std::time::Duration;

use Interest::*;
use rustix::net::sockopt::{socket_error, socket_linger};

use crate::{AsSocketState, PollOpCode as OpCode, op::*, sys::driver::*};

// The calls below don't wait for the network. They are much cheaper than sending
// them to the thread pool and being woken up, unless they may block.

unsafe impl OpCode for CreateSocket {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        self.call().map(Decision::Completed)
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}

unsafe impl<S: AsFd> OpCode for Bind<S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        // It creates a file for a Unix socket, which may block.
        if self.addr.is_unix() {
            return Ok(Decision::Blocking);
        }
        self.call().map(Decision::Completed)
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}

unsafe impl<S: AsFd> OpCode for Listen<S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        self.call().map(Decision::Completed)
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}

unsafe impl<S: AsFd> OpCode for ShutdownSocket<S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        self.call().map(Decision::Completed)
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}

unsafe impl OpCode for CloseSocket {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        // It may wait for the data to be sent if `SO_LINGER` is set, even if the
        // socket is non-blocking on some platforms.
        match socket_linger(&*self.fd) {
            Ok(None | Some(Duration::ZERO)) => self.call().map(Decision::Completed),
            _ => Ok(Decision::Blocking),
        }
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}

/// Whether a listener returns `ECONNABORTED` once after it is shut down. It is
/// also the error for a client which is gone.
const ABORTED_BY_SHUTDOWN: bool = cfg!(all(kqueue, not(apple)));

impl<S: AsFd> Accept<S> {
    /// Take the error of the listener. It would be taken for a client which is
    /// gone if a call returned it. That still happens if another thread shuts
    /// down the listener between them, because the kernel doesn't tell more.
    fn check_listener(&self) -> io::Result<()> {
        // Asking for it may be not permitted, which doesn't matter.
        if ABORTED_BY_SHUTDOWN && let Ok(Err(e)) = socket_error(&self.fd) {
            return Err(e.into());
        }
        Ok(())
    }

    fn poll_call(&mut self) -> Poll<io::Result<usize>> {
        match poll_io(|| self.call()) {
            // The kernel allocates the fd before it looks for a client, so it
            // fails even if there is none. macOS looks for a client first, and
            // drops it if this fails.
            Poll::Ready(Err(e))
                if cfg!(not(apple))
                    && matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
                    && !is_ready(self.fd.as_fd().as_raw_fd(), Readable) =>
            {
                Poll::Pending
            }
            res => res,
        }
    }
}

unsafe impl<S: AsSocketState> OpCode for Accept<S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        // There was no other client after the last one, so the call would
        // probably fail. The event reports a new client as well as a shutdown.
        if cfg!(kqueue) && self.fd.accept_poll_first() {
            return Ok(Decision::wait_readable(self.fd.as_fd().as_raw_fd()));
        }
        self.check_listener()?;
        Ok(match self.poll_call() {
            Poll::Ready(res) => Decision::Completed(res?),
            Poll::Pending => Decision::wait_readable(self.fd.as_fd().as_raw_fd()),
        })
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        self.check_listener()?;
        self.poll_call()
    }

    #[cfg(kqueue)]
    fn operate_event(
        &mut self,
        _: &mut Self::Control,
        error: Option<i32>,
    ) -> Poll<io::Result<usize>> {
        if !ABORTED_BY_SHUTDOWN {
            return self.poll_call();
        }
        match error {
            Some(0) => {}
            // Don't leave the error to the next accept.
            Some(e) => {
                self.check_listener()?;
                return Poll::Ready(Err(io::Error::from_raw_os_error(e)));
            }
            None => self.check_listener()?,
        }
        self.poll_call()
    }

    #[cfg(kqueue)]
    fn sock_nonempty(&mut self, _: usize, readable: usize) -> Option<bool> {
        // It is the number of clients, including the accepted one. The next
        // accept is still correct if it is outdated.
        Some(readable > 1)
    }
}

unsafe impl<S: AsFd> OpCode for Connect<S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        decide(self.fd.as_fd().as_raw_fd(), Writable, || self.call())
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        socket_error(&self.fd)??;
        Poll::Ready(Ok(0))
    }
}

/// Whether a receive should wait for an event first, because it is known to
/// fail. The event is reported immediately if there is new data.
///
/// With flags or an empty buffer, the call may succeed on an empty socket.
fn recv_waits_first(fd: &impl AsSocketState, flags: RecvFlags, capacity: usize) -> bool {
    flags.is_empty() && capacity > 0 && fd.recv_poll_first()
}

/// Try the operation before it is moved to its final address, with a control on
/// the stack. The control may point to the operation, so it is not kept. The
/// operation gets a new one if it has to wait.
#[cfg(kqueue)]
fn try_on_stack<O: OpCode>(op: &mut O) -> Option<io::Result<Decision>> {
    let mut control = O::Control::default();
    // SAFETY: The operation is borrowed until the control is dropped.
    unsafe { op.init(&mut control) };
    Some(op.pre_submit(&mut control))
}

/// The id of the socket to wait for. With flags, the socket may have data even
/// if there is nothing to receive, such as `MSG_OOB`, so it should be always
/// registered again.
#[cfg(kqueue)]
fn recv_owner(fd: &impl AsSocketState, flags: RecvFlags) -> u64 {
    if flags.is_empty() { fd.socket_id() } else { 0 }
}

/// Whether there is more data after receiving `len` bytes, when the kernel
/// reported `readable` bytes before.
#[cfg(kqueue)]
fn recv_nonempty(flags: RecvFlags, capacity: usize, len: usize, readable: usize) -> Option<bool> {
    // The data may be still there with flags, such as `MSG_PEEK`.
    if !flags.is_empty() {
        return None;
    }
    // More data may come after the event, so `readable` alone doesn't prove
    // that the socket is empty, but a short read does. `readable` is for
    // datagrams, which are always short.
    Some(len == capacity || len < readable)
}

unsafe impl<T: IoBufMut, S: AsSocketState> OpCode for Recv<T, S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        let fd = self.fd.as_fd().as_raw_fd();
        let decision = if recv_waits_first(&self.fd, self.flags, self.buffer.buf_capacity()) {
            Decision::wait_for(fd, Readable)
        } else {
            decide(fd, Readable, || self.call())?
        };
        #[cfg(kqueue)]
        let decision = decision.with_owner(recv_owner(&self.fd, self.flags));
        Ok(decision)
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        // There may be data already, especially after a full receive.
        Some(self.pre_submit(&mut ()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call())
    }

    #[cfg(kqueue)]
    fn sock_nonempty(&mut self, len: usize, readable: usize) -> Option<bool> {
        recv_nonempty(self.flags, self.buffer.buf_capacity(), len, readable)
    }

    unsafe fn set_result(
        &mut self,
        _: &mut Self::Control,
        _: &io::Result<usize>,
        extra: &crate::Extra,
    ) {
        // A cancelled op reports the socket as empty, but there may be normal
        // data while it waits for something else, such as `MSG_OOB`.
        if self.flags.is_empty() {
            self.fd.set_recv(extra);
        }
    }
}

/// Whether a send of `len` bytes tells if the socket is full, and should wait
/// for an event first if it is.
///
/// An empty send succeeds on a full socket, and out-of-band data may be sent
/// beyond the limit of the buffer. It is only used with kqueue, because a failed
/// send is expensive on some BSDs: FreeBSD 15 copies the data before checking
/// the space of a Unix stream socket.
fn tracks_full(flags: SendFlags, len: usize) -> bool {
    cfg!(kqueue) && len > 0 && !flags.contains(SendFlags::OOB)
}

/// Remember whether the socket is full. A short send proves that it was.
fn update_full(fd: &impl AsSocketState, flags: SendFlags, len: usize, res: &io::Result<usize>) {
    if let Ok(sent) = res
        && tracks_full(flags, len)
    {
        fd.set_send_full(*sent < len);
    }
}

impl<T: IoBuf, S: AsSocketState> Send<T, S> {
    fn send(&mut self) -> io::Result<usize> {
        let res = self.call();
        update_full(&self.fd, self.flags, self.buffer.buf_len(), &res);
        res
    }
}

impl<T: IoVectoredBuf, S: AsSocketState> SendVectored<T, S> {
    fn send(&mut self, control: &mut SendVectoredControl) -> io::Result<usize> {
        let res = self.call(control);
        // There may be more buffers than one call accepts.
        let len = control.slices.iter().map(SysSlice::len).sum();
        update_full(&self.fd, self.flags, len, &res);
        res
    }
}

unsafe impl<T: IoBuf, S: AsSocketState> OpCode for Send<T, S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        let fd = self.fd.as_fd().as_raw_fd();
        // Don't try if it is known to fail. The event is reported immediately if
        // there is space now.
        if tracks_full(self.flags, self.buffer.buf_len()) && self.fd.send_poll_first() {
            return Ok(Decision::wait_for(fd, Writable));
        }
        decide(fd, Writable, || self.send())
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        // A send usually completes immediately.
        Some(self.pre_submit(&mut ()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.send())
    }
}

impl<S: AsFd> RecvFromHeader<S> {
    pub fn fd(&self) -> RawFd {
        self.fd.as_fd().as_raw_fd()
    }
}

impl<T: IoVectoredBufMut, S: AsSocketState> RecvVectored<T, S> {
    /// Wait without a try if the socket is known to be empty.
    fn wait_first(&mut self) -> Option<Decision> {
        if !recv_waits_first(&self.fd, self.flags, self.buffer.total_capacity()) {
            return None;
        }
        let decision = Decision::wait_for(self.fd.as_fd().as_raw_fd(), Readable);
        #[cfg(kqueue)]
        let decision = decision.with_owner(recv_owner(&self.fd, self.flags));
        Some(decision)
    }
}

unsafe impl<T: IoVectoredBufMut, S: AsSocketState> OpCode for RecvVectored<T, S> {
    type Control = RecvVectoredControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        self.init_control(ctrl)
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        if let Some(decision) = self.wait_first() {
            return Ok(decision);
        }
        let fd = self.fd.as_fd().as_raw_fd();
        let decision = decide(fd, Readable, || self.call(control))?;
        #[cfg(kqueue)]
        let decision = decision.with_owner(recv_owner(&self.fd, self.flags));
        Ok(decision)
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        // There is no need for a control to wait.
        match self.wait_first() {
            Some(decision) => Some(Ok(decision)),
            None => try_on_stack(self),
        }
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call(control))
    }

    #[cfg(kqueue)]
    fn sock_nonempty(&mut self, len: usize, readable: usize) -> Option<bool> {
        // There may be more buffers than one call accepts, see `limit_slices`.
        // SAFETY: No byte is accessed or modified.
        let capacity = unsafe { self.buffer.iter_uninit_slice() }
            .map(|slice| slice.len())
            .filter(|len| *len > 0)
            .take(crate::sys::sys_slice::MAX_IOV)
            .sum();
        recv_nonempty(self.flags, capacity, len, readable)
    }

    unsafe fn set_result(
        &mut self,
        _: &mut Self::Control,
        _: &io::Result<usize>,
        extra: &crate::Extra,
    ) {
        // A cancelled op reports the socket as empty, but there may be normal
        // data while it waits for something else, such as `MSG_OOB`.
        if self.flags.is_empty() {
            self.fd.set_recv(extra);
        }
    }
}

impl<T: IoVectoredBuf, S: AsSocketState> SendVectored<T, S> {
    /// Wait without a try if the socket is known to be full.
    fn wait_first(&self) -> Option<Decision> {
        (tracks_full(self.flags, self.buffer.total_len()) && self.fd.send_poll_first())
            .then(|| Decision::wait_for(self.fd.as_fd().as_raw_fd(), Writable))
    }
}

unsafe impl<T: IoVectoredBuf, S: AsSocketState> OpCode for SendVectored<T, S> {
    type Control = SendVectoredControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        self.init_control(ctrl)
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        if let Some(decision) = self.wait_first() {
            return Ok(decision);
        }
        let fd = self.fd.as_fd().as_raw_fd();
        decide(fd, Writable, || self.send(control))
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        // There is no need for a control to wait.
        match self.wait_first() {
            Some(decision) => Some(Ok(decision)),
            None => try_on_stack(self),
        }
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.send(control))
    }
}

unsafe impl<T: IoBufMut, S: AsFd> OpCode for RecvFrom<T, S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        decide(self.header.fd(), Readable, || self.call())
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        // There may be more datagrams already.
        Some(self.pre_submit(&mut ()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.header.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call())
    }
}

unsafe impl<T: IoVectoredBufMut, S: AsFd> OpCode for RecvFromVectored<T, S> {
    type Control = RecvMsgControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.slices = self.buffer.sys_slices_mut();
        ctrl.msg.msg_name = &raw mut self.header.addr as _;
        ctrl.msg.msg_namelen = self.header.addr.size_of() as _;
        ctrl.msg.msg_iov = ctrl.slices.as_mut_ptr() as _;
        ctrl.msg.msg_iovlen = ctrl.slices.len() as _;
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        decide(self.header.fd(), Readable, || self.call(control))
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        try_on_stack(self)
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.header.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call(control))
    }
}

unsafe impl<T: IoBuf, S: AsFd> OpCode for SendTo<T, S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        decide(self.header.fd.as_fd().as_raw_fd(), Writable, || self.call())
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        Some(self.pre_submit(&mut ()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.header.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call())
    }
}

unsafe impl<T: IoVectoredBuf, S: AsFd> OpCode for SendToVectored<T, S> {
    type Control = SendMsgControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.slices = self.buffer.sys_slices();
        ctrl.msg.msg_name = self.header.addr.as_ptr() as _;
        ctrl.msg.msg_namelen = self.header.addr.len() as _;
        ctrl.msg.msg_iov = ctrl.slices.as_ptr() as _;
        ctrl.msg.msg_iovlen = ctrl.slices.len() as _;
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        decide(self.header.fd.as_fd().as_raw_fd(), Writable, || {
            self.call(control)
        })
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        try_on_stack(self)
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.header.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call(control))
    }
}

unsafe impl<T: IoVectoredBufMut, C: IoBufMut, S: AsFd> OpCode for RecvMsg<T, C, S> {
    type Control = RecvMsgControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        self.init_control(ctrl)
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        decide(self.header.fd(), Readable, || self.call(control))
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        try_on_stack(self)
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.header.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call(control))
    }

    unsafe fn set_result(
        &mut self,
        control: &mut Self::Control,
        _: &io::Result<usize>,
        _: &crate::Extra,
    ) {
        self.update_control(control);
    }
}

unsafe impl<T: IoVectoredBuf, C: IoBuf, S: AsFd> OpCode for SendMsg<T, C, S> {
    type Control = SendMsgControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        self.init_control(ctrl)
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        decide(self.fd.as_fd().as_raw_fd(), Writable, || self.call(control))
    }

    #[cfg(kqueue)]
    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        try_on_stack(self)
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| self.call(control))
    }
}
