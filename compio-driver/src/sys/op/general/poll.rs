use rustix::{
    fs::{OFlags, fcntl_getfl},
    io::{pread, preadv, pwrite, pwritev, read, readv, write, writev},
};

use crate::{
    Decision, OpType, PollOpCode as OpCode,
    sys::{op::*, sys_slice::limit_slices},
};

unsafe impl<T: IoBufMut, S: AsFd> OpCode for ReadAt<T, S> {
    type Control = AioControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.init_mut(&self.fd, &mut self.buffer, self.offset);
    }

    fn pre_submit(&mut self, ctrl: &mut Self::Control) -> io::Result<Decision> {
        ctrl.decide_read()
    }

    fn op_type(&mut self, ctrl: &mut Self::Control) -> Option<crate::OpType> {
        ctrl.op_type()
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| {
            // SAFETY: The kernel only writes initialized bytes.
            pread(
                self.fd.as_fd(),
                unsafe { self.buffer.as_uninit() },
                self.offset,
            )
            .map(|(init, _)| init.len())
        })
    }
}

unsafe impl<T: IoVectoredBufMut, S: AsFd> OpCode for ReadVectoredAt<T, S> {
    type Control = AioControl<VectoredControl>;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.init_vec_mut(&self.fd, &mut self.buffer, self.offset);
    }

    fn pre_submit(&mut self, ctrl: &mut Self::Control) -> io::Result<Decision> {
        ctrl.decide_read()
    }

    fn op_type(&mut self, ctrl: &mut Self::Control) -> Option<crate::OpType> {
        ctrl.op_type()
    }

    fn operate(&mut self, ctrl: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| preadv(self.fd.as_fd(), ctrl.io_slices_mut(), self.offset))
    }
}

unsafe impl<T: IoBuf, S: AsFd> OpCode for WriteAt<T, S> {
    type Control = AioControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.init(&self.fd, &self.buffer, self.offset);
    }

    fn pre_submit(&mut self, ctrl: &mut Self::Control) -> io::Result<Decision> {
        ctrl.decide_write()
    }

    fn op_type(&mut self, ctrl: &mut Self::Control) -> Option<crate::OpType> {
        ctrl.op_type()
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| pwrite(self.fd.as_fd(), self.buffer.as_init(), self.offset))
    }
}

unsafe impl<T: IoVectoredBuf, S: AsFd> OpCode for WriteVectoredAt<T, S> {
    type Control = AioControl<VectoredControl>;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.init_vec(&self.fd, &self.buffer, self.offset);
    }

    fn pre_submit(&mut self, ctrl: &mut Self::Control) -> io::Result<Decision> {
        ctrl.decide_write()
    }

    fn op_type(&mut self, ctrl: &mut Self::Control) -> Option<crate::OpType> {
        ctrl.op_type()
    }

    fn operate(&mut self, ctrl: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| pwritev(self.fd.as_fd(), ctrl.io_slices(), self.offset))
    }
}

unsafe impl<T: IoBufMut, S: AsFd> OpCode for Read<T, S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        #[cfg(kqueue)]
        return decide_read(self.fd.as_fd(), self.wait, || {
            // SAFETY: The kernel only writes initialized bytes.
            Ok(read(self.fd.as_fd(), unsafe { self.buffer.as_uninit() }).map(|(init, _)| init.len())?)
        });
        #[cfg(not(kqueue))]
        Ok(Decision::wait_readable(self.fd.as_fd().as_raw_fd()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| {
            // SAFETY: The kernel only writes initialized bytes.
            read(self.fd.as_fd(), unsafe { self.buffer.as_uninit() }).map(|(init, _)| init.len())
        })
    }
}

unsafe impl<T: IoVectoredBufMut, S: AsFd> OpCode for ReadVectored<T, S> {
    type Control = VectoredControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.slices = limit_slices(self.buffer.sys_slices_mut());
    }

    #[cfg_attr(not(kqueue), allow(unused_variables))]
    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        #[cfg(kqueue)]
        return decide_read(self.fd.as_fd(), self.wait, || {
            Ok(readv(self.fd.as_fd(), control.io_slices_mut())?)
        });
        #[cfg(not(kqueue))]
        Ok(Decision::wait_readable(self.fd.as_fd().as_raw_fd()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| readv(self.fd.as_fd(), control.io_slices_mut()))
    }
}

#[cfg(kqueue)]
fn decide_read(
    fd: BorrowedFd<'_>,
    wait: ReadWait,
    read: impl FnMut() -> io::Result<usize>,
) -> io::Result<Decision> {
    match wait {
        ReadWait::Readable => Ok(Decision::wait_readable(fd.as_raw_fd())),
        ReadWait::Writable => Ok(Decision::wait_writable(fd.as_raw_fd())),
        ReadWait::None => decide(fd.as_raw_fd(), Interest::Readable, read),
    }
}

/// Try to write `len` bytes immediately, which usually succeeds.
///
/// It always waits first if the fd is blocking, such as an inherited stdout.
/// So does a large write, because it is likely to fill the pipe, and
/// the writer would fail once each time before waiting for the reader.
fn decide_write(
    fd: BorrowedFd<'_>,
    len: usize,
    write: impl FnMut() -> io::Result<usize>,
) -> io::Result<Decision> {
    const MAX_LEN: usize = 4096;

    if len <= MAX_LEN && fcntl_getfl(fd)?.contains(OFlags::NONBLOCK) {
        decide(fd.as_raw_fd(), Interest::Writable, write)
    } else {
        Ok(Decision::wait_writable(fd.as_raw_fd()))
    }
}

unsafe impl<T: IoBuf, S: AsFd> OpCode for Write<T, S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        let fd = self.fd.as_fd();
        decide_write(fd, self.buffer.buf_len(), || {
            Ok(write(fd, self.buffer.as_init())?)
        })
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| write(self.fd.as_fd(), self.buffer.as_init()))
    }
}

unsafe impl<T: IoVectoredBuf, S: AsFd> OpCode for WriteVectored<T, S> {
    type Control = VectoredControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.slices = limit_slices(self.buffer.sys_slices());
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        let fd = self.fd.as_fd();
        decide_write(fd, self.buffer.total_len(), || {
            Ok(writev(fd, control.io_slices())?)
        })
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        poll_io(|| writev(self.fd.as_fd(), control.io_slices()))
    }
}

unsafe impl<S: AsFd> OpCode for PollOnce<S> {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        Ok(Decision::wait_for(
            self.fd.as_fd().as_raw_fd(),
            self.interest,
        ))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(0))
    }
}

unsafe impl OpCode for Pipe {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        Ok(Decision::Blocking)
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}
