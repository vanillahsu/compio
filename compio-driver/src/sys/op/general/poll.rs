use rustix::{
    fs::{FileType, OFlags, fcntl_getfl, fstat},
    io::{Errno, pread, preadv, pwrite, pwritev, read, readv, write, writev},
    net::{SocketType, sockopt::socket_type},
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
            Ok(read(self.fd.as_fd(), unsafe { self.buffer.as_uninit() })
                .map(|(init, _)| init.len())?)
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

/// The files whose writes may wait for a reader.
///
/// Terminals are not included. The space reported for them is not reliable, for
/// example it is always 0 for the master of a pseudoterminal on macOS.
#[derive(Debug, Clone, Copy)]
enum Stream {
    Pipe,
    Socket,
}

impl Stream {
    /// Returns [`None`] if a write to the fd doesn't wait for a reader, or if
    /// it can't be split.
    fn of_blocking(fd: BorrowedFd<'_>) -> io::Result<Option<Self>> {
        if fcntl_getfl(fd)?.contains(OFlags::NONBLOCK) {
            return Ok(None);
        }
        Ok(BlockingFile::of(fd)?.stream())
    }

    /// The number of bytes that can be written now without waiting. The caller
    /// wants to write `len` bytes.
    fn space(self, fd: BorrowedFd<'_>, len: usize) -> usize {
        #[cfg(not(kqueue))]
        let _ = len;
        #[cfg(kqueue)]
        {
            let ask = match self {
                // It's cheaper to only ask whether a pipe is writable, which is
                // enough for `PIPE_BUF` bytes. macOS reports the maximum size
                // of a pipe, but may fail to allocate it.
                Self::Pipe => cfg!(freebsd) && len > libc::PIPE_BUF,
                Self::Socket => true,
            };
            if ask && let Ok(space) = crate::sys::write_space(fd) {
                return match self {
                    Self::Pipe => space,
                    // Each write also takes some space for its metadata, so ask
                    // again after this.
                    Self::Socket => space.min(MAX_CHUNK),
                };
            }
        }
        if !is_ready(fd.as_raw_fd(), Interest::Writable) {
            return 0;
        }
        match self {
            // It is not writable with less space.
            Self::Pipe => libc::PIPE_BUF as _,
            // The threshold is unknown, but it is larger than this by default.
            Self::Socket => 512,
        }
    }

    /// Write until there is no more space.
    ///
    /// The fd can't be set to non-blocking, because it may be shared with other
    /// processes, such as an inherited stdout. A blocking write of more data
    /// than the space would block the driver until the reader takes all of
    /// them.
    fn write(self, fd: BorrowedFd<'_>, data: &[u8]) -> Result<usize, Errno> {
        let mut written = 0;
        let mut space = 0;
        while written < data.len() {
            if space == 0 {
                space = self.space(fd, data.len() - written);
            }
            let len = (data.len() - written).min(space).min(MAX_CHUNK);
            if len == 0 {
                break;
            }
            match write(fd, &data[written..written + len]) {
                Ok(len) => {
                    written += len;
                    space -= len;
                    // FreeBSD shrinks an almost empty pipe in `write()` if the
                    // system is short of pipe memory. It isn't almost empty
                    // after the first chunk.
                    if cfg!(freebsd)
                        && written == len
                        && written < data.len()
                        && matches!(self, Self::Pipe)
                        && !is_ready(fd.as_raw_fd(), Interest::Writable)
                    {
                        break;
                    }
                }
                Err(e) if written == 0 => return Err(e),
                // The next write will find it out.
                Err(_) => break,
            }
        }
        if written == 0 {
            return Err(Errno::WOULDBLOCK);
        }
        Ok(written)
    }
}

/// The kind of a blocking fd to write to.
#[derive(Debug, Clone, Copy)]
enum BlockingFile {
    Stream(Stream),
    /// A regular file. It is always writable.
    Regular,
    Other,
}

impl BlockingFile {
    fn of(fd: BorrowedFd<'_>) -> io::Result<Self> {
        let stat = fstat(fd)?;
        Ok(match FileType::from_raw_mode(stat.st_mode as _) {
            // Named pipes are sockets internally on macOS, and are writable
            // with any space. Only the anonymous ones have no device.
            #[cfg(target_vendor = "apple")]
            FileType::Fifo if stat.st_dev != 0 => Self::Stream(Stream::Socket),
            FileType::Fifo => Self::Stream(Stream::Pipe),
            FileType::Socket if socket_type(fd)? == SocketType::STREAM => {
                Self::Stream(Stream::Socket)
            }
            FileType::RegularFile => Self::Regular,
            _ => Self::Other,
        })
    }

    fn stream(self) -> Option<Stream> {
        match self {
            Self::Stream(stream) => Some(stream),
            Self::Regular | Self::Other => None,
        }
    }
}

/// FreeBSD lets the reader copy from the writer directly if there are at least
/// 8192 bytes, and the writer waits even if the pipe is empty.
const MAX_CHUNK: usize = 4096;

/// The number of bytes to write to a blocking stream for one event, or a fast
/// reader could keep the driver busy.
const MAX_STREAM_WRITE: usize = 65536;

/// Try to write `len` bytes immediately, which usually succeeds.
///
/// A large write waits first, because it is likely to fill the pipe, and the
/// writer would fail once each time before waiting for the reader.
///
/// If the fd is a blocking [`Stream`] or a regular file, such as an inherited
/// stdout, it is only tried after the writes submitted earlier. It always waits
/// for other blocking fds. `file` is set if it is found out here.
fn decide_write(
    fd: BorrowedFd<'_>,
    len: usize,
    file: &mut Option<BlockingFile>,
    write: impl FnMut() -> io::Result<usize>,
) -> io::Result<Decision> {
    const MAX_LEN: usize = 4096;

    if len <= MAX_LEN {
        if fcntl_getfl(fd)?.contains(OFlags::NONBLOCK) {
            return decide(fd.as_raw_fd(), Interest::Writable, write);
        }
        #[cfg(kqueue)]
        if len > 0 {
            let kind = *file.insert(BlockingFile::of(fd)?);
            if !matches!(kind, BlockingFile::Other) {
                return Ok(Decision::TryInOrder(crate::WaitArg::writable(
                    fd.as_raw_fd(),
                )));
            }
        }
    }
    #[cfg(not(kqueue))]
    let _ = file;
    Ok(Decision::wait_writable(fd.as_raw_fd()))
}

/// Write to the fd, which is a blocking stream if `stream` is not [`None`].
fn write_buf(fd: BorrowedFd<'_>, stream: Option<Stream>, data: &[u8]) -> io::Result<usize> {
    Ok(match stream {
        Some(stream) if !data.is_empty() => {
            stream.write(fd, &data[..data.len().min(MAX_STREAM_WRITE)])
        }
        _ => write(fd, data),
    }?)
}

/// The vectored version of [`write_buf`].
fn write_slices(
    fd: BorrowedFd<'_>,
    stream: Option<Stream>,
    slices: &[io::IoSlice<'_>],
) -> io::Result<usize> {
    Ok(match stream {
        Some(stream) if slices.iter().any(|s| !s.is_empty()) => {
            let mut data = Vec::new();
            for slice in slices {
                let len = slice.len().min(MAX_STREAM_WRITE - data.len());
                data.extend_from_slice(&slice[..len]);
            }
            stream.write(fd, &data)
        }
        _ => writev(fd, slices),
    }?)
}

/// Control of [`Write`].
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct WriteControl {
    /// The kind of the blocking fd if it is known already.
    file: Option<BlockingFile>,
}

unsafe impl<T: IoBuf, S: AsFd> OpCode for Write<T, S> {
    type Control = WriteControl;

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        let fd = self.fd.as_fd();
        decide_write(fd, self.buffer.buf_len(), &mut control.file, || {
            write_buf(fd, None, self.buffer.as_init())
        })
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        let fd = self.fd.as_fd();
        let stream = match control.file {
            Some(file) => file.stream(),
            None => Stream::of_blocking(fd)?,
        };
        poll_io(|| write_buf(fd, stream, self.buffer.as_init()))
    }
}

unsafe impl<T: IoVectoredBuf, S: AsFd> OpCode for WriteVectored<T, S> {
    type Control = VectoredControl;

    unsafe fn init(&mut self, ctrl: &mut Self::Control) {
        ctrl.slices = limit_slices(self.buffer.sys_slices());
    }

    fn pre_submit(&mut self, control: &mut Self::Control) -> io::Result<Decision> {
        let fd = self.fd.as_fd();
        decide_write(fd, self.buffer.total_len(), &mut None, || {
            write_slices(fd, None, control.io_slices())
        })
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_fd().as_raw_fd()))
    }

    fn operate(&mut self, control: &mut Self::Control) -> Poll<io::Result<usize>> {
        let fd = self.fd.as_fd();
        let stream = Stream::of_blocking(fd)?;
        poll_io(|| write_slices(fd, stream, control.io_slices()))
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
        // It never blocks.
        self.call().map(Decision::Completed)
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(self.call())
    }
}
