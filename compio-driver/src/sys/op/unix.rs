//! OpCodes shared by both iour & polling driver

use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use rustix::fs::*;

use crate::op::*;

/// Open or create a file with flags and mode.
pub struct OpenFile<S: AsFd> {
    pub(crate) dirfd: S,
    pub(crate) path: CString,
    pub(crate) flags: OFlags,
    pub(crate) mode: Mode,
    pub(crate) opened_fd: Option<OwnedFd>,
}

impl<S: AsFd> OpenFile<S> {
    /// Create [`OpenFile`].
    pub fn new(dirfd: S, path: CString, flags: OFlags, mode: Mode) -> Self {
        Self {
            dirfd,
            path,
            flags,
            mode,
            opened_fd: None,
        }
    }

    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        let fd = openat(
            self.dirfd.as_fd(),
            &self.path,
            self.flags | OFlags::CLOEXEC,
            self.mode,
        )?;
        let raw_fd = fd.as_raw_fd();
        self.opened_fd = Some(fd);
        Ok(raw_fd as _)
    }
}

impl<S: AsFd> IntoInner for OpenFile<S> {
    type Inner = OwnedFd;

    fn into_inner(self) -> Self::Inner {
        self.opened_fd.expect("file not opened")
    }
}

/// Returns an error if nobody waits for the operation any more.
fn check_abandoned(abandoned: &AtomicBool) -> io::Result<()> {
    if abandoned.load(Ordering::Acquire) {
        return Err(io::Error::from_raw_os_error(libc::ECANCELED));
    }
    Ok(())
}

/// Open a file, and read all of it if it is a regular file of at most `max_len`
/// bytes. If it isn't, the opened file is returned instead.
///
/// It always runs in the thread pool. It stops before the next step after
/// `abandoned` is set.
pub struct ReadFile<S: AsFd> {
    pub(crate) dirfd: S,
    pub(crate) path: CString,
    pub(crate) max_len: usize,
    pub(crate) abandoned: Arc<AtomicBool>,
    pub(crate) buffer: Vec<u8>,
    pub(crate) file: Option<OwnedFd>,
}

impl<S: AsFd> ReadFile<S> {
    /// Create [`ReadFile`].
    pub fn new(dirfd: S, path: CString, max_len: usize, abandoned: Arc<AtomicBool>) -> Self {
        Self {
            dirfd,
            path,
            max_len,
            abandoned,
            buffer: Vec::new(),
            file: None,
        }
    }

    pub(crate) fn call(&mut self) -> io::Result<usize> {
        check_abandoned(&self.abandoned)?;
        let flags = OFlags::RDONLY | OFlags::CLOEXEC;
        let fd = openat(self.dirfd.as_fd(), &self.path, flags, Mode::empty())?;
        let len = match rustix::fs::fstat(&fd) {
            Ok(s) if FileType::from_raw_mode(s.st_mode as _).is_file() => s.st_size as u64,
            // It may block, for example a named pipe.
            _ => {
                self.file = Some(fd);
                return Ok(0);
            }
        };
        // Read a file of the expected size at once.
        self.buffer
            .try_reserve_exact(usize::try_from(len).unwrap_or(0))?;
        if len <= self.max_len as u64 {
            check_abandoned(&self.abandoned)?;
            if self.read_to_end(&fd)? {
                return Ok(self.buffer.len());
            }
            self.buffer.clear();
        }
        self.file = Some(fd);
        Ok(0)
    }

    /// Returns `false` if there are more than `max_len` bytes.
    fn read_to_end(&mut self, fd: &OwnedFd) -> io::Result<bool> {
        use rustix::{
            buffer::spare_capacity,
            io::{read, retry_on_intr},
        };

        while self.buffer.len() <= self.max_len {
            let len = if self.buffer.len() == self.buffer.capacity() {
                // The buffer may fit exactly. Look for more data before growing
                // it. The size may also be wrong, for example it is 0 for the
                // files in `/proc`.
                let mut probe = [0; 32];
                let len = retry_on_intr(|| read(fd, &mut probe))?;
                if len > 0 {
                    self.buffer.try_reserve(8192)?;
                    self.buffer.extend_from_slice(&probe[..len]);
                }
                len
            } else {
                retry_on_intr(|| read(fd, spare_capacity(&mut self.buffer)))?
            };
            if len == 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl<S: AsFd> IntoInner for ReadFile<S> {
    /// The data, or an empty buffer and the file if it is not read. The buffer
    /// has the capacity for the whole file if the size is known.
    type Inner = (Vec<u8>, Option<OwnedFd>);

    fn into_inner(self) -> Self::Inner {
        (self.buffer, self.file)
    }
}

/// Create or truncate a file, and write the buffer to it if it is a regular
/// file and the buffer has at most `max_len` bytes. If it isn't, the opened
/// file is returned instead.
///
/// It always runs in the thread pool. It stops before the next step after
/// `abandoned` is set.
pub struct WriteFile<T: IoBuf, S: AsFd> {
    pub(crate) dirfd: S,
    pub(crate) path: CString,
    pub(crate) mode: Mode,
    pub(crate) buffer: T,
    pub(crate) max_len: usize,
    pub(crate) abandoned: Arc<AtomicBool>,
    pub(crate) file: Option<OwnedFd>,
}

impl<T: IoBuf, S: AsFd> WriteFile<T, S> {
    /// Create [`WriteFile`].
    pub fn new(
        dirfd: S,
        path: CString,
        mode: Mode,
        buffer: T,
        max_len: usize,
        abandoned: Arc<AtomicBool>,
    ) -> Self {
        Self {
            dirfd,
            path,
            mode,
            buffer,
            max_len,
            abandoned,
            file: None,
        }
    }

    pub(crate) fn call(&mut self) -> io::Result<usize> {
        use std::os::unix::fs::FileExt;

        check_abandoned(&self.abandoned)?;
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC;
        let fd = openat(self.dirfd.as_fd(), &self.path, flags, self.mode)?;
        let file = std::fs::File::from(fd);
        let data = self.buffer.as_init();
        // Other files may block, for example a named pipe.
        if data.len() <= self.max_len && file.metadata().is_ok_and(|metadata| metadata.is_file()) {
            check_abandoned(&self.abandoned)?;
            file.write_all_at(data, 0)?;
            return Ok(data.len());
        }
        self.file = Some(file.into());
        Ok(0)
    }
}

impl<T: IoBuf, S: AsFd> IntoInner for WriteFile<T, S> {
    /// The buffer, and the file if it is not written.
    type Inner = (T, Option<OwnedFd>);

    fn into_inner(self) -> Self::Inner {
        (self.buffer, self.file)
    }
}

impl CloseFile {
    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        self.started = true;
        unsafe { ManuallyDrop::drop(&mut self.fd) };
        Ok(0)
    }
}

/// Truncates or extends the underlying file, updating the size of file `S` to
/// `size`.
#[derive(Debug)]
pub struct TruncateFile<S: AsFd> {
    pub(crate) fd: S,
    pub(crate) size: u64,
}

impl<S: AsFd> TruncateFile<S> {
    /// Create [`TruncateFile`].
    pub fn new(fd: S, size: u64) -> Self {
        Self { fd, size }
    }

    pub(crate) fn call(&self) -> io::Result<usize> {
        ftruncate(self.fd.as_fd(), self.size)?;
        Ok(0)
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct VectoredControl {
    pub(crate) slices: Vec<SysSlice>,
}

/// Read a file at specified position into vectored buffer.
pub struct ReadVectoredAt<T: IoVectoredBufMut, S> {
    pub(crate) fd: S,
    pub(crate) offset: u64,
    pub(crate) buffer: T,
}

impl<T: IoVectoredBufMut, S> ReadVectoredAt<T, S> {
    /// Create [`ReadVectoredAt`].
    pub fn new(fd: S, offset: u64, buffer: T) -> Self {
        Self { fd, offset, buffer }
    }
}

impl<T: IoVectoredBufMut, S> IntoInner for ReadVectoredAt<T, S> {
    type Inner = T;

    fn into_inner(self) -> Self::Inner {
        self.buffer
    }
}

/// Write a file at specified position from vectored buffer.
pub struct WriteVectoredAt<T: IoVectoredBuf, S> {
    pub(crate) fd: S,
    pub(crate) offset: u64,
    pub(crate) buffer: T,
}

impl<T: IoVectoredBuf, S> WriteVectoredAt<T, S> {
    /// Create [`WriteVectoredAt`].
    pub fn new(fd: S, offset: u64, buffer: T) -> Self {
        Self { fd, offset, buffer }
    }
}

impl<T: IoVectoredBuf, S> IntoInner for WriteVectoredAt<T, S> {
    type Inner = T;

    fn into_inner(self) -> Self::Inner {
        self.buffer
    }
}

/// Receive a file into vectored buffer.
pub struct ReadVectored<T: IoVectoredBufMut, S> {
    pub(crate) fd: S,
    pub(crate) buffer: T,
    #[cfg(kqueue)]
    pub(crate) wait: ReadWait,
}

impl<T: IoVectoredBufMut, S> ReadVectored<T, S> {
    /// Create [`ReadVectored`].
    pub fn new(fd: S, buffer: T) -> Self {
        Self {
            fd,
            buffer,
            #[cfg(kqueue)]
            wait: ReadWait::Readable,
        }
    }

    /// Set the way to wait for the file, see [`ReadWait`].
    #[cfg(kqueue)]
    pub fn with_wait(mut self, wait: ReadWait) -> Self {
        self.wait = wait;
        self
    }
}

impl<T: IoVectoredBufMut, S> IntoInner for ReadVectored<T, S> {
    type Inner = T;

    fn into_inner(self) -> Self::Inner {
        self.buffer
    }
}

/// Send to a file from vectored buffer.
pub struct WriteVectored<T: IoVectoredBuf, S> {
    pub(crate) fd: S,
    pub(crate) buffer: T,
}

impl<T: IoVectoredBuf, S> WriteVectored<T, S> {
    /// Create [`WriteVectored`].
    pub fn new(fd: S, buffer: T) -> Self {
        Self { fd, buffer }
    }
}

impl<T: IoVectoredBuf, S> IntoInner for WriteVectored<T, S> {
    type Inner = T;

    fn into_inner(self) -> Self::Inner {
        self.buffer
    }
}

/// Remove file or directory.
pub struct Unlink<S: AsFd> {
    pub(crate) dirfd: S,
    pub(crate) path: CString,
    pub(crate) dir: bool,
}

impl<S: AsFd> Unlink<S> {
    /// Create [`Unlink`].
    pub fn new(dirfd: S, path: CString, dir: bool) -> Self {
        Self { dirfd, path, dir }
    }

    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        let flags = if self.dir {
            AtFlags::REMOVEDIR
        } else {
            AtFlags::empty()
        };

        unlinkat(self.dirfd.as_fd(), &self.path, flags)?;

        Ok(0)
    }
}

/// Create a directory.
pub struct CreateDir<S: AsFd> {
    pub(crate) dirfd: S,
    pub(crate) path: CString,
    pub(crate) mode: Mode,
}

impl<S: AsFd> CreateDir<S> {
    /// Create [`CreateDir`].
    pub fn new(dirfd: S, path: CString, mode: Mode) -> Self {
        Self { dirfd, path, mode }
    }

    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        mkdirat(self.dirfd.as_fd(), &self.path, self.mode)?;

        Ok(0)
    }
}

/// Create a directory and all of its missing parents. It succeeds if the
/// directory exists already.
///
/// It always runs in the thread pool. It stops before the next step after
/// `abandoned` is set.
pub struct CreateDirAll<S: AsFd> {
    pub(crate) dirfd: S,
    pub(crate) path: CString,
    pub(crate) mode: Mode,
    pub(crate) abandoned: Arc<AtomicBool>,
}

impl<S: AsFd> CreateDirAll<S> {
    /// Create [`CreateDirAll`].
    pub fn new(dirfd: S, path: CString, mode: Mode, abandoned: Arc<AtomicBool>) -> Self {
        Self {
            dirfd,
            path,
            mode,
            abandoned,
        }
    }

    pub(crate) fn call(&mut self) -> io::Result<usize> {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        // The missing directories, the innermost one first.
        let mut missing = vec![];
        let mut path = Path::new(OsStr::from_bytes(self.path.as_bytes()));
        while path != Path::new("") {
            match self.create(path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                res => {
                    res?;
                    break;
                }
            }
            missing.push(path);
            path = path
                .parent()
                .ok_or_else(|| io::Error::other("failed to create whole tree"))?;
        }
        for path in missing.into_iter().rev() {
            self.create(path)?;
        }
        Ok(0)
    }

    /// Create one directory if it doesn't exist.
    fn create(&self, path: &Path) -> io::Result<()> {
        use std::os::unix::ffi::OsStrExt;

        check_abandoned(&self.abandoned)?;
        let path = path.as_os_str().as_bytes();
        match mkdirat(self.dirfd.as_fd(), path, self.mode) {
            Ok(()) => Ok(()),
            Err(e) if e == rustix::io::Errno::NOENT => Err(e.into()),
            Err(e) => match statat(self.dirfd.as_fd(), path, AtFlags::empty()) {
                Ok(s) if FileType::from_raw_mode(s.st_mode as _).is_dir() => Ok(()),
                _ => Err(e.into()),
            },
        }
    }
}

/// Rename a file or directory.
pub struct Rename<S1: AsFd, S2: AsFd> {
    pub(crate) old_dirfd: S1,
    pub(crate) old_path: CString,
    pub(crate) new_dirfd: S2,
    pub(crate) new_path: CString,
}

impl<S1: AsFd, S2: AsFd> Rename<S1, S2> {
    /// Create [`Rename`].
    pub fn new(old_dirfd: S1, old_path: CString, new_dirfd: S2, new_path: CString) -> Self {
        Self {
            old_dirfd,
            old_path,
            new_dirfd,
            new_path,
        }
    }

    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        renameat(
            self.old_dirfd.as_fd(),
            &self.old_path,
            self.new_dirfd.as_fd(),
            &self.new_path,
        )?;

        Ok(0)
    }
}

/// Create a symlink.
pub struct Symlink<S: AsFd> {
    pub(crate) source: CString,
    pub(crate) dirfd: S,
    pub(crate) target: CString,
}

impl<S: AsFd> Symlink<S> {
    /// Create [`Symlink`]. `target` is a symlink to `source`.
    pub fn new(source: CString, dirfd: S, target: CString) -> Self {
        Self {
            source,
            dirfd,
            target,
        }
    }

    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        symlinkat(&self.source, self.dirfd.as_fd(), &self.target)?;

        Ok(0)
    }
}

/// Create a hard link.
pub struct HardLink<S1: AsFd, S2: AsFd> {
    pub(crate) source_dirfd: S1,
    pub(crate) source: CString,
    pub(crate) target_dirfd: S2,
    pub(crate) target: CString,
}

impl<S1: AsFd, S2: AsFd> HardLink<S1, S2> {
    /// Create [`HardLink`]. `target` is a hard link to `source`.
    pub fn new(source_dirfd: S1, source: CString, target_dirfd: S2, target: CString) -> Self {
        Self {
            source_dirfd,
            source,
            target_dirfd,
            target,
        }
    }

    pub(crate) fn call(&mut self, _: &mut ()) -> io::Result<usize> {
        linkat(
            self.source_dirfd.as_fd(),
            &self.source,
            self.target_dirfd.as_fd(),
            &self.target,
            AtFlags::empty(),
        )?;
        Ok(0)
    }
}

/// Send a part of a file to a connected stream socket, without copying it
/// through the user space.
///
/// It runs in the thread pool, because the kernel may read the file from the
/// disk. It returns the number of bytes sent, which is less than `len` if the
/// socket is full, and 0 at the end of the file. If nothing could be sent, it
/// fails with [`WouldBlock`]; wait with [`PollOnce`] then.
///
/// `SO_NOSIGPIPE` is set for the socket.
///
/// [`WouldBlock`]: io::ErrorKind::WouldBlock
#[cfg(freebsd)]
pub struct SendFile<S1, S2> {
    pub(crate) file: S1,
    pub(crate) offset: u64,
    pub(crate) socket: S2,
    pub(crate) len: usize,
}

#[cfg(freebsd)]
impl<S1, S2> SendFile<S1, S2> {
    /// Create [`SendFile`].
    pub fn new(file: S1, offset: u64, socket: S2, len: usize) -> Self {
        Self {
            file,
            offset,
            socket,
            len,
        }
    }

    pub(crate) fn call(&mut self) -> io::Result<usize>
    where
        S1: AsFd,
        S2: AsFd,
    {
        // Zero means the whole file for `sendfile`.
        if self.len == 0 {
            return Ok(0);
        }
        let offset = libc::off_t::try_from(self.offset)
            .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
        let socket = self.socket.as_fd();
        // There is no flag like `MSG_NOSIGNAL`.
        rustix::net::sockopt::set_socket_nosigpipe(socket, true)?;
        loop {
            let mut sent = 0;
            let res = unsafe {
                libc::sendfile(
                    self.file.as_fd().as_raw_fd(),
                    socket.as_raw_fd(),
                    offset,
                    self.len,
                    std::ptr::null_mut(),
                    &mut sent,
                    0,
                )
            };
            if res == 0 || sent > 0 {
                return Ok(sent as _);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
}

#[cfg(freebsd)]
impl<S1, S2> IntoInner for SendFile<S1, S2> {
    type Inner = (S1, S2);

    fn into_inner(self) -> Self::Inner {
        (self.file, self.socket)
    }
}

/// Poll a file descriptor for specified [`Interest`].
pub struct PollOnce<S> {
    pub(crate) fd: S,
    pub(crate) interest: Interest,
}

impl<S> PollOnce<S> {
    /// Create [`PollOnce`].
    pub fn new(fd: S, interest: Interest) -> Self {
        Self { fd, interest }
    }
}

impl<S> IntoInner for PollOnce<S> {
    type Inner = S;

    fn into_inner(self) -> Self::Inner {
        self.fd
    }
}

/// Create a pipe.
pub struct Pipe {
    pub(crate) fds: [Option<OwnedFd>; 2],
}

// Niche optimization.
const _: () = assert!(std::mem::size_of::<Option<OwnedFd>>() == std::mem::size_of::<RawFd>());

impl Pipe {
    /// Create [`Pipe`].
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self { fds: [None, None] }
    }

    pub(crate) fn call(&mut self) -> io::Result<usize> {
        self.fds = mk_pipe()?;
        Ok(0)
    }
}

impl IntoInner for Pipe {
    type Inner = (OwnedFd, OwnedFd);

    fn into_inner(self) -> Self::Inner {
        let [read_fd, write_fd] = self.fds;
        let read_fd = read_fd.expect("pipe not created");
        let write_fd = write_fd.expect("pipe not created");
        (read_fd, write_fd)
    }
}
