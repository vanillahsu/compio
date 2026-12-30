use std::io;
pub use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};

pub use libc::cmsghdr as CmsgHeader;
use rustix::{
    fs::{AtFlags, CWD, Stat},
    io::Errno,
};
#[cfg(polling)]
use smallvec::SmallVec;

use crate::sys::prelude::*;

mod_use![stat, pipe, socket];

/// Per-socket state needed by the asynchronous operations.
pub trait AsSocketState: AsFd {
    /// Whether the socket is known to be empty, so that a receive should arm
    /// poll before its first attempt.
    fn recv_poll_first(&self) -> bool {
        false
    }

    /// Same as [`AsSocketState::recv_poll_first`], for accept.
    fn accept_poll_first(&self) -> bool {
        false
    }

    /// Whether the socket is known to be full, so that a send should wait for it
    /// to be writable before its first attempt.
    fn send_poll_first(&self) -> bool {
        false
    }

    /// Update the state from a receive completion.
    fn set_recv(&self, extra: &Extra) {
        let _ = extra;
    }

    /// Same as [`AsSocketState::set_recv`], for accept.
    fn set_accept(&self, extra: &Extra) {
        let _ = extra;
    }

    /// The unique id of the socket, or 0 if there is none.
    ///
    /// The driver may register the socket only once if it has an id, and uses
    /// the id to find out that the fd is closed and reused. The id must never
    /// be used by another socket, even after this one is closed, or the
    /// operations may wait forever.
    ///
    /// Only stream sockets should have an id. A short receive proves that a
    /// stream is empty, but there may be an empty datagram or an error behind a
    /// datagram, and the driver would wait for an event which has been reported.
    fn socket_id(&self) -> u64 {
        0
    }

    /// Update whether the socket is full after a send.
    fn set_send_full(&self, full: bool) {
        let _ = full;
    }
}

impl<T: AsSocketState> AsSocketState for crate::SharedFd<T> {
    fn recv_poll_first(&self) -> bool {
        (**self).recv_poll_first()
    }

    fn accept_poll_first(&self) -> bool {
        (**self).accept_poll_first()
    }

    fn set_recv(&self, extra: &Extra) {
        (**self).set_recv(extra)
    }

    fn socket_id(&self) -> u64 {
        (**self).socket_id()
    }

    fn set_accept(&self, extra: &Extra) {
        (**self).set_accept(extra)
    }

    fn send_poll_first(&self) -> bool {
        (**self).send_poll_first()
    }

    fn set_send_full(&self, full: bool) {
        (**self).set_send_full(full)
    }
}

pub mod reexport {}

/// One item in local or more items on heap.
#[cfg(polling)]
pub type Multi<T> = SmallVec<[T; 1]>;

/// The interest to poll a file descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interest {
    /// Represents a read operation.
    Readable,
    /// Represents a write operation.
    Writable,
}

/// A special file descriptor that always refers to the current working
/// directory. It represents [`AT_FDCWD`](libc::AT_FDCWD) in libc.
pub struct CurrentDir;

impl AsRawFd for CurrentDir {
    fn as_raw_fd(&self) -> RawFd {
        CWD.as_raw_fd()
    }
}

impl AsFd for CurrentDir {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(libc::AT_FDCWD) }
    }
}

/// Execute the function, retry on interruption, return [`Poll::Pending`] if
/// it's not finished yet, or return the result otherwise.
pub fn poll_io<R, E, F>(mut f: F) -> Poll<io::Result<R>>
where
    F: FnMut() -> std::result::Result<R, E>,
    E: Into<io::Error>,
{
    loop {
        match f().map_err(Into::into) {
            Ok(res) => break Poll::Ready(Ok(res)),
            Err(e) => match Errno::from_io_error(&e) {
                Some(Errno::WOULDBLOCK | Errno::INPROGRESS) => return Poll::Pending,
                Some(Errno::INTR) => continue,
                _ => return Poll::Ready(Err(e)),
            },
        }
    }
}
