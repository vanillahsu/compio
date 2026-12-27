use std::{
    io::{IoSlice, IoSliceMut},
    slice,
};

use crate::{WaitArg, op::VectoredControl, sys::prelude::*};

mod_use![aio];

pub fn decide<E, F>(fd: RawFd, interest: Interest, f: F) -> io::Result<crate::Decision>
where
    F: FnMut() -> std::result::Result<usize, E>,
    E: Into<io::Error>,
{
    match poll_io(f)? {
        Poll::Ready(res) => Ok(crate::Decision::Completed(res)),
        Poll::Pending => Ok(crate::Decision::wait_for(fd, interest)),
    }
}

/// The events reported by `poll()` now, including errors.
pub fn poll_events(fd: RawFd, interest: Interest) -> i16 {
    let events = match interest {
        Interest::Readable => libc::POLLIN,
        Interest::Writable => libc::POLLOUT,
    };
    let mut pollfd = libc::pollfd {
        fd,
        events,
        revents: 0,
    };
    // SAFETY: There is only one valid `pollfd`.
    let res = unsafe { libc::poll(&mut pollfd, 1, 0) };
    if res > 0 { pollfd.revents } else { 0 }
}

/// Whether the fd is ready now.
pub fn is_ready(fd: RawFd, interest: Interest) -> bool {
    poll_events(fd, interest) & !libc::POLLNVAL != 0
}

#[derive(Debug)]
pub(in crate::sys) struct Track {
    pub arg: WaitArg,
    pub ready: bool,
}

impl From<WaitArg> for Track {
    fn from(arg: WaitArg) -> Self {
        Self { arg, ready: false }
    }
}

impl VectoredControl {
    pub(crate) fn io_slices(&self) -> &[IoSlice<'_>] {
        // SAFETY: SysSlice is defined exactly the same as IoSlice
        unsafe { slice::from_raw_parts(self.slices.as_ptr().cast(), self.slices.len()) }
    }

    pub(crate) fn io_slices_mut(&mut self) -> &mut [IoSliceMut<'_>] {
        // SAFETY: SysSlice is defined exactly the same as IoSliceMut
        unsafe { slice::from_raw_parts_mut(self.slices.as_mut_ptr().cast(), self.slices.len()) }
    }
}
