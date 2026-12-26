use crate::{WaitArg, sys::pal::*};

/// Extra data for RawOp.
#[derive(Debug)]
pub(in crate::sys) struct Extra {
    pub track: Multi<Track>,
    /// Whether there is more data to read after the op completes. It is unknown
    /// if the op hasn't waited for an event.
    #[cfg(kqueue)]
    pub sock_nonempty: Option<bool>,
}

pub(in crate::sys) use Extra as PollExtra;

impl Extra {
    pub fn new() -> Self {
        Self {
            track: Multi::new(),
            #[cfg(kqueue)]
            sock_nonempty: None,
        }
    }

    #[cfg(not(kqueue))]
    pub fn next_fd(&self) -> Option<RawFd> {
        self.track.iter().find(|t| !t.ready).map(|t| t.arg.fd)
    }

    pub fn reset(&mut self) {
        self.track.iter_mut().for_each(|t| t.ready = false);
    }

    pub fn set_args(&mut self, args: Multi<WaitArg>) {
        self.track = args.into_iter().map(Into::into).collect();
    }

    /// The same as [`Extra::set_args`] with only one of them.
    #[cfg(kqueue)]
    #[inline]
    pub fn set_arg(&mut self, arg: WaitArg) {
        self.track.clear();
        self.track.push(arg.into());
    }

    /// The id of the socket which owns the fd, or 0 if it is unknown.
    #[cfg(kqueue)]
    #[inline]
    pub fn owner_of(&self, fd: RawFd) -> u64 {
        self.track
            .iter()
            .find(|t| t.arg.fd == fd)
            .map_or(0, |t| t.arg.owner)
    }

    #[inline]
    pub fn handle_event(&mut self, fd: RawFd) -> bool {
        // Most of the ops wait for only one fd.
        if let [t] = self.track.as_mut_slice() {
            t.ready |= t.arg.fd == fd;
            return t.ready;
        }
        self.track.iter_mut().fold(true, |curr, t| {
            if t.arg.fd == fd {
                t.ready = true;
            }
            curr && t.ready
        })
    }
}

#[allow(dead_code)]
#[cfg(not(fusion))]
impl crate::sys::Extra {
    pub(in crate::sys) fn is_iour(&self) -> bool {
        false
    }

    pub(in crate::sys) fn try_as_poll(&self) -> Option<&Extra> {
        Some(&self.0)
    }

    pub(in crate::sys) fn try_as_poll_mut(&mut self) -> Option<&mut Extra> {
        Some(&mut self.0)
    }
}

#[allow(dead_code)]
impl crate::sys::Extra {
    pub(in crate::sys) fn as_poll(&self) -> &Extra {
        self.try_as_poll().expect("Current driver is not `polling`")
    }

    pub(in crate::sys) fn as_poll_mut(&mut self) -> &mut Extra {
        self.try_as_poll_mut()
            .expect("Current driver is not `polling`")
    }
}
