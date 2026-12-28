use std::{
    collections::VecDeque,
    io,
    panic::AssertUnwindSafe,
    task::Poll,
    time::{Duration, Instant},
};

use super::OpType;
use crate::{ErasedKey, panic::catch_unwind_io};

/// How often to look at the clock, in ops.
const CHECK_INTERVAL: u32 = 16;

/// The time to complete ops immediately before the next poll. It is counted
/// from the first look at the clock.
const MAX_TIME: Duration = Duration::from_micros(100);

/// Submit a delayed op. The panic is reported as the result, and resumed in the
/// task of the op, as if it was submitted there.
pub(super) fn catch_submit(
    submit: impl FnOnce() -> Poll<io::Result<usize>>,
) -> Poll<io::Result<usize>> {
    let res = catch_unwind_io(AssertUnwindSafe(|| match submit() {
        Poll::Pending => Ok(None),
        Poll::Ready(res) => res.map(Some),
    }));
    match res.transpose() {
        None => Poll::Pending,
        Some(res) => Poll::Ready(res),
    }
}

/// Limits the ops that complete immediately between two polls.
///
/// A task never waits if its peer is fast enough, and neither timers nor other
/// tasks could run. After the limit is reached, the new ops are not performed
/// until the next poll, so a cancelled one doesn't lose data.
#[derive(Default)]
pub(super) struct InlineBudget {
    ops: u32,
    start: Option<Instant>,
    exhausted: bool,
    delayed: VecDeque<ErasedKey>,
}

impl InlineBudget {
    /// Count an op which is completed immediately.
    #[inline]
    pub fn completed(&mut self) {
        self.ops += 1;
        if self.ops == CHECK_INTERVAL {
            self.check();
        }
    }

    #[cold]
    fn check(&mut self) {
        self.ops = 0;
        let now = Instant::now();
        match self.start {
            None => self.start = Some(now),
            Some(start) => self.exhausted = now.duration_since(start) >= MAX_TIME,
        }
    }

    /// Whether new ops should be [delayed](Self::try_delay).
    #[inline]
    pub fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    /// Submit the op in the next poll if it waits for fds. Returns false if it
    /// should be submitted now.
    ///
    /// The others either wait for the thread pool or the kernel anyway, or have
    /// to run even if they are cancelled: a file must be closed.
    pub fn try_delay(&mut self, key: &ErasedKey) -> bool {
        let waits = matches!(key.borrow().carrier.op_type(), Some(OpType::Fd(_)));
        if waits {
            self.delayed.push_back(key.clone());
        }
        waits
    }

    /// Whether there are ops to submit.
    #[inline]
    pub fn has_delayed(&self) -> bool {
        !self.delayed.is_empty()
    }

    /// Start again in a new poll.
    #[inline]
    pub fn reset(&mut self) {
        self.ops = 0;
        self.start = None;
        self.exhausted = false;
    }

    /// The number of the ops to submit.
    pub fn delayed_len(&self) -> usize {
        self.delayed.len()
    }

    /// Take the first op to submit.
    pub fn pop_delayed(&mut self) -> Option<ErasedKey> {
        self.delayed.pop_front()
    }

    /// Remove an op that is not submitted. Returns whether it was there.
    pub fn cancel(&mut self, key: &ErasedKey) -> bool {
        let Some(idx) = self.delayed.iter().position(|k| k == key) else {
            return false;
        };
        self.delayed.remove(idx);
        true
    }
}
