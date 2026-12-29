//! Task completion errors shared by the compio executor and driver.

#![warn(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![doc(
    html_logo_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]
#![doc(
    html_favicon_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]

use std::{
    any::Any,
    error::Error,
    fmt::{self, Display},
    io,
    panic::resume_unwind,
};

/// Task failed to execute to completion.
#[derive(Debug)]
pub enum JoinError {
    /// The task was cancelled.
    Cancelled,

    /// The task panicked.
    Panicked(Box<dyn Any + Send>),
}

/// Trait to resume unwind from a [`JoinError`].
pub trait ResumeUnwind {
    /// The output type.
    type Output;

    /// Resume the panic if the task panicked.
    fn resume_unwind(self) -> Self::Output;
}

/// The payload of [`JoinError::Panicked`] if the task could not run, because no
/// thread could be created for it.
struct NoThread(io::Error);

fn resume(payload: Box<dyn Any + Send>) -> ! {
    match payload.downcast::<NoThread>() {
        // Nothing has panicked yet, so nobody has seen the message.
        Ok(e) => panic!("{}", e.0),
        Err(payload) => resume_unwind(payload),
    }
}

impl<T> ResumeUnwind for Result<T, JoinError> {
    type Output = Option<T>;

    fn resume_unwind(self) -> Self::Output {
        match self {
            Ok(res) => Some(res),
            Err(JoinError::Cancelled) => None,
            Err(JoinError::Panicked(e)) => resume(e),
        }
    }
}

impl JoinError {
    /// Create the payload of [`JoinError::Panicked`] for a blocking task that
    /// could not run.
    ///
    /// Plumbing for `compio-driver`, not covered by this crate's semver.
    #[doc(hidden)]
    pub fn no_thread(error: io::Error) -> Box<dyn Any + Send> {
        Box::new(NoThread(error))
    }

    /// Get the error if this is a blocking task that could not run, because no
    /// thread could be created for it. Otherwise, return `self`.
    pub fn try_into_spawn_error(self) -> Result<io::Error, Self> {
        match self {
            Self::Panicked(payload) => match payload.downcast::<NoThread>() {
                Ok(e) => Ok(e.0),
                Err(payload) => Err(Self::Panicked(payload)),
            },
            e => Err(e),
        }
    }

    /// Resume unwind if the task panicked, otherwise do nothing.
    pub fn resume_unwind(self) {
        if let JoinError::Panicked(e) = self {
            resume(e)
        }
    }
}

impl Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Cancelled => f.write_str("Task was cancelled"),
            JoinError::Panicked(_) => f.write_str("Task has panicked"),
        }
    }
}

impl Error for JoinError {}

impl From<JoinError> for io::Error {
    fn from(e: JoinError) -> Self {
        match e.try_into_spawn_error() {
            Ok(e) => e,
            Err(JoinError::Cancelled) => io::Error::other("Task was cancelled"),
            Err(JoinError::Panicked(_)) => io::Error::other("Task has panicked"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    #[test]
    fn spawn_error() {
        let error = || JoinError::Panicked(JoinError::no_thread(io::Error::other("no thread")));
        assert_eq!(io::Error::from(error()).to_string(), "no thread");
        let panic = catch_unwind(AssertUnwindSafe(|| error().resume_unwind())).unwrap_err();
        assert_eq!(*panic.downcast::<String>().unwrap(), "no thread");
    }

    /// The task itself may panic with an error.
    #[test]
    fn panic_with_io_error() {
        let error = || JoinError::Panicked(Box::new(io::Error::other("mine")));
        assert!(error().try_into_spawn_error().is_err());
        let panic = catch_unwind(AssertUnwindSafe(|| error().resume_unwind())).unwrap_err();
        assert!(panic.is::<io::Error>());
    }
}
