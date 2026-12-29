use std::{
    any::Any,
    error::Error,
    fmt::{Debug, Display},
    io, mem,
    panic::{AssertUnwindSafe, UnwindSafe, catch_unwind, resume_unwind},
};

/// The panic of an operation, stored as its result. If nobody takes the result,
/// the payload is dropped with it.
pub(crate) struct Panic(Option<Box<dyn Any + Send>>);

// Panic is unconditionally `Sync`
unsafe impl Sync for Panic {}

impl Display for Panic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the operation panicked")
    }
}

impl Debug for Panic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Panic").finish_non_exhaustive()
    }
}

impl Error for Panic {}

impl Drop for Panic {
    fn drop(&mut self) {
        // The payload may panic, too. We may be in the driver or in another
        // destructor, which have nothing to do with it.
        let payload = self.0.take();
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            mem::forget(panic);
        }
    }
}

impl From<Panic> for io::Error {
    fn from(value: Panic) -> Self {
        Self::other(value)
    }
}

pub(crate) fn catch_unwind_io<F, R>(f: F) -> io::Result<R>
where
    F: FnOnce() -> io::Result<R> + UnwindSafe,
{
    catch_unwind(f).map_err(|err| io::Error::from(Panic(Some(err))))?
}

/// Resume the panic if there's one in the result.
///
/// Only call it for those who wait for the result. Don't call it in
/// destructors.
pub(crate) fn resume_unwind_io<T>(res: io::Result<T>) -> io::Result<T> {
    let Err(e) = res else { return res };
    match e.downcast::<Panic>() {
        Ok(mut p) => resume_unwind(p.0.take().expect("the payload is only taken once")),
        Err(e) => Err(e),
    }
}
