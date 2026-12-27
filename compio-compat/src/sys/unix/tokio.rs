use std::{future::poll_fn, io, ops::Deref, pin::pin, task::Poll, time::Duration};

use compio_runtime::Runtime;
use tokio::io::{Interest, unix::AsyncFd};

use crate::{Adapter, sys::unix::UnixAdapter};

/// Adapter for `tokio` runtime.
pub struct TokioAdapter(AsyncFd<UnixAdapter>);

impl Adapter for TokioAdapter {
    fn new(runtime: Runtime) -> io::Result<Self> {
        Ok(Self(unsafe {
            AsyncFd::register_with_interest(UnixAdapter::new(runtime)?, Interest::READABLE)?
        }))
    }

    async fn wait(&self, timeout: Option<Duration>) -> io::Result<()> {
        // The timer of tokio waits for a millisecond at least. Give way to other
        // tasks only once instead. `io_uring` still uses the timer, as it always
        // needs to be polled with `IOPOLL`.
        if timeout == Some(Duration::ZERO) && !self.driver_type().is_iouring() {
            // It also lets tokio poll its own driver.
            tokio::task::yield_now().await;
            let mut fut = pin!(self.0.readable());
            let guard = poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await;
            if let Poll::Ready(guard) = guard {
                guard?.clear_ready();
            }
            return Ok(());
        }

        let fut = self.0.readable();
        let mut guard = if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, fut).await??
        } else {
            fut.await?
        };
        guard.clear_ready();
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        self.0.get_ref().clear()
    }
}

impl Deref for TokioAdapter {
    type Target = Runtime;

    fn deref(&self) -> &Self::Target {
        self.0.get_ref()
    }
}
