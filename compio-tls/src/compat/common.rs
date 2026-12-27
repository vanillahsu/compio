//! Workarounds for native-tls like streams.
//!
//! * If it is handshaking, `poll_read` will flush the write buffer before
//!   reading, and `poll_flush` will do nothing.
//! * After handshaking, it behaves like a normal stream.
//! * If the handshake fails, the stream is given back through [`FailedStream`],
//!   because the TLS libraries drop it without flushing the alert.

use std::{
    io::{self, Read, Write},
    mem::ManuallyDrop,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
};

use futures_util::{AsyncRead, AsyncWrite};
use pin_project_lite::pin_project;

pin_project! {
    #[derive(Debug)]
    struct OpensslInner<S> {
        #[pin]
        inner: S,
        written: bool,
        handshaken: bool,
    }
}

impl<S> OpensslInner<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            written: false,
            handshaken: false,
        }
    }

    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }
}

impl<S: AsyncRead + AsyncWrite> AsyncRead for OpensslInner<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            let this = self.as_mut().project();
            if !*this.handshaken && *this.written {
                match this.inner.poll_flush(cx) {
                    Poll::Pending => break Poll::Pending,
                    Poll::Ready(Ok(())) => {
                        *this.written = false;
                    }
                    Poll::Ready(Err(e)) => break Poll::Ready(Err(e)),
                }
            } else {
                break this.inner.poll_read(cx, buf);
            }
        }
    }
}

impl<S: AsyncWrite> AsyncWrite for OpensslInner<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().project();
        let res = this.inner.poll_write(cx, buf);
        if let Poll::Ready(Ok(_)) = &res {
            *this.written = true;
        }
        res
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.handshaken {
            self.project().inner.poll_flush(cx)
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.project().inner.poll_close(cx)
    }
}

/// Where [`AllowStd`] leaves the stream if it is dropped while handshaking,
/// with written data which may not be flushed yet.
#[derive(Debug)]
pub struct FailedStream<S>(Arc<Mutex<Option<S>>>);

impl<S> FailedStream<S> {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }

    pub fn take(&self) -> Option<S> {
        self.0.lock().ok()?.take()
    }
}

impl<S> Clone for FailedStream<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[derive(Debug)]
pub struct AllowStd<S> {
    inner: ManuallyDrop<OpensslInner<S>>,
    context: *mut (),
    /// `None` after handshaking.
    failed: Option<FailedStream<S>>,
    /// Whether `close_notify` was sent, or sending it failed.
    notified: Option<bool>,
    closed: bool,
}

impl<S> AllowStd<S> {
    pub fn new(inner: S, failed: FailedStream<S>, cx: &mut Context<'_>) -> Self {
        Self {
            inner: ManuallyDrop::new(OpensslInner::new(inner)),
            context: cx as *mut _ as *mut (),
            failed: Some(failed),
            notified: None,
            closed: false,
        }
    }

    pub fn get_ref(&self) -> &S {
        self.inner.get_ref()
    }

    pub fn get_mut(&mut self) -> &mut S {
        self.inner.get_mut()
    }

    pub fn set_context(&mut self, cx: &mut Context<'_>) {
        self.context = cx as *mut _ as *mut ();
    }

    pub fn clear_context(&mut self) {
        self.context = std::ptr::null_mut();
    }

    pub fn finish_handshake(&mut self) {
        self.inner.handshaken = true;
        self.failed = None;
    }

    /// Whether it was tried to send `close_notify`.
    pub fn is_notified(&self) -> bool {
        self.notified.is_some()
    }

    pub fn set_notified(&mut self, sent: bool) {
        self.notified = Some(sent);
    }
}

/// Whether an error of sending `close_notify` only means that the peer has
/// already closed the connection. That's fine, because it doesn't need it any
/// more.
///
/// Secure Transport may send data together with it which was not sent by an
/// earlier flush. But an error doesn't tell whether there was any, and the data
/// sent before may be lost as well if the peer resets the connection.
pub fn is_peer_gone(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::NotConnected | io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
    )
}

impl<S> Drop for AllowStd<S> {
    fn drop(&mut self) {
        // SAFETY: `inner` is not used after this.
        let inner = unsafe { ManuallyDrop::take(&mut self.inner) };
        if inner.written
            && let Some(failed) = &self.failed
            && let Ok(mut slot) = failed.0.lock()
        {
            *slot = Some(inner.inner);
        }
    }
}

// *mut () context is neither Send nor Sync
unsafe impl<S: Send> Send for AllowStd<S> {}
unsafe impl<S: Sync> Sync for AllowStd<S> {}

impl<S> AllowStd<S>
where
    S: AsyncWrite + Unpin,
{
    /// Flush `close_notify` and close the stream. All other data must be
    /// flushed before.
    pub fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // On FreeBSD, shutting down a socket again can discard the data which
        // the peer still sends.
        if !self.closed {
            match ready!(Pin::new(&mut *self.inner).poll_close(cx)) {
                Err(e) if !is_peer_gone(&e) => return Poll::Ready(Err(e)),
                _ => self.closed = true,
            }
        }
        if self.notified == Some(false) {
            return Poll::Ready(Err(io::Error::other("`close_notify` was not sent")));
        }
        Poll::Ready(Ok(()))
    }
}

impl<S> AllowStd<S>
where
    S: Unpin,
{
    fn with_context<F, R>(&mut self, f: F) -> io::Result<R>
    where
        F: FnOnce(&mut Context<'_>, Pin<&mut OpensslInner<S>>) -> Poll<io::Result<R>>,
    {
        unsafe {
            assert!(!self.context.is_null());
            let waker = &mut *(self.context as *mut _);
            match f(waker, Pin::new(&mut *self.inner)) {
                Poll::Ready(r) => r,
                Poll::Pending => Err(io::Error::from(io::ErrorKind::WouldBlock)),
            }
        }
    }
}

impl<S> Read for AllowStd<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.with_context(|ctx, stream| stream.poll_read(ctx, buf))
    }
}

impl<S> Write for AllowStd<S>
where
    S: AsyncWrite + Unpin,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.with_context(|ctx, stream| stream.poll_write(ctx, buf))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.with_context(|ctx, stream| stream.poll_flush(ctx))
    }
}

#[cfg(test)]
mod test {
    use futures_util::task::noop_waker;

    use super::*;

    /// Flushing or closing fails with the errors.
    struct Fails(Option<io::ErrorKind>, Option<io::ErrorKind>);

    fn result(kind: Option<io::ErrorKind>) -> Poll<io::Result<()>> {
        Poll::Ready(kind.map_or(Ok(()), |kind| Err(kind.into())))
    }

    impl AsyncWrite for Fails {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            result(self.0)
        }

        fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            ready!(self.as_mut().poll_flush(cx))?;
            result(self.1)
        }
    }

    #[test]
    fn close_after_peer() {
        use io::ErrorKind::*;

        let waker = noop_waker();
        let cx = &mut Context::from_waker(&waker);
        for (kind, ok) in [
            (NotConnected, true),
            (ConnectionReset, true),
            (BrokenPipe, true),
            (TimedOut, false),
        ] {
            for stream in [Fails(Some(kind), None), Fails(None, Some(kind))] {
                let mut stream = AllowStd::new(stream, FailedStream::new(), cx);
                stream.finish_handshake();
                let Poll::Ready(res) = stream.poll_close(cx) else {
                    panic!("it never waits");
                };
                assert_eq!(res.is_ok(), ok, "{kind:?}");
            }
        }
    }
}
