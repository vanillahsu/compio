use std::{future::poll_fn, io, pin::Pin, task::Poll};

use futures_util::AsyncWrite;

/// How often to poll the flush of an alert. The runtime polls its driver many
/// times meanwhile, which is enough if the alert fits into the socket buffer.
const MAX_POLLS: usize = 1000;

/// Flushes the alert of a failed handshake, then returns `error`.
///
/// There is no timer here, and a peer that doesn't read must not hold up the
/// error, so it polls a limited number of times instead of waiting.
pub(crate) fn flush_alert<S, T>(
    error: io::Error,
    mut stream: S,
) -> impl Future<Output = io::Result<T>> + Unpin
where
    S: AsyncWrite + Unpin,
{
    let mut error = Some(error);
    let mut polls = 0;
    poll_fn(move |cx| {
        polls += 1;
        if Pin::new(&mut stream).poll_flush(cx).is_pending() && polls < MAX_POLLS {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(Err(error.take().expect("future polled after completion")))
    })
}
