//! `fail_fast` with a token that is cancelled before or after it is used.

use std::{
    future::pending,
    pin::pin,
    task::{Context, Poll, Waker},
};

use compio_runtime::{CancelToken, Cancelled, FutureExt as _, Runtime, StreamExt as _, spawn};
use futures_util::{FutureExt, StreamExt, stream};

#[test]
fn future_cancelled_before() {
    Runtime::new().unwrap().block_on(async {
        let token = CancelToken::new();
        token.clone().cancel();
        let res = pending::<()>()
            .with_cancel(token)
            .fail_fast()
            .now_or_never();
        assert_eq!(res, Some(Err(Cancelled)));
    });
}

#[test]
fn future_cancelled_after() {
    Runtime::new().unwrap().block_on(async {
        let token = CancelToken::new();
        let future = pending::<()>().with_cancel(token.clone()).fail_fast();
        spawn(async move { token.cancel() }).detach();
        assert_eq!(future.await, Err(Cancelled));
    });
}

/// The stream reports the error once, and then it ends.
#[test]
fn stream_cancelled() {
    Runtime::new().unwrap().block_on(async {
        for before in [true, false] {
            let token = CancelToken::new();
            if before {
                token.clone().cancel();
            }
            let mut items = pin!(
                stream::iter([1])
                    .chain(stream::pending())
                    .with_cancel(token.clone())
                    .fail_fast()
            );
            if !before {
                assert_eq!(items.next().await, Some(Ok(1)));
                let mut cx = Context::from_waker(Waker::noop());
                assert_eq!(items.poll_next_unpin(&mut cx), Poll::Pending);
                token.cancel();
            }
            assert_eq!(items.next().await, Some(Err(Cancelled)));
            assert_eq!(items.next().await, None);
            assert_eq!(items.next().await, None);
        }
    });
}
