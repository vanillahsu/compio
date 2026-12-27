use std::sync::atomic::Ordering;

use compio_driver::{AsSocketState, Extra};
#[cfg(feature = "sync")]
use synchrony::sync::atomic::AtomicU8;
#[cfg(not(feature = "sync"))]
use synchrony::unsync::atomic::AtomicU8;

use super::SocketWithState;

const RECV_OFFSET: usize = 0;
const ACCEPT_OFFSET: usize = 2;
const SEND_OFFSET: usize = 4;

const UNSET: u8 = 0;
const EMPTY: u8 = 1;
const NON_EMPTY: u8 = 2;

/// A unique id for the stream sockets, which is never reused. 0 means no id.
#[cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "dragonfly"
))]
fn next_id() -> u64 {
    use std::sync::atomic::AtomicU64;

    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug)]
pub(super) struct SocketState {
    state: AtomicU8,
    #[cfg(any(
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "dragonfly"
    ))]
    id: u64,
}

impl SocketState {
    /// Only stream sockets have an id, see [`AsSocketState::socket_id`].
    #[cfg_attr(
        not(any(
            target_vendor = "apple",
            target_os = "freebsd",
            target_os = "dragonfly"
        )),
        allow(unused_variables)
    )]
    pub(super) fn new(is_stream: bool) -> Self {
        Self {
            state: AtomicU8::new(0),
            #[cfg(any(
                target_vendor = "apple",
                target_os = "freebsd",
                target_os = "dragonfly"
            ))]
            id: if is_stream { next_id() } else { 0 },
        }
    }

    /// The state of a socket accepted by this one, which has the same type.
    pub(super) fn accepted(&self) -> Self {
        #[cfg(any(
            target_vendor = "apple",
            target_os = "freebsd",
            target_os = "dragonfly"
        ))]
        let is_stream = self.id != 0;
        #[cfg(not(any(
            target_vendor = "apple",
            target_os = "freebsd",
            target_os = "dragonfly"
        )))]
        let is_stream = true;
        Self::new(is_stream)
    }

    fn get_bit(&self, offset: usize) -> Option<bool> {
        let state = self.state.load(Ordering::Relaxed);
        match (state >> offset) & 0b11 {
            UNSET => None,
            EMPTY => Some(false),
            NON_EMPTY => Some(true),
            _ => unreachable!(),
        }
    }

    fn set_bit(&self, offset: usize, value: bool) {
        // Don't write the shared state if it is not changed, which is usual.
        if self.get_bit(offset) == Some(value) {
            return;
        }
        let bits = if value { NON_EMPTY } else { EMPTY } << offset;
        self.state
            .update(Ordering::Relaxed, Ordering::Relaxed, |state| {
                (state & !(0b11 << offset)) | bits
            });
    }

    pub(super) fn set_recv(&self, extra: &Extra) {
        if let Ok(n) = extra.sock_nonempty() {
            self.set_bit(RECV_OFFSET, n);
        }
    }

    /// Whether the socket is known to be empty, so that a receive should arm
    /// poll before its first attempt.
    pub(super) fn recv_poll_first(&self) -> bool {
        self.get_bit(RECV_OFFSET) == Some(false)
    }

    pub(super) fn set_accept(&self, extra: &Extra) {
        if let Ok(n) = extra.sock_nonempty() {
            self.set_bit(ACCEPT_OFFSET, n);
        }
    }

    /// Same as [`SocketState::recv_poll_first`], for accept.
    pub(super) fn accept_poll_first(&self) -> bool {
        self.get_bit(ACCEPT_OFFSET) == Some(false)
    }

    pub(super) fn set_send_full(&self, full: bool) {
        // Don't write the shared state if it is not changed, which is usual.
        if self.send_poll_first() != full {
            self.set_bit(SEND_OFFSET, full);
        }
    }

    /// Whether the send buffer is known to be full, so that a send should arm
    /// poll before its first attempt.
    pub(super) fn send_poll_first(&self) -> bool {
        self.get_bit(SEND_OFFSET) == Some(true)
    }
}

impl AsSocketState for SocketWithState {
    fn recv_poll_first(&self) -> bool {
        self.state.recv_poll_first()
    }

    fn accept_poll_first(&self) -> bool {
        self.state.accept_poll_first()
    }

    fn set_recv(&self, extra: &Extra) {
        self.state.set_recv(extra);
    }

    fn set_accept(&self, extra: &Extra) {
        self.state.set_accept(extra);
    }

    #[cfg(any(
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "dragonfly"
    ))]
    fn socket_id(&self) -> u64 {
        self.state.id
    }

    fn send_poll_first(&self) -> bool {
        self.state.send_poll_first()
    }

    fn set_send_full(&self, full: bool) {
        self.state.set_send_full(full);
    }
}
