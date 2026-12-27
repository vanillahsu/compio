//! WebSocket support based on [`tungstenite`].
//!
//! This library is an implementation of WebSocket handshakes and streams for
//! compio. It is based on the tungstenite crate which implements all required
//! WebSocket protocol logic. This crate brings compio support / compio
//! integration to it.
//!
//! Each WebSocket stream implements message reading and writing.
//!
//! [`tungstenite`]: https://docs.rs/tungstenite

#![cfg_attr(docsrs, feature(doc_cfg))]
#![allow(unused_features)]
#![warn(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![doc(
    html_logo_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]
#![doc(
    html_favicon_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker, ready},
};

use compio_buf::IntoInner;
use compio_driver::AsFd;
use compio_net::{SocketWithState, TcpStream, UnixStream};
use compio_runtime::fd::PollFd;
use compio_tls::{MaybeTlsStream, TlsStream};
use futures_util::{Sink, SinkExt, Stream, StreamExt, stream::FusedStream, task::AtomicWaker};
use pin_project_lite::pin_project;
use tungstenite::{
    Error as WsError, Message,
    client::IntoClientRequest,
    handshake::server::{Callback, NoCallback},
    protocol::{CloseFrame, Role, WebSocketConfig},
};

#[cfg(feature = "connect")]
mod tls;
#[cfg(feature = "connect")]
pub use tls::*;
pub use tungstenite;

type MaybePollStream<S> = MaybeTlsStream<PollFd<S>>;

/// Configuration for compio-ws.
///
/// ## API Interface
///
/// `_with_config` functions in this crate accept `impl Into<Config>`, so
/// following are all valid:
/// - [`Config`]
/// - [`WebSocketConfig`] (use custom WebSocket config with default remaining
///   settings)
/// - [`None`] (use default value)
pub struct Config {
    /// WebSocket configuration from tungstenite.
    websocket: Option<WebSocketConfig>,

    /// Disable Nagle's algorithm. This only affects
    /// [`connect_async_with_config()`] and [`connect_async_tls_with_config()`].
    disable_nagle: bool,
}

impl Config {
    /// Creates a new `Config` with default settings.
    pub fn new() -> Self {
        Self {
            websocket: None,
            disable_nagle: false,
        }
    }

    /// Get the WebSocket configuration.
    pub fn websocket_config(&self) -> Option<&WebSocketConfig> {
        self.websocket.as_ref()
    }

    /// Disable Nagle's algorithm, i.e. `set_nodelay(true)`.
    ///
    /// Default to `false`. If you don't know what the Nagle's algorithm is,
    /// better leave it to `false`.
    pub fn disable_nagle(mut self, disable: bool) -> Self {
        self.disable_nagle = disable;
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl From<WebSocketConfig> for Config {
    fn from(config: WebSocketConfig) -> Self {
        Self {
            websocket: Some(config),
            ..Default::default()
        }
    }
}

impl From<Option<WebSocketConfig>> for Config {
    fn from(config: Option<WebSocketConfig>) -> Self {
        Self {
            websocket: config,
            ..Default::default()
        }
    }
}

mod private {
    use super::*;

    pub trait Sealed<S>
    where
        S: AsFd,
    {
    }

    impl<S: AsFd> Sealed<S> for PollFd<S> {}
    impl<S: AsFd> Sealed<S> for MaybePollStream<S> {}
    impl<S: AsFd> Sealed<S> for TlsStream<PollFd<S>> {}
    impl Sealed<SocketWithState> for TcpStream {}
    impl Sealed<SocketWithState> for UnixStream {}
}

/// Convert a stream into a [`MaybeTlsStream`].
pub trait IntoMaybeTlsStream<S>: private::Sealed<S>
where
    S: AsFd,
{
    /// Convert this stream into a [`MaybeTlsStream`].
    fn into_maybe_tls_stream(self) -> io::Result<MaybePollStream<S>>;
}

impl<S: AsFd> IntoMaybeTlsStream<S> for PollFd<S> {
    fn into_maybe_tls_stream(self) -> io::Result<MaybePollStream<S>> {
        Ok(MaybeTlsStream::new_plain(self))
    }
}

impl<S: AsFd> IntoMaybeTlsStream<S> for MaybePollStream<S> {
    fn into_maybe_tls_stream(self) -> io::Result<MaybePollStream<S>> {
        Ok(self)
    }
}

impl<S: AsFd> IntoMaybeTlsStream<S> for TlsStream<PollFd<S>> {
    fn into_maybe_tls_stream(self) -> io::Result<MaybePollStream<S>> {
        Ok(MaybeTlsStream::new_tls(self))
    }
}

impl IntoMaybeTlsStream<SocketWithState> for TcpStream {
    fn into_maybe_tls_stream(self) -> io::Result<MaybePollStream<SocketWithState>> {
        Ok(MaybeTlsStream::new_plain(self.into_poll_fd()?))
    }
}

impl IntoMaybeTlsStream<SocketWithState> for UnixStream {
    fn into_maybe_tls_stream(self) -> io::Result<MaybePollStream<SocketWithState>> {
        Ok(MaybeTlsStream::new_plain(self.into_poll_fd()?))
    }
}

/// The reader waits for the peer to read if the size of the pending pongs
/// exceeds this limit. Otherwise a peer which only sends pings could make us
/// use any amount of memory.
const MAX_PENDING_PONGS: usize = 64 << 10;

/// The maximum size of the header and the mask of a frame.
const MAX_FRAME_HEADER: usize = 14;

/// The maximum size of a close frame.
const MAX_CLOSE_FRAME: usize = 125 + MAX_FRAME_HEADER;

/// What is queued since the last complete flush.
#[derive(Debug, Default)]
struct Unflushed {
    /// The reader has returned a message before the flush completed.
    by_reader: bool,
    /// The size of the pongs.
    pongs: usize,
    /// The size of all frames. Some of them may have been sent already.
    total: usize,
}

impl Unflushed {
    /// Add the reply to a ping. Returns `false` if there are too many of them,
    /// or if a close frame may not fit into the write buffer after it.
    fn add_pong(&mut self, len: usize, max_write_buffer_size: usize) -> bool {
        let len = len + MAX_FRAME_HEADER;
        let total = self.total.saturating_add(len);
        if self.pongs + len > MAX_PENDING_PONGS
            || total.saturating_add(MAX_CLOSE_FRAME) > max_write_buffer_size
        {
            return false;
        }
        self.pongs += len;
        self.total = total;
        true
    }

    fn add_message(&mut self, len: usize) {
        self.total = self
            .total
            .saturating_add(len)
            .saturating_add(MAX_FRAME_HEADER);
    }
}

/// The wakers of the reader and the writer.
///
/// The halves of a split stream may wait in different tasks, but the reader
/// also flushes the replies, and only one waker is kept for each direction of
/// the underlying stream. Hence always register this one, which wakes both.
#[derive(Debug, Default)]
struct Wakers {
    read: AtomicWaker,
    write: AtomicWaker,
}

impl Wakers {
    fn register_read(self: &Arc<Self>, cx: &Context<'_>) -> Waker {
        self.read.register(cx.waker());
        self.clone().into()
    }

    fn register_write(self: &Arc<Self>, cx: &Context<'_>) -> Waker {
        self.write.register(cx.waker());
        self.clone().into()
    }
}

impl Wake for Wakers {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.read.wake();
        self.write.wake();
    }
}

pin_project! {
    /// A WebSocket stream that works with compio.
    #[derive(Debug)]
    pub struct WebSocketStream<S: AsFd> {
        #[pin]
        inner: async_tungstenite::WebSocketStream<MaybePollStream<S>>,
        next_item: Option<Option<Result<Message, WsError>>>,
        unflushed: Unflushed,
        // The error of flushing the replies, which is returned after the item.
        flush_error: Option<WsError>,
        wakers: Arc<Wakers>,
    }
}

impl<S: AsFd + 'static> WebSocketStream<S> {
    /// Get a reference to the underlying stream.
    pub fn get_ref(&self) -> &MaybePollStream<S> {
        self.inner.get_ref()
    }

    /// Get a mutable reference to the underlying stream.
    pub fn get_mut(&mut self) -> &mut MaybePollStream<S> {
        self.inner.get_mut()
    }

    /// Convert a raw socket into a [`WebSocketStream`] without performing a
    /// handshake.
    ///
    /// `disable_nagle` will be ignored since the socket is already connected
    /// and the user can set `nodelay` on the socket directly before calling
    /// this function if needed.
    pub async fn from_raw_socket<T: IntoMaybeTlsStream<S>>(
        stream: T,
        role: Role,
        config: impl Into<Config>,
    ) -> io::Result<Self> {
        let config = config.into();

        Ok(Self::from_inner(
            async_tungstenite::WebSocketStream::from_raw_socket(
                stream.into_maybe_tls_stream()?,
                role,
                config.websocket,
            )
            .await,
        ))
    }

    /// Convert a raw socket into a [`WebSocketStream`] without performing a
    /// handshake.
    ///
    /// `disable_nagle` will be ignored since the socket is already connected
    /// and the user can set `nodelay` on the socket directly before calling
    /// this function if needed.
    pub async fn from_partially_read<T: IntoMaybeTlsStream<S>>(
        stream: T,
        part: Vec<u8>,
        role: Role,
        config: impl Into<Config>,
    ) -> io::Result<Self> {
        let config = config.into();

        Ok(Self::from_inner(
            async_tungstenite::WebSocketStream::from_partially_read(
                stream.into_maybe_tls_stream()?,
                part,
                role,
                config.websocket,
            )
            .await,
        ))
    }

    fn from_inner(inner: async_tungstenite::WebSocketStream<MaybePollStream<S>>) -> Self {
        WebSocketStream {
            inner,
            next_item: None,
            unflushed: Unflushed::default(),
            flush_error: None,
            wakers: Arc::default(),
        }
    }

    /// Send a message on the WebSocket stream.
    pub async fn send(&mut self, message: Message) -> Result<(), WsError> {
        SinkExt::send(self, message).await
    }

    /// Read a message from the WebSocket stream.
    pub async fn read(&mut self) -> Result<Message, WsError> {
        self.next()
            .await
            .unwrap_or_else(|| Err(WsError::ConnectionClosed))
    }

    /// Flush the WebSocket stream.
    pub async fn flush(&mut self) -> Result<(), WsError> {
        SinkExt::flush(self).await
    }

    /// Close the WebSocket connection.
    pub async fn close(&mut self, close_frame: Option<CloseFrame>) -> Result<(), WsError> {
        self.send(Message::Close(close_frame)).await
    }
}

impl<S: AsFd> IntoInner for WebSocketStream<S> {
    type Inner = MaybePollStream<S>;

    fn into_inner(self) -> Self::Inner {
        self.inner.into_inner()
    }
}

/// Flush the messages and the underlying stream.
fn poll_flush<S: AsFd + 'static>(
    mut inner: Pin<&mut async_tungstenite::WebSocketStream<MaybePollStream<S>>>,
    unflushed: &mut Unflushed,
    cx: &mut Context<'_>,
) -> Poll<Result<(), WsError>> {
    let mut res = ready!(inner.as_mut().poll_flush(cx));
    if res.is_ok() {
        let stream = Pin::new(inner.get_mut().get_mut());
        res = ready!(futures_util::AsyncWrite::poll_flush(stream, cx)).map_err(WsError::from);
    }
    *unflushed = Unflushed::default();
    Poll::Ready(res)
}

/// The error of flushing the replies. The caller will find out by itself if the
/// connection is closed.
fn flush_error(res: Poll<Result<(), WsError>>) -> Option<WsError> {
    match res {
        Poll::Ready(Err(WsError::ConnectionClosed | WsError::AlreadyClosed)) => None,
        Poll::Ready(Err(error)) => Some(error),
        _ => None,
    }
}

impl<S: AsFd + 'static> Sink<Message> for WebSocketStream<S> {
    type Error = WsError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        let mut this = self.project();
        let waker = this.wakers.register_write(cx);
        let cx = &mut Context::from_waker(&waker);
        // The replies may have filled the write buffer.
        if this.unflushed.by_reader {
            let res = ready!(poll_flush(this.inner.as_mut(), this.unflushed, cx));
            if let Some(error) = flush_error(Poll::Ready(res)) {
                return Poll::Ready(Err(error));
            }
        }
        this.inner.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        let this = self.project();
        this.unflushed.add_message(item.len());
        this.inner.start_send(item)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.project();
        let waker = this.wakers.register_write(cx);
        poll_flush(this.inner, this.unflushed, &mut Context::from_waker(&waker))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.project();
        let waker = this.wakers.register_write(cx);
        this.inner.poll_close(&mut Context::from_waker(&waker))
    }
}

impl<S: AsFd + 'static> Stream for WebSocketStream<S> {
    type Item = Result<Message, WsError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let waker = this.wakers.register_read(cx);
        let cx = &mut Context::from_waker(&waker);
        loop {
            if let Some(error) = this.flush_error.take() {
                break Poll::Ready(Some(Err(error)));
            }
            if this.next_item.is_some() {
                // Send the replies before returning the item. Don't wait for
                // the peer to read them, because it may be waiting for us to
                // read. The exceptions are the last message, as the caller
                // usually doesn't read any more after it, and too many pings.
                let res = poll_flush(this.inner.as_mut(), this.unflushed, cx);
                if res.is_pending() {
                    let max = this.inner.get_config().max_write_buffer_size;
                    let wait = match this.next_item {
                        Some(Some(Ok(Message::Close(_)))) => true,
                        Some(Some(Ok(Message::Ping(data)))) => {
                            !this.unflushed.add_pong(data.len(), max)
                        }
                        _ => false,
                    };
                    if wait {
                        break Poll::Pending;
                    }
                }
                let item = this.next_item.take().expect("next_item should be Some");
                // Otherwise the stream has ended already.
                let has_message = matches!(item, Some(Ok(_)));
                this.unflushed.by_reader = has_message && res.is_pending();
                if has_message {
                    // Don't lose the received message.
                    *this.flush_error = flush_error(res);
                }
                break Poll::Ready(item);
            }
            if this.unflushed.by_reader {
                let res = poll_flush(this.inner.as_mut(), this.unflushed, cx);
                if let Some(error) = flush_error(res) {
                    break Poll::Ready(Some(Err(error)));
                }
            }
            let item = ready!(this.inner.as_mut().poll_next(cx));
            *this.next_item = Some(item);
        }
    }
}

impl<S: AsFd + 'static> FusedStream for WebSocketStream<S> {
    fn is_terminated(&self) -> bool {
        self.inner.is_terminated() && self.next_item.is_none() && self.flush_error.is_none()
    }
}

/// Accepts a new WebSocket connection with the provided stream.
///
/// This function will internally create a handshake representation and returns
/// a future representing the resolution of the WebSocket handshake. The
/// returned future will resolve to either [`WebSocketStream<S>`] or [`WsError`]
/// depending on if it's successful or not.
///
/// This is typically used after a socket has been accepted from a
/// `TcpListener`. That socket is then passed to this function to perform
/// the server half of accepting a client's websocket connection.
pub async fn accept_async<S, T>(stream: T) -> Result<WebSocketStream<S>, WsError>
where
    S: AsFd + 'static,
    T: IntoMaybeTlsStream<S>,
{
    accept_hdr_async(stream, NoCallback).await
}

/// Similar to [`accept_async()`] but user can specify a [`Config`].
pub async fn accept_async_with_config<S, T>(
    stream: T,
    config: impl Into<Config>,
) -> Result<WebSocketStream<S>, WsError>
where
    S: AsFd + 'static,
    T: IntoMaybeTlsStream<S>,
{
    accept_hdr_with_config_async(stream, NoCallback, config).await
}

/// Accepts a new WebSocket connection with the provided stream.
///
/// This function does the same as [`accept_async()`] but accepts an extra
/// callback for header processing. The callback receives headers of the
/// incoming requests and is able to add extra headers to the reply.
pub async fn accept_hdr_async<S, T, C>(
    stream: T,
    callback: C,
) -> Result<WebSocketStream<S>, WsError>
where
    S: AsFd + 'static,
    T: IntoMaybeTlsStream<S>,
    C: Callback + Unpin,
{
    accept_hdr_with_config_async(stream, callback, None).await
}

/// Similar to [`accept_hdr_async()`] but user can specify a [`Config`].
pub async fn accept_hdr_with_config_async<S, T, C>(
    stream: T,
    callback: C,
    config: impl Into<Config>,
) -> Result<WebSocketStream<S>, WsError>
where
    S: AsFd + 'static,
    T: IntoMaybeTlsStream<S>,
    C: Callback + Unpin,
{
    let config = config.into();
    let inner = async_tungstenite::accept_hdr_async_with_config(
        stream.into_maybe_tls_stream()?,
        callback,
        config.websocket,
    )
    .await?;
    Ok(WebSocketStream::from_inner(inner))
}

/// Creates a WebSocket handshake from a request and a stream.
///
/// For convenience, the user may call this with a url string, a URL,
/// or a `Request`. Calling with `Request` allows the user to add
/// a WebSocket protocol or other custom headers.
///
/// Internally, this creates a handshake representation and returns
/// a future representing the resolution of the WebSocket handshake. The
/// returned future will resolve to either [`WebSocketStream<S>`] or [`WsError`]
/// depending on whether the handshake is successful.
///
/// This is typically used for clients who have already established, for
/// example, a TCP connection to the remote server.
pub async fn client_async<R, S, T>(
    request: R,
    stream: T,
) -> Result<(WebSocketStream<S>, tungstenite::handshake::client::Response), WsError>
where
    R: IntoClientRequest + Unpin,
    S: AsFd + 'static,
    T: IntoMaybeTlsStream<S>,
{
    client_async_with_config(request, stream, None).await
}

/// Similar to [`client_async()`] but user can specify a [`Config`].
pub async fn client_async_with_config<R, S, T>(
    request: R,
    stream: T,
    config: impl Into<Config>,
) -> Result<(WebSocketStream<S>, tungstenite::handshake::client::Response), WsError>
where
    R: IntoClientRequest + Unpin,
    S: AsFd + 'static,
    T: IntoMaybeTlsStream<S>,
{
    let config = config.into();
    let (inner, response) = async_tungstenite::client_async_with_config(
        request,
        stream.into_maybe_tls_stream()?,
        config.websocket,
    )
    .await?;
    Ok((WebSocketStream::from_inner(inner), response))
}
