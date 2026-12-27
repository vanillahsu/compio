//! Closing TLS streams and failing handshakes, over a stream which buffers
//! writes and drops them if it is not flushed, like `AsyncStream`.

#![cfg(any(
    feature = "native-tls",
    feature = "rustls",
    feature = "py-dynamic-openssl"
))]

use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    pin::Pin,
    task::{Context, Poll, ready},
    thread,
    time::Duration,
};

use compio_runtime::{fd::PollFd, time::timeout};
use compio_tls::{TlsAcceptor, TlsConnector};
use futures_util::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, FutureExt};
use socket2::{Domain, Protocol, Socket, Type};

/// Only reached if something hangs.
const LIMIT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flush {
    Works,
    Hangs,
    Fails,
}

#[derive(Debug)]
struct Buffered {
    stream: PollFd<Socket>,
    buf: Vec<u8>,
    flushing: bool,
    flush: Flush,
}

impl Buffered {
    fn new(stream: PollFd<Socket>, flush: Flush) -> Self {
        Self {
            stream,
            buf: vec![],
            flushing: false,
            flush,
        }
    }
}

impl AsyncRead for Buffered {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        // A submitted operation goes on without being polled.
        if self.flushing && self.as_mut().poll_flush(cx).is_pending() {
            return Poll::Pending;
        }
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Buffered {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.flushing {
            ready!(self.as_mut().poll_flush(cx))?;
        }
        self.buf.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        match this.flush {
            Flush::Works => {}
            Flush::Hangs => return Poll::Pending,
            Flush::Fails => return Poll::Ready(Err(io::Error::other("flush failed"))),
        }
        // The operation is only submitted at first.
        if !this.buf.is_empty() && !this.flushing {
            this.flushing = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        while !this.buf.is_empty() {
            let n = ready!(Pin::new(&mut this.stream).poll_write(cx, &this.buf))?;
            this.buf.drain(..n);
        }
        this.flushing = false;
        Pin::new(&mut this.stream).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        Pin::new(&mut self.stream).poll_close(cx)
    }
}

fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

async fn accept(listener: TcpListener) -> PollFd<Socket> {
    listener.set_nonblocking(true).unwrap();
    let listener = PollFd::new(listener).unwrap();
    listener.accept().await.unwrap().0
}

async fn connect(addr: SocketAddr) -> PollFd<Socket> {
    let stream = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    let stream = PollFd::new(stream).unwrap();
    stream.connect(&addr.into()).await.unwrap();
    stream
}

/// The server closes and drops the stream without flushing it.
async fn close_flushes(acceptor: TlsAcceptor, connector: TlsConnector) {
    let data: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
    let (listener, addr) = listen();
    let sent = data.clone();
    let server = compio_runtime::spawn(async move {
        let stream = Buffered::new(accept(listener).await, Flush::Works);
        let mut stream = acceptor.accept(stream).await.unwrap();
        stream.write_all(&sent).await.unwrap();
        stream.close().await.unwrap();
    });
    let client = async {
        let stream = connect(addr).await;
        let mut stream = connector.connect("localhost", stream).await.unwrap();
        let mut received = vec![];
        let res = stream.read_to_end(&mut received).await;
        assert_eq!(received.len(), data.len(), "{res:?}");
        assert!(received == data);
        res.unwrap();
    };
    timeout(LIMIT, client).await.unwrap();
    timeout(LIMIT, server).await.unwrap().unwrap();
}

/// The server cancels `close()`, calls it `times` again, and still reads
/// `reply` after it.
async fn close_again(acceptor: TlsAcceptor, connector: TlsConnector, times: usize, reply: &[u8]) {
    let (listener, addr) = listen();
    let server = compio_runtime::spawn(async move {
        let stream = Buffered::new(accept(listener).await, Flush::Works);
        let mut stream = acceptor.accept(stream).await.unwrap();
        stream.write_all(b"Hello").await.unwrap();
        let _ = stream.close().now_or_never();
        // The client doesn't close its side before it has seen the end.
        for _ in 0..times {
            timeout(LIMIT, stream.close())
                .await
                .expect("close() must not wait for the peer")
                .unwrap();
        }
        let mut received = vec![];
        stream.read_to_end(&mut received).await.unwrap();
        received
    });
    let client = async {
        let stream = connect(addr).await;
        let mut stream = connector.connect("localhost", stream).await.unwrap();
        let mut received = vec![];
        stream.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"Hello");
        stream.write_all(reply).await.unwrap();
        stream.close().await.unwrap();
        stream
    };
    let _stream = timeout(LIMIT * 2, client).await.unwrap();
    let received = timeout(LIMIT, server).await.unwrap().unwrap();
    assert_eq!(received, reply);
}

/// Sends `message`, a broken handshake message, after reading at least
/// `wait_for` bytes. Returns the types of the received TLS records.
fn broken_peer(mut stream: TcpStream, wait_for: usize, message: [u8; 4]) -> Vec<u8> {
    stream.set_read_timeout(Some(LIMIT)).unwrap();
    let mut received = vec![0; wait_for];
    stream.read_exact(&mut received).unwrap();
    // In one write, because SChannel already fails after the header, and the
    // connection would be reset if the message arrived later.
    let record = [&[0x16, 3, 3, 0, 4], &message[..]].concat();
    stream.write_all(&record).unwrap();
    stream.read_to_end(&mut received).unwrap();

    let mut types = vec![];
    let mut rest = &received[..];
    while let [ty, _, _, len_0, len_1, body @ ..] = rest {
        types.push(*ty);
        rest = &body[u16::from_be_bytes([*len_0, *len_1]) as usize..];
    }
    types
}

const ALERT: u8 = 0x15;

/// The server gets an empty `ClientHello`.
async fn fail_accept(acceptor: &TlsAcceptor, flush: Flush) -> (io::Error, Vec<u8>) {
    let (listener, addr) = listen();
    let peer =
        thread::spawn(move || broken_peer(TcpStream::connect(addr).unwrap(), 0, [1, 0, 0, 0]));
    let stream = Buffered::new(accept(listener).await, flush);
    let res = timeout(LIMIT, acceptor.accept(stream)).await;
    let error = res.expect("the error must not wait").unwrap_err();
    (error, peer.join().unwrap())
}

/// The client gets an empty `ServerHello`.
async fn fail_connect(connector: &TlsConnector) -> Vec<u8> {
    let (listener, addr) = listen();
    let peer = thread::spawn(move || broken_peer(listener.accept().unwrap().0, 5, [2, 0, 0, 0]));
    let stream = Buffered::new(connect(addr).await, Flush::Works);
    let res = timeout(LIMIT, connector.connect("localhost", stream)).await;
    res.unwrap().unwrap_err();
    peer.join().unwrap()
}

async fn alerts(acceptor: TlsAcceptor, connector: TlsConnector) {
    let (error, records) = fail_accept(&acceptor, Flush::Works).await;
    assert_eq!(records.last(), Some(&ALERT), "server: {error}");
    let records = fail_connect(&connector).await;
    assert_eq!(records.last(), Some(&ALERT), "client");
}

/// The error of the handshake is returned even if the alert can't be sent.
async fn alert_not_sent(acceptor: TlsAcceptor) {
    let (expected, _) = fail_accept(&acceptor, Flush::Works).await;
    for flush in [Flush::Hangs, Flush::Fails] {
        let (error, records) = fail_accept(&acceptor, flush).await;
        assert_eq!(error.to_string(), expected.to_string());
        assert!(records.is_empty());
    }
}

/// Whether `native-tls` uses OpenSSL.
#[cfg(feature = "native-tls")]
const OPENSSL: bool = !cfg!(any(windows, target_vendor = "apple"));

/// The certificate and the key of the server.
#[cfg(feature = "native-tls")]
fn native_pem() -> &'static (String, String) {
    use std::sync::OnceLock;

    use rsa::pkcs8::EncodePrivateKey;

    // Generating a RSA key is slow.
    static PEM: OnceLock<(String, String)> = OnceLock::new();
    PEM.get_or_init(|| {
        let key = rsa::PrivateKey::new(&mut rand::rng(), 2048).unwrap();
        let key = key.to_pkcs8_der().unwrap();
        let key = rcgen::KeyPair::try_from(key.as_bytes()).unwrap();
        let cert = rcgen::CertificateParams::new(["localhost".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        (cert.pem(), key.serialize_pem())
    })
}

#[cfg(feature = "native-tls")]
#[allow(deprecated)] // On iOS, `from_pkcs8` is not implemented.
fn native() -> (TlsAcceptor, TlsConnector) {
    let (cert, key) = native_pem();
    let identity = native_tls::Identity::from_pkcs8(cert.as_bytes(), key.as_bytes()).unwrap();
    let root = native_tls::Certificate::from_pem(cert.as_bytes()).unwrap();
    let acceptor = native_tls::TlsAcceptor::builder(identity).build().unwrap();
    let connector = native_tls::TlsConnector::builder()
        .add_root_certificate(root)
        .build()
        .unwrap();
    (acceptor.into(), connector.into())
}

#[cfg(feature = "native-tls")]
#[cfg_attr(target_os = "ios", ignore)]
#[compio_macros::test]
async fn native_close_flushes() {
    let (acceptor, connector) = native();
    close_flushes(acceptor, connector).await;
}

#[cfg(feature = "native-tls")]
#[cfg_attr(target_os = "ios", ignore)]
#[compio_macros::test]
async fn native_close_again() {
    let (acceptor, connector) = native();
    // Only OpenSSL can write after it received `close_notify`.
    let reply: &[u8] = if OPENSSL { b"world!" } else { b"" };
    close_again(acceptor, connector, 3, reply).await;
}

// The `schannel` crate and Secure Transport don't write an alert here.
#[cfg(feature = "native-tls")]
#[cfg_attr(any(windows, target_vendor = "apple"), ignore)]
#[compio_macros::test]
async fn native_alerts() {
    let (acceptor, connector) = native();
    alerts(acceptor, connector).await;
}

#[cfg(feature = "native-tls")]
#[cfg_attr(target_os = "ios", ignore)]
#[compio_macros::test]
async fn native_alert_not_sent() {
    alert_not_sent(native().0).await;
}

#[cfg(feature = "rustls")]
fn rtls_config() -> (
    std::sync::Arc<rustls::ServerConfig>,
    std::sync::Arc<rustls::ClientConfig>,
) {
    use std::sync::Arc;

    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let key = rustls::pki_types::PrivateKeyDer::try_from(signing_key.serialize_der()).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap();
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (Arc::new(server), Arc::new(client))
}

/// A client for the server of [`native`]. Unlike `native-tls`, it reports an
/// error if the stream ends without `close_notify`.
#[cfg(all(feature = "native-tls", feature = "rustls"))]
fn strict_client() -> TlsConnector {
    use std::sync::Arc;

    use rustls::pki_types::{CertificateDer, pem::PemObject};

    let mut roots = rustls::RootCertStore::empty();
    let cert = CertificateDer::from_pem_slice(native_pem().0.as_bytes()).unwrap();
    roots.add(cert).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(client).into()
}

#[cfg(all(feature = "native-tls", feature = "rustls"))]
#[cfg_attr(target_os = "ios", ignore)]
#[compio_macros::test]
async fn native_close_notify() {
    close_flushes(native().0, strict_client()).await;
}

/// OpenSSL can't send `close_notify` after a write was cancelled, and `close()`
/// must not succeed then, no matter how often it is called.
#[cfg(all(feature = "native-tls", feature = "rustls"))]
#[cfg_attr(any(windows, target_vendor = "apple"), ignore)]
#[compio_macros::test]
async fn native_close_after_cancelled_write() {
    let (listener, addr) = listen();
    let (tx, rx) = futures_channel::oneshot::channel();
    let server = compio_runtime::spawn(async move {
        let stream = Buffered::new(accept(listener).await, Flush::Works);
        let mut stream = native().0.accept(stream).await.unwrap();
        // Fill the buffers of the socket.
        let data = vec![0; 1 << 16];
        while timeout(Duration::from_millis(200), async {
            stream.write_all(&data).await.unwrap();
            stream.flush().await.unwrap();
        })
        .await
        .is_ok()
        {}
        assert!(stream.write(&data).now_or_never().is_none());
        tx.send(()).unwrap();
        let mut closed = false;
        for _ in 0..3 {
            closed |= timeout(LIMIT, stream.close()).await.unwrap().is_ok();
        }
        closed
    });
    let stream = connect(addr).await;
    let mut stream = strict_client().connect("localhost", stream).await.unwrap();
    timeout(LIMIT, rx).await.unwrap().unwrap();
    let res = timeout(LIMIT, stream.read_to_end(&mut vec![])).await;
    let closed = timeout(LIMIT, server).await.unwrap().unwrap();
    assert_eq!(closed, res.unwrap().is_ok());
}

#[cfg(feature = "rustls")]
#[compio_macros::test]
async fn rtls_close() {
    let (server, client) = rtls_config();
    close_flushes(server.clone().into(), client.clone().into()).await;
    // `futures-rustls` shuts down the socket each time, and doing that twice
    // can discard the reply on FreeBSD.
    close_again(server.into(), client.into(), 1, b"world!").await;
}

#[cfg(feature = "rustls")]
#[compio_macros::test]
async fn rtls_alerts() {
    let (server, client) = rtls_config();
    alerts(server.into(), client.into()).await;
}

#[cfg(feature = "rustls")]
#[compio_macros::test]
async fn rtls_alert_not_sent() {
    alert_not_sent(rtls_config().0.into()).await;
}

/// The server has no application protocol in common with the client.
#[cfg(feature = "rustls")]
#[compio_macros::test]
async fn rtls_lazy_alert() {
    use std::sync::Arc;

    use compio_tls::LazyConfigAcceptor;

    let (_, client) = rtls_config();
    let mut client = Arc::unwrap_or_clone(client);
    client.alpn_protocols = vec![b"a".to_vec()];
    let (server, _) = rtls_config();
    let mut server = Arc::unwrap_or_clone(server);
    server.alpn_protocols = vec![b"b".to_vec()];

    let (listener, addr) = listen();
    let server = compio_runtime::spawn(async move {
        let stream = Buffered::new(accept(listener).await, Flush::Works);
        let start = LazyConfigAcceptor::new(Default::default(), stream);
        let start = start.await.unwrap_or_else(|e| panic!("{e}"));
        start.into_stream(Arc::new(server)).await.unwrap_err();
    });
    let connector = TlsConnector::from(Arc::new(client));
    let stream = connect(addr).await;
    let res = timeout(LIMIT, connector.connect("localhost", stream)).await;
    let error = res.unwrap().unwrap_err().to_string();
    assert!(error.contains("NoApplicationProtocol"), "{error}");
    timeout(LIMIT, server).await.unwrap().unwrap();
}

#[cfg(feature = "py-dynamic-openssl")]
fn py_ossl() -> (TlsAcceptor, TlsConnector) {
    use compio_py_dynamic_openssl::{SSLContext, pyo3};
    use pyo3::types::{PyDict, PyDictMethods};

    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let mut pem = tempfile::NamedTempFile::new().unwrap();
    pem.write_all((signing_key.serialize_pem() + &cert.pem()).as_bytes())
        .unwrap();

    pyo3::Python::initialize();
    pyo3::Python::attach(|py| {
        assert!(compio_py_dynamic_openssl::load_py(py).unwrap());
        let locals = PyDict::new(py);
        locals.set_item("pem", pem.path()).unwrap();
        py.run(
            cr#"
import ssl
client = ssl.create_default_context()
client.load_verify_locations(cafile=pem)
server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
server.load_cert_chain(certfile=pem)
"#,
            None,
            Some(&locals),
        )
        .unwrap();
        let context = |name| {
            let context = locals.get_item(name).unwrap().unwrap();
            SSLContext::try_from(context).unwrap()
        };
        (context("server").into(), context("client").into())
    })
}

#[cfg(feature = "py-dynamic-openssl")]
#[compio_macros::test]
async fn py_ossl_close() {
    let (acceptor, connector) = py_ossl();
    close_flushes(acceptor.clone(), connector.clone()).await;
    close_again(acceptor, connector, 3, b"world!").await;
}

#[cfg(feature = "py-dynamic-openssl")]
#[compio_macros::test]
async fn py_ossl_alerts() {
    let (acceptor, connector) = py_ossl();
    alerts(acceptor.clone(), connector).await;
    alert_not_sent(acceptor).await;
}
