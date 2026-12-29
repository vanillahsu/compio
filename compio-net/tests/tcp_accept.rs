use compio_net::{TcpListener, TcpStream, ToSocketAddrsAsync};
use compio_runtime::ResumeUnwind;

async fn test_impl(addr: impl ToSocketAddrsAsync) {
    let listener = TcpListener::bind(addr).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = compio_runtime::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        socket
    });
    let cli = TcpStream::connect(&addr).await.unwrap();
    let srv = task.await.resume_unwind().expect("shouldn't be cancelled");
    assert_eq!(cli.local_addr().unwrap(), srv.peer_addr().unwrap());
}

macro_rules! test_accept {
    ($(($ident:ident, $target:expr),)*) => {
        $(
            #[compio_macros::test]
            async fn $ident() {
                println!("Testing {}...", stringify!($ident));
                test_impl($target).await;
            }
        )*
    };
}

test_accept! {
    (ip_str, "127.0.0.1:0"),
    (host_str, "localhost:0"),
    (socket_addr, "127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap()),
    (str_port_tuple, ("127.0.0.1", 0)),
    (ip_port_tuple, ("127.0.0.1".parse::<std::net::IpAddr>().unwrap(), 0)),
}

/// The connections should be distributed among the listeners.
#[cfg(target_os = "freebsd")]
#[compio_macros::test]
async fn reuseport_lb() {
    use std::time::Duration;

    use compio_net::TcpSocket;
    use compio_runtime::time::timeout;

    let mut addr = "127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap();
    let mut listeners = Vec::new();
    for _ in 0..2 {
        let socket = TcpSocket::new_v4().await.unwrap();
        assert!(!socket.reuseport_lb().unwrap());
        socket.set_reuseport_lb(true).unwrap();
        assert!(socket.reuseport_lb().unwrap());
        socket.bind(addr).await.unwrap();
        addr = socket.local_addr().unwrap();
        listeners.push(socket.listen(128).await.unwrap());
    }

    let mut clients = Vec::new();
    for _ in 0..64 {
        clients.push(TcpStream::connect(addr).await.unwrap());
    }
    for listener in &listeners {
        timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("no connection for the listener")
            .unwrap();
    }
}

/// It returns an error instead of waiting.
#[cfg(unix)]
#[compio_macros::test]
async fn not_listening() {
    use std::time::Duration;

    use compio_runtime::time::timeout;

    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let listener = TcpListener::from_std(std::os::fd::OwnedFd::from(socket).into()).unwrap();
    timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap_err();
}

/// Shutting down the listener ends the pending accept.
#[cfg(target_os = "freebsd")]
#[compio_macros::test]
async fn shutdown_listener() {
    use std::time::Duration;

    use compio_runtime::time::{sleep, timeout};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let accept = compio_runtime::spawn({
        let listener = listener.clone();
        async move { listener.accept().await.map(|_| ()) }
    });
    sleep(Duration::from_millis(20)).await;
    // It returns an error, because the listener is not connected.
    socket2::SockRef::from(&listener)
        .shutdown(std::net::Shutdown::Both)
        .ok();
    let res = timeout(Duration::from_secs(5), accept).await.unwrap();
    assert_eq!(
        res.unwrap().unwrap_err().kind(),
        std::io::ErrorKind::ConnectionAborted
    );
}

/// The same as above, but the listener is shut down before the accept, while a
/// client is waiting.
#[cfg(target_os = "freebsd")]
#[compio_macros::test]
async fn shutdown_listener_with_client() {
    use std::time::Duration;

    use compio_runtime::time::timeout;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    socket2::SockRef::from(&listener)
        .shutdown(std::net::Shutdown::Both)
        .ok();
    let mut errors = 0;
    for _ in 0..2 {
        let res = timeout(Duration::from_secs(5), listener.accept()).await;
        errors += res.unwrap().is_err() as u32;
    }
    assert_eq!(errors, 1);
}

/// A client that resets its connection before it is accepted doesn't stop the
/// server.
#[cfg(unix)]
#[compio_macros::test]
async fn reset_before_accept() {
    use std::{pin::pin, time::Duration};

    use compio_runtime::time::timeout;
    use futures_util::StreamExt;

    const TIMEOUT: Duration = Duration::from_secs(5);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connect = |resets| {
        for _ in 0..resets {
            let client = std::net::TcpStream::connect(addr).unwrap();
            socket2::SockRef::from(&client)
                .set_linger(Some(Duration::ZERO))
                .unwrap();
        }
        std::net::TcpStream::connect(addr).unwrap()
    };

    let client = connect(3);
    timeout(TIMEOUT, async {
        // Some platforms return the closed connections.
        while listener.accept().await.unwrap().1 != client.local_addr().unwrap() {}
    })
    .await
    .unwrap();

    let mut incoming = pin!(listener.incoming());
    let client = connect(3);
    timeout(TIMEOUT, async {
        loop {
            let stream = incoming.next().await.unwrap().unwrap();
            if stream
                .peer_addr()
                .is_ok_and(|addr| addr == client.local_addr().unwrap())
            {
                break;
            }
        }
    })
    .await
    .unwrap();
}

/// With kqueue, the listener remembers that there is no other client, and the
/// next accept waits for an event first. No client or error may be missed.
#[cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "dragonfly"
))]
mod hint {
    use std::{
        future::{Future, poll_fn},
        net::{SocketAddr, TcpStream},
        pin::{Pin, pin},
        task::Poll,
        time::Duration,
    };

    use compio_net::TcpListener;
    use compio_runtime::time::{sleep, timeout};
    use futures_util::{Stream, StreamExt, stream};

    const TIMEOUT: Duration = Duration::from_secs(5);

    type Clients<'a> = Pin<Box<dyn Stream<Item = SocketAddr> + 'a>>;

    fn accept(listener: &TcpListener) -> Clients<'_> {
        Box::pin(stream::unfold((), move |_| async move {
            Some((listener.accept().await.unwrap().1, ()))
        }))
    }

    fn incoming(listener: &TcpListener) -> Clients<'_> {
        Box::pin(
            listener
                .incoming()
                .map(|stream| stream.unwrap().peer_addr().unwrap()),
        )
    }

    async fn bind() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        (listener, addr)
    }

    /// The number of clients which could be accepted.
    fn queued(listener: &TcpListener) -> usize {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

        let mut event: libc::kevent = unsafe { std::mem::zeroed() };
        event.ident = listener.as_raw_fd() as _;
        event.filter = libc::EVFILT_READ;
        event.flags = libc::EV_ADD;
        let timeout = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let kq = unsafe { OwnedFd::from_raw_fd(libc::kqueue()) };
        let change = event;
        let n = unsafe { libc::kevent(kq.as_raw_fd(), &change, 1, &mut event, 1, &timeout) };
        assert!(n >= 0, "{}", std::io::Error::last_os_error());
        if n == 0 { 0 } else { event.data as usize }
    }

    /// Connect, and wait until there are `count` clients to accept. The client
    /// may be connected a bit earlier than that.
    async fn connect(listener: &TcpListener, addr: SocketAddr, count: usize) -> TcpStream {
        let client = TcpStream::connect(addr).unwrap();
        timeout(TIMEOUT, async {
            while queued(listener) < count {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        client
    }

    async fn poll_once<T>(fut: impl Future<Output = T>) -> Poll<T> {
        let mut fut = pin!(fut);
        poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await
    }

    async fn next(clients: &mut Clients<'_>) -> SocketAddr {
        timeout(TIMEOUT, clients.next()).await.unwrap().unwrap()
    }

    /// Accept a client which comes after the accept, so there are no others.
    async fn drain(clients: &mut Clients<'_>, addr: SocketAddr) {
        assert!(poll_once(clients.next()).await.is_pending());
        let client = TcpStream::connect(addr).unwrap();
        assert_eq!(next(clients).await, client.local_addr().unwrap());
    }

    async fn test_waits_first(clients: for<'a> fn(&'a TcpListener) -> Clients<'a>) {
        let (listener, addr) = bind().await;
        let mut clients = clients(&listener);

        // Nothing is known about a new listener, so it tries first.
        let client = connect(&listener, addr, 1).await;
        let peer = poll_once(clients.next()).await;
        assert_eq!(peer, Poll::Ready(Some(client.local_addr().unwrap())));

        drain(&mut clients, addr).await;

        // It waits for the event, although there is a client.
        let client = connect(&listener, addr, 1).await;
        assert!(poll_once(clients.next()).await.is_pending());
        assert_eq!(next(&mut clients).await, client.local_addr().unwrap());
    }

    #[compio_macros::test]
    async fn accept_waits_first() {
        test_waits_first(accept).await;
    }

    #[compio_macros::test]
    async fn incoming_waits_first() {
        test_waits_first(incoming).await;
    }

    async fn test_bursts(clients: for<'a> fn(&'a TcpListener) -> Clients<'a>) {
        let (listener, addr) = bind().await;
        let mut clients = clients(&listener);
        for burst in [1, 3, 1, 1, 16, 2, 1, 5] {
            drain(&mut clients, addr).await;
            let mut expected = Vec::new();
            let mut sockets = Vec::new();
            for i in 0..burst {
                let client = connect(&listener, addr, i + 1).await;
                expected.push(client.local_addr().unwrap());
                sockets.push(client);
            }
            let mut peers = Vec::new();
            for i in 0..burst {
                // The event tells that there are more. macOS also counts those
                // which can't be accepted yet.
                if i == 1 && cfg!(not(target_vendor = "apple")) {
                    let peer = poll_once(clients.next()).await;
                    let Poll::Ready(Some(peer)) = peer else {
                        panic!("it should not wait");
                    };
                    peers.push(peer);
                } else {
                    peers.push(next(&mut clients).await);
                }
            }
            peers.sort();
            expected.sort();
            assert_eq!(peers, expected);
            assert!(poll_once(clients.next()).await.is_pending());
        }
    }

    #[compio_macros::test]
    async fn accept_bursts() {
        test_bursts(accept).await;
    }

    #[compio_macros::test]
    async fn incoming_bursts() {
        test_bursts(incoming).await;
    }

    /// The error is not missed if the listener is shut down while nobody waits.
    #[cfg(target_os = "freebsd")]
    #[compio_macros::test]
    async fn shutdown() {
        for incoming in [false, true] {
            for with_client in [false, true] {
                let (listener, addr) = bind().await;
                drain(&mut accept(&listener), addr).await;
                let _client = match with_client {
                    true => Some(connect(&listener, addr, 1).await),
                    false => None,
                };
                socket2::SockRef::from(&listener)
                    .shutdown(std::net::Shutdown::Both)
                    .ok();
                let res = timeout(TIMEOUT, async {
                    if incoming {
                        listener.incoming().next().await.unwrap().map(|_| ())
                    } else {
                        listener.accept().await.map(|_| ())
                    }
                })
                .await
                .unwrap();
                assert_eq!(
                    res.unwrap_err().kind(),
                    std::io::ErrorKind::ConnectionAborted
                );
            }
        }
    }

    /// The error is not taken for a client which is gone, no matter how many
    /// clients are waiting.
    #[cfg(target_os = "freebsd")]
    #[compio_macros::test]
    async fn shutdown_while_busy() {
        for resets in [false, true] {
            for count in 0..20 {
                let (listener, addr) = bind().await;
                let (accepted, wait) = std::sync::mpsc::channel::<()>();
                let thread = std::thread::spawn(move || {
                    let connect = || {
                        let client = TcpStream::connect(addr).unwrap();
                        if resets {
                            socket2::SockRef::from(&client)
                                .set_linger(Some(Duration::ZERO))
                                .unwrap();
                        }
                        client
                    };
                    let clients: Vec<_> = (0..40).map(|_| connect()).collect();
                    // Close them while the listener is shut down.
                    wait.recv().ok();
                    drop(clients);
                });
                for _ in 0..count {
                    timeout(TIMEOUT, listener.accept()).await.unwrap().unwrap();
                }
                drop(accepted);
                socket2::SockRef::from(&listener)
                    .shutdown(std::net::Shutdown::Both)
                    .ok();
                timeout(TIMEOUT, async { while listener.accept().await.is_ok() {} })
                    .await
                    .expect("the error is lost");
                thread.join().unwrap();
            }
        }
    }

    /// Clients which are gone don't delay the others, even if there are many of
    /// them.
    #[compio_macros::test]
    async fn many_resets() {
        let (listener, addr) = bind().await;
        drain(&mut accept(&listener), addr).await;
        let resets: Vec<_> = (0..100)
            .map(|_| {
                let client = TcpStream::connect(addr).unwrap();
                socket2::SockRef::from(&client)
                    .set_linger(Some(Duration::ZERO))
                    .unwrap();
                client
            })
            .collect();
        drop(resets);
        let client = connect(&listener, addr, 1).await;
        timeout(TIMEOUT, async {
            // macOS returns the closed connections.
            while listener.accept().await.unwrap().1 != client.local_addr().unwrap() {}
        })
        .await
        .unwrap();
    }

    /// The client is gone before the event is handled, and the next one is
    /// accepted.
    #[compio_macros::test]
    async fn reset() {
        let (listener, addr) = bind().await;
        drain(&mut accept(&listener), addr).await;
        let client = connect(&listener, addr, 1).await;
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        let client = TcpStream::connect(addr).unwrap();
        timeout(TIMEOUT, async {
            // macOS returns the closed connection.
            while listener.accept().await.unwrap().1 != client.local_addr().unwrap() {}
        })
        .await
        .unwrap();
    }

    /// A cancelled accept doesn't lose the client.
    #[compio_macros::test]
    async fn cancel() {
        let (listener, addr) = bind().await;
        let mut clients = accept(&listener);
        for _ in 0..3 {
            drain(&mut clients, addr).await;
            assert!(poll_once(listener.accept()).await.is_pending());
            let client = connect(&listener, addr, 1).await;
            assert!(poll_once(listener.accept()).await.is_pending());
            assert_eq!(next(&mut clients).await, client.local_addr().unwrap());
        }
    }
}
