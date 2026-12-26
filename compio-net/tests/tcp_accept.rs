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
