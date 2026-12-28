//! `copy_bidirectional` between connections that don't end gracefully.

use std::{io::ErrorKind, time::Duration};

use compio_io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, util::copy_bidirectional};
use compio_net::{TcpListener, TcpStream};
use compio_runtime::{
    spawn,
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(10);

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    (a, listener.accept().await.unwrap().0)
}

/// One side is reset while the other one is idle.
#[compio_macros::test]
async fn reset_while_idle() {
    for first in [true, false] {
        let (client, proxy_a) = pair().await;
        let (server, proxy_b) = pair().await;
        let (reset, mut idle) = if first {
            (client, server)
        } else {
            (server, client)
        };
        let proxy = spawn(copy_bidirectional(proxy_a, proxy_b));
        sleep(Duration::from_millis(50)).await;
        reset.set_zero_linger().unwrap();
        reset.close().await.unwrap();

        let (a, b) = timeout(LIMIT, proxy)
            .await
            .expect("the copy should stop")
            .unwrap();
        assert_eq!(a.unwrap_err().kind(), ErrorKind::ConnectionReset);
        assert_eq!(b.unwrap_err().kind(), ErrorKind::ConnectionReset);
        // The other side is closed.
        let (_, buf) = idle.read_to_end(vec![]).await.unwrap();
        assert!(buf.is_empty());
    }
}

/// The end of one direction doesn't stop the other one.
#[compio_macros::test]
async fn half_close() {
    let (mut client, proxy_a) = pair().await;
    let (mut server, proxy_b) = pair().await;
    let proxy = spawn(copy_bidirectional(proxy_a, proxy_b));

    client.write_all(b"request").await.unwrap();
    client.shutdown().await.unwrap();
    let (_, request) = server.read_to_end(vec![]).await.unwrap();
    assert_eq!(request, b"request");

    sleep(Duration::from_millis(50)).await;
    let data = vec![7; 1 << 20];
    let send = spawn(async move {
        let (_, data) = server.write_all(data).await.unwrap();
        server.shutdown().await.unwrap();
        data
    });
    let (_, response) = client.read_to_end(vec![]).await.unwrap();
    assert!(send.await.unwrap() == response);
    let (a, b) = timeout(LIMIT, proxy).await.unwrap().unwrap();
    assert_eq!((a.unwrap(), b.unwrap()), (7, 1 << 20));
}
