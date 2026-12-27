//! The kernel limits the number of buffers in one call. A stream should do a
//! short transfer if there are more, but a datagram can't be split.

#![cfg(unix)]

use std::time::Duration;

use compio_buf::BufResult;
use compio_io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use compio_net::{TcpListener, TcpStream, UdpSocket};
use compio_runtime::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(10);
const COUNT: usize = 3000;

fn data() -> Vec<u8> {
    (0..COUNT * 4).map(|i| (i % 251) as u8).collect()
}

fn bufs(count: usize) -> Vec<Vec<u8>> {
    data().chunks(4).take(count).map(<[u8]>::to_vec).collect()
}

fn empty_bufs(count: usize) -> Vec<Vec<u8>> {
    (0..count).map(|_| Vec::with_capacity(1)).collect()
}

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (client, server)
}

#[compio_macros::test]
async fn write_stream() {
    let (mut tx, mut rx) = pair().await;
    let (len, _) = tx.write_vectored(bufs(COUNT)).await.unwrap();
    assert!(len > 0);
    let (_, buf) = rx.read_exact(Vec::with_capacity(len)).await.unwrap();
    assert!(buf == data()[..len]);

    timeout(TIMEOUT, async {
        tx.write_vectored_all(bufs(COUNT)).await.unwrap();
        let (_, buf) = rx.read_exact(Vec::with_capacity(COUNT * 4)).await.unwrap();
        assert!(buf == data());
    })
    .await
    .unwrap();
}

#[compio_macros::test]
async fn read_stream() {
    let (mut tx, mut rx) = pair().await;
    // Both when the data is there already and when it is waited for.
    for _ in 0..3 {
        let writer = compio_runtime::spawn(async move {
            tx.write_all(data()).await.unwrap();
            tx
        });
        let mut received = vec![];
        while received.len() < COUNT * 4 {
            let bufs = empty_bufs(COUNT);
            let BufResult(res, bufs) = timeout(TIMEOUT, rx.read_vectored(bufs))
                .await
                .expect("never completes");
            assert!(res.unwrap() > 0);
            received.extend(bufs.concat());
        }
        assert!(received == data());
        tx = writer.await.unwrap();
    }
}

#[compio_macros::test]
async fn send_datagram() {
    let rx = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let tx = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    tx.connect(rx.local_addr().unwrap()).await.unwrap();
    // It should not be cut off.
    tx.send_vectored(bufs(1025)).await.0.unwrap_err();
    tx.send_vectored(bufs(1024)).await.0.unwrap();
    let (len, _) = rx.recv(Vec::with_capacity(8192)).await.unwrap();
    assert_eq!(len, 4096);
}
