//! `send_file` of the streams.

#![cfg(target_os = "freebsd")]

use std::{
    io::{ErrorKind, Read, Write},
    os::fd::AsFd,
    time::Duration,
};

use compio_driver::{SharedFd, ToSharedFd};
use compio_io::{AsyncReadExt, AsyncWriteExt};
use compio_net::{TcpListener, TcpStream, UnixStream};
use compio_runtime::time::timeout;

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i ^ (i >> 8) ^ (i >> 16)) as u8).collect()
}

fn file(data: &[u8]) -> SharedFd<std::fs::File> {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(data).unwrap();
    SharedFd::new(file)
}

async fn pair() -> (TcpStream, std::net::TcpStream) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    (stream, listener.accept().unwrap().0)
}

async fn send_all(stream: &TcpStream, file: &impl ToSharedFd<std::fs::File>, mut offset: u64) {
    loop {
        match stream.send_file(file, offset, usize::MAX).await.unwrap() {
            0 => break,
            n => offset += n as u64,
        }
    }
}

#[compio_macros::test]
async fn whole_file() {
    let expected = data(5_000_001);
    let (stream, mut peer) = pair().await;
    // The peer is slow at first, so the socket gets full.
    let reader = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        let mut buf = vec![];
        peer.read_to_end(&mut buf).unwrap();
        buf
    });
    send_all(&stream, &file(&expected), 0).await;
    stream.close().await.unwrap();
    assert!(reader.join().unwrap() == expected);
}

/// The data is in order together with usual writes, and the range is respected.
#[compio_macros::test]
async fn ranges() {
    let expected = data(10_000);
    let (mut stream, mut peer) = pair().await;
    let file = file(&expected);
    assert_eq!(stream.send_file(&file, 0, 0).await.unwrap(), 0);
    assert_eq!(stream.send_file(&file, 10_000, 1).await.unwrap(), 0);
    assert_eq!(stream.send_file(&file, 20_000, 1).await.unwrap(), 0);
    stream.write_all("head").await.0.unwrap();
    assert_eq!(stream.send_file(&file, 5000, 100).await.unwrap(), 100);
    stream.write_all("tail").await.0.unwrap();
    assert_eq!(stream.send_file(&file, 9_990, 100).await.unwrap(), 10);
    stream.send_file(&file, u64::MAX, 1).await.unwrap_err();
    stream.close().await.unwrap();
    let mut buf = vec![];
    peer.read_to_end(&mut buf).unwrap();
    assert_eq!(
        buf,
        [b"head", &expected[5000..5100], b"tail", &expected[9_990..]].concat()
    );
}

/// Many at once, which share the threads of the pool.
#[compio_macros::test]
async fn many() {
    let expected = data(1_000_000);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let file = file(&expected);
    let tasks = (0..32).map(|_| async {
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let send = async {
            send_all(&server, &file, 0).await;
            server.close().await.unwrap();
        };
        let (_, res) = futures_util::join!(send, client.read_to_end(vec![]));
        res.unwrap().1.len()
    });
    let lens = futures_util::future::join_all(tasks).await;
    assert_eq!(lens, vec![expected.len(); 32]);
}

#[compio_macros::test]
async fn unix_stream() {
    let expected = data(300_000);
    let (stream, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let stream = UnixStream::from_std(stream).unwrap();
    let reader = std::thread::spawn(move || {
        let mut buf = vec![];
        peer.read_to_end(&mut buf).unwrap();
        buf
    });
    let (file, mut offset) = (file(&expected), 0);
    while offset < expected.len() {
        offset += stream
            .send_file(&file, offset as u64, 100_000)
            .await
            .unwrap();
    }
    stream.close().await.unwrap();
    assert!(reader.join().unwrap() == expected);
}

/// It doesn't occupy a thread if the peer doesn't read, and can be dropped.
#[compio_macros::test]
async fn dropped() {
    let (stream, peer) = pair().await;
    let file = file(&data(20_000_000));
    let send = send_all(&stream, &file, 0);
    assert!(timeout(Duration::from_millis(100), send).await.is_err());
    drop(stream);
    drop(peer);
}

/// The error is returned, and the process isn't killed by `SIGPIPE`.
#[compio_macros::test]
async fn closed_peer() {
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    let (stream, peer) = pair().await;
    drop(peer);
    let file = file(&data(100_000));
    let err = loop {
        match stream.send_file(&file, 0, 100_000).await {
            Ok(n) => assert!(n > 0),
            Err(e) => break e,
        }
    };
    assert!(
        matches!(
            err.kind(),
            ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
        ),
        "{err:?}"
    );
    // It is the same after the first error.
    stream.send_file(&file, 0, 1).await.unwrap_err();
}

/// A pipe can't be sent.
#[compio_macros::test]
async fn not_a_file() {
    let (stream, _peer) = pair().await;
    let (rx, _tx) = std::io::pipe().unwrap();
    let rx = SharedFd::new(rx);
    assert!(rx.as_fd().try_clone_to_owned().is_ok());
    stream.send_file(&rx, 0, 1).await.unwrap_err();
}
