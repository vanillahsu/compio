use std::{net::Ipv6Addr, num::NonZeroU16};

use compio_io::{
    AsyncWriteExt,
    ancillary::{AncillaryBuf, ReturnFlags},
};
use compio_net::{TcpListener, TcpStream, UdpSocket, UnixListener, UnixStream};
use compio_runtime::io::{
    AsyncReadManaged, AsyncReadMulti,
    ancillary::{AsyncReadAncillaryManaged, AsyncReadAncillaryMulti},
};
use futures_util::{StreamExt, TryStreamExt};

#[compio_macros::test]
async fn test_tcp_read_buffer_pool() {
    let listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    assert_eq!(
        stream.read_managed(0).await.unwrap().unwrap().as_ref(),
        b"test"
    );
    let res = stream.read_managed(0).await;
    assert!(matches!(res, Ok(None)));
}

#[cfg_attr(windows, ignore)]
#[compio_macros::test]
async fn test_tcp_read_managed_with_ancillary() {
    let listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    let (buffer, _control, flags) = stream
        .read_managed_with_ancillary(0, AncillaryBuf::<64>::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buffer.as_ref(), b"test");
    assert_eq!(flags, ReturnFlags::empty());
}

#[compio_macros::test]
async fn test_udp_read_buffer_pool() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    connected.connect(addr).await.unwrap();
    let addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        listener.send_to(b"test", addr).await.unwrap();
    })
    .detach();

    assert_eq!(
        connected.recv_managed(0).await.unwrap().unwrap().as_ref(),
        b"test"
    );
}

#[compio_macros::test]
async fn test_udp_recv_from_buffer_pool() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let listener_addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let connected_addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        connected.send_to(b"test", listener_addr).await.unwrap();
    })
    .detach();

    let (buffer, addr) = listener.recv_from_managed(0).await.unwrap().unwrap();
    assert_eq!(buffer.as_ref(), b"test");
    assert_eq!(addr, connected_addr);
}

#[compio_macros::test]
async fn test_udp_recv_msg_buffer_pool() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let listener_addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let connected_addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        connected.send_to(b"test", listener_addr).await.unwrap();
    })
    .detach();

    let (buffer, _, addr, flags) = listener
        .recv_msg_managed(0, Vec::with_capacity(64))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buffer.as_ref(), b"test");
    assert_eq!(addr, connected_addr);
    assert_eq!(flags, ReturnFlags::empty());
}

#[compio_macros::test]
async fn test_uds_recv_buffer_pool() {
    let dir = tempfile::Builder::new()
        .prefix("compio-uds-buffer-pool-tests")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await.unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = UnixStream::connect(&sock_path).await.unwrap();

    assert_eq!(
        stream.read_managed(0).await.unwrap().unwrap().as_ref(),
        b"test"
    );
    assert!(matches!(stream.read_managed(0).await, Ok(None)));
}

#[cfg_attr(windows, ignore)]
#[compio_macros::test]
async fn test_uds_read_managed_with_ancillary() {
    let dir = tempfile::Builder::new()
        .prefix("compio-uds-anc-buf")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await.unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = UnixStream::connect(&sock_path).await.unwrap();

    let (buffer, _control, flags) = stream
        .read_managed_with_ancillary(0, AncillaryBuf::<64>::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buffer.as_ref(), b"test");
    assert_eq!(flags, ReturnFlags::empty());
}

#[compio_macros::test]
async fn test_tcp_recv_multi() {
    let listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    let buffer = stream.read_multi(0).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(buffer.len(), 1);
    assert_eq!(&*buffer[0], b"test");
}

#[compio_macros::test]
async fn test_udp_recv_multi() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    connected.connect(addr).await.unwrap();
    let addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        listener.send_to(b"test", addr).await.unwrap();
    })
    .detach();

    let buffer = connected.recv_multi(0).next().await.unwrap().unwrap();
    assert_eq!(&*buffer, b"test");
}

#[compio_macros::test]
async fn test_udp_recv_from_multi() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let server_addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        listener.send_to(b"test", addr).await.unwrap();
    })
    .detach();

    let result = connected.recv_from_multi().next().await.unwrap().unwrap();
    assert_eq!(result.data(), b"test");
    assert_eq!(result.addr().and_then(|a| a.as_socket()), Some(server_addr));
}

#[compio_macros::test]
async fn test_udp_recv_msg_multi() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let server_addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        listener.send_to(b"test", addr).await.unwrap();
    })
    .detach();

    let result = connected.recv_msg_multi(64).next().await.unwrap().unwrap();
    assert_eq!(result.data(), b"test");
    assert_eq!(result.addr().and_then(|a| a.as_socket()), Some(server_addr));
    assert_eq!(result.flags(), ReturnFlags::empty());
}

#[compio_macros::test(with_proactor(buffer_pool_buffer_len = 256))]
async fn test_udp_recv_msg_multi_truncated_datagram() {
    let listener = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let server_addr = listener.local_addr().unwrap();
    let connected = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = connected.local_addr().unwrap();

    compio_runtime::spawn(async move {
        listener.send_to(vec![0; 1024], addr).await.unwrap();
    })
    .detach();

    let result = connected.recv_msg_multi(64).next().await.unwrap().unwrap();
    assert_eq!(result.addr().and_then(|a| a.as_socket()), Some(server_addr));
    assert!(result.flags().contains(ReturnFlags::TRUNC));
}

#[compio_macros::test]
async fn test_uds_recv_multi() {
    let dir = tempfile::Builder::new()
        .prefix("compio-uds-recv-multi-tests")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await.unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = UnixStream::connect(&sock_path).await.unwrap();

    let buffer = stream.read_multi(0).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(buffer.len(), 1);
    assert_eq!(&*buffer[0], b"test");
}

/// Create two sockets. The first one has received "a", an empty datagram, and
/// "b" from the second one.
async fn udp_with_empty_datagram() -> (UdpSocket, UdpSocket) {
    let rx = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let tx = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    rx.connect(tx.local_addr().unwrap()).await.unwrap();
    tx.connect(rx.local_addr().unwrap()).await.unwrap();
    for data in ["a", "", "b"] {
        tx.send(data).await.unwrap();
    }
    (rx, tx)
}

#[compio_macros::test]
async fn test_udp_empty_datagram_managed() {
    let (rx, tx) = udp_with_empty_datagram().await;
    for data in ["a", "", "b"] {
        let buffer = rx.recv_managed(0).await.unwrap().unwrap();
        assert_eq!(&*buffer, data.as_bytes());
    }

    let (rx, tx2) = udp_with_empty_datagram().await;
    for data in ["a", "", "b"] {
        let (buffer, addr) = rx.recv_from_managed(0).await.unwrap().unwrap();
        assert_eq!(&*buffer, data.as_bytes());
        assert_eq!(addr, tx2.local_addr().unwrap());
    }

    let (rx, tx3) = udp_with_empty_datagram().await;
    for data in ["a", "", "b"] {
        let (buffer, _, addr, flags) = rx
            .recv_msg_managed(0, Vec::with_capacity(64))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&*buffer, data.as_bytes());
        assert_eq!(addr, tx3.local_addr().unwrap());
        assert_eq!(flags, ReturnFlags::empty());
    }
    drop(tx);
}

#[compio_macros::test]
async fn test_udp_empty_datagram_multi() {
    let (rx, _tx) = udp_with_empty_datagram().await;
    let mut stream = std::pin::pin!(rx.recv_multi(0));
    for data in ["a", "", "b"] {
        let buffer = stream.next().await.unwrap().unwrap();
        assert_eq!(&*buffer, data.as_bytes());
    }

    let (rx, tx) = udp_with_empty_datagram().await;
    let addr = tx.local_addr().unwrap();
    let mut stream = std::pin::pin!(rx.recv_from_multi());
    for data in ["a", "", "b"] {
        let result = stream.next().await.unwrap().unwrap();
        assert_eq!(result.data(), data.as_bytes());
        assert_eq!(result.addr().and_then(|a| a.as_socket()), Some(addr));
    }

    let (rx, tx) = udp_with_empty_datagram().await;
    let addr = tx.local_addr().unwrap();
    let mut stream = std::pin::pin!(rx.recv_msg_multi(64));
    for data in ["a", "", "b"] {
        let result = stream.next().await.unwrap().unwrap();
        assert_eq!(result.data(), data.as_bytes());
        assert_eq!(result.addr().and_then(|a| a.as_socket()), Some(addr));
        assert_eq!(result.flags(), ReturnFlags::empty());
    }
}

/// An empty datagram doesn't use up the buffers of the pool.
#[compio_macros::test(with_proactor(buffer_pool_size = NonZeroU16::new(2).unwrap()))]
async fn test_udp_many_empty_datagrams() {
    let rx = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let tx = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    tx.connect(rx.local_addr().unwrap()).await.unwrap();
    let mut stream = std::pin::pin!(rx.recv_multi(0));
    for _ in 0..100 {
        tx.send("").await.unwrap();
        assert!(stream.next().await.unwrap().unwrap().is_empty());
        tx.send("x").await.unwrap();
        assert_eq!(&*stream.next().await.unwrap().unwrap(), b"x");
    }
}

/// The stream ends when EOF is reached.
#[cfg_attr(windows, ignore)]
#[compio_macros::test]
async fn test_tcp_read_multi_with_ancillary() {
    let listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();

    compio_runtime::spawn(async move {
        let mut stream = listener.accept().await.unwrap().0;
        stream.write_all(b"test").await.unwrap();
    })
    .detach();

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let results = stream
        .read_multi_with_ancillary(64)
        .take(5)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].data(), b"test");
}

/// Some platforms return 0 bytes without an address in this case, others wait.
#[cfg(target_vendor = "apple")]
#[compio_macros::test]
async fn test_udp_shut_down() {
    use std::os::fd::AsFd;

    let (rx, _tx) = udp_with_empty_datagram().await;
    socket2::SockRef::from(&rx.as_fd())
        .shutdown(std::net::Shutdown::Read)
        .unwrap();
    assert!(rx.recv_from_managed(0).await.unwrap().is_none());
    let res = rx.recv_msg_managed(0, Vec::with_capacity(64)).await;
    assert!(res.unwrap().is_none());
}

/// More operations than buffers can wait for data.
#[compio_macros::test]
async fn test_more_receivers_than_buffers() {
    let listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut clients = Vec::new();
    let mut readers = Vec::new();
    let mut multi_readers = Vec::new();
    for i in 0..40u8 {
        clients.push(TcpStream::connect(addr).await.unwrap());
        let mut stream = listener.accept().await.unwrap().0;
        if i % 2 == 0 {
            readers.push(compio_runtime::spawn(async move {
                let buffer = stream.read_managed(0).await.unwrap().unwrap();
                buffer.to_vec()
            }));
        } else {
            multi_readers.push(compio_runtime::spawn(async move {
                let buffers = stream.read_multi(0).try_collect::<Vec<_>>().await.unwrap();
                buffers.iter().flat_map(|b| b.to_vec()).collect::<Vec<_>>()
            }));
        }
    }
    // All of them are waiting.
    compio_runtime::time::sleep(std::time::Duration::from_millis(20)).await;
    let mut readers = readers.into_iter();
    let mut multi_readers = multi_readers.into_iter();
    for (i, mut client) in clients.into_iter().enumerate() {
        client.write_all([i as u8; 3]).await.unwrap();
        client.close().await.unwrap();
        let reader = if i % 2 == 0 {
            readers.next()
        } else {
            multi_readers.next()
        };
        assert_eq!(reader.unwrap().await.unwrap(), [i as u8; 3]);
    }
}

#[cfg_attr(windows, ignore)]
#[compio_macros::test]
async fn test_more_udp_receivers_than_buffers() {
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let rx = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let addr = rx.local_addr().unwrap();
        let task = compio_runtime::spawn(async move {
            let mut stream = std::pin::pin!(rx.recv_msg_multi(64));
            stream.next().await.unwrap().unwrap().data().to_vec()
        });
        tasks.push((addr, task));
    }
    compio_runtime::time::sleep(std::time::Duration::from_millis(20)).await;
    let tx = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    for (addr, task) in tasks {
        tx.send_to("test", addr).await.unwrap();
        assert_eq!(task.await.unwrap(), b"test");
    }
}
