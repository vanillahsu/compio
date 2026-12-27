use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use compio_io::AsyncWriteExt;
use compio_net::UdpSocket;
use compio_quic::{
    ClientBuilder, ConnectError, Connection, ConnectionError, Endpoint, EndpointConfig,
    TransportConfig,
};
use compio_runtime::time::{sleep, timeout};
use futures_util::{future::join_all, join};
use socket2::{Domain, Protocol, Socket, Type};

mod common;
use common::{config_pair, subscribe};

#[compio_macros::test]
async fn handshake_timeout() {
    let _guard = subscribe();

    let endpoint = Endpoint::client("127.0.0.1:0").await.unwrap();

    const IDLE_TIMEOUT: Duration = Duration::from_millis(100);

    let mut transport_config = TransportConfig::default();
    transport_config
        .max_idle_timeout(Some(IDLE_TIMEOUT.try_into().unwrap()))
        .initial_rtt(Duration::from_millis(10));
    let mut client_config = ClientBuilder::new_with_no_server_verification().build();
    client_config.transport_config(Arc::new(transport_config));

    let connecting = endpoint
        .connect(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
            "localhost",
            Some(client_config),
        )
        .unwrap();

    // The idle timer starts on first transmit, after synchronous TLS key
    // generation.
    let start = Instant::now();
    match connecting.await {
        Err(ConnectionError::TimedOut) => {}
        Err(e) => panic!("unexpected error: {e:?}"),
        Ok(_) => panic!("unexpected success"),
    }
    let dt = start.elapsed();
    assert!(dt > IDLE_TIMEOUT && dt < 2 * IDLE_TIMEOUT);

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn close_endpoint() {
    let _guard = subscribe();

    let endpoint = ClientBuilder::new_with_no_server_verification()
        .bind("127.0.0.1:0")
        .await
        .unwrap();

    let conn = endpoint
        .connect(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
            "localhost",
            None,
        )
        .unwrap();
    endpoint.close(0u32.into(), b"");
    match conn.await {
        Err(ConnectionError::LocallyClosed) => (),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => {
            panic!("unexpected success");
        }
    }

    endpoint.shutdown().await.unwrap();
}

async fn endpoint() -> Endpoint {
    let (server_config, client_config) = config_pair(None);
    let mut endpoint = Endpoint::server("127.0.0.1:0", server_config)
        .await
        .unwrap();
    endpoint.default_client_config = Some(client_config);
    endpoint
}

#[compio_macros::test]
async fn read_after_close() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    const MSG: &[u8] = b"goodbye!";

    join!(
        async {
            let conn = endpoint.wait_incoming().await.unwrap().await.unwrap();
            let mut s = conn.open_uni().unwrap();
            s.write_all(MSG).await.unwrap();
            s.finish().unwrap();
            // Wait for the stream to be closed, one way or another.
            let _ = s.stopped().await;
        },
        async {
            let conn = endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap();
            let mut recv = conn.accept_uni().await.unwrap();
            let (_, buf) = recv.read_to_end(vec![]).await.unwrap();
            assert_eq!(buf, MSG);
        },
    );

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn read_to_end_into_short_capacity() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    const MSG: &[u8] = b"longer than the capacity";

    join!(
        async {
            let conn = endpoint.wait_incoming().await.unwrap().await.unwrap();
            let mut s = conn.open_uni().unwrap();
            s.write_all(MSG).await.unwrap();
            s.finish().unwrap();
            let _ = s.stopped().await;
        },
        async {
            let conn = endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap();
            let mut recv = conn.accept_uni().await.unwrap();
            let (_, buf) = recv.read_to_end(Vec::with_capacity(10)).await.unwrap();
            assert_eq!(buf, MSG);
        },
    );

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn close_after_poll_stopped_loses_nothing() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    // Larger than what one flight can carry, so data is still unacknowledged
    // when `finish` returns.
    let msg: Vec<u8> = (0..=255u8).cycle().take(4 << 20).collect();

    join!(
        async {
            let conn = endpoint.wait_incoming().await.unwrap().await.unwrap();
            let mut s = conn.open_uni().unwrap();
            s.write_all(msg.clone()).await.unwrap();
            s.finish().unwrap();
            let stopped = std::future::poll_fn(|cx| s.poll_stopped(cx)).await;
            assert!(matches!(stopped, Ok(None)), "{stopped:?}");
            conn.close(0u32.into(), b"done");
        },
        async {
            let conn = endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap();
            let mut recv = conn.accept_uni().await.unwrap();
            let (_, buf) = recv.read_to_end(vec![]).await.unwrap();
            assert_eq!(buf.len(), msg.len());
            assert!(buf == msg);
        },
    );

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn export_keying_material() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    let (conn1, conn2) = join!(
        async {
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap()
        },
        async { endpoint.wait_incoming().await.unwrap().await.unwrap() },
    );
    let mut buf1 = [0u8; 64];
    let mut buf2 = [0u8; 64];
    conn1
        .export_keying_material(&mut buf1, b"qaq", b"qwq")
        .unwrap();
    conn2
        .export_keying_material(&mut buf2, b"qaq", b"qwq")
        .unwrap();
    assert_eq!(buf1, buf2);

    drop(conn1);
    drop(conn2);

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn zero_rtt() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    const MSG0: &[u8] = b"zero";
    const MSG1: &[u8] = b"one";

    join!(
        async {
            for _ in 0..2 {
                let mut connecting = endpoint.wait_incoming().await.unwrap().accept().unwrap();
                // The ClientHello can span multiple packets. Wait for the
                // client's stream limits before opening a 0.5-RTT stream.
                connecting.handshake_data().await.unwrap();
                let conn = connecting.into_0rtt().unwrap();
                join!(
                    async {
                        while let Ok(mut recv) = conn.accept_uni().await {
                            let (_, buf) = recv.read_to_end(vec![]).await.unwrap();
                            assert_eq!(buf, MSG0);
                        }
                    },
                    async {
                        let mut send = conn.open_uni().unwrap();
                        send.write_all(MSG0).await.unwrap();
                        send.finish().unwrap();
                        conn.accepted_0rtt().await.unwrap();
                        let mut send = conn.open_uni().unwrap();
                        send.write_all(MSG1).await.unwrap();
                        send.finish().unwrap();
                        // no need to wait for the stream to be closed due to
                        // the `while` loop above
                    },
                );
            }
        },
        async {
            {
                let conn = endpoint
                    .connect(endpoint.local_addr().unwrap(), "localhost", None)
                    .unwrap()
                    .into_0rtt()
                    .unwrap_err()
                    .await
                    .unwrap();

                let mut recv = conn.accept_uni().await.unwrap();
                let (_, mut buf) = recv.read_to_end(vec![]).await.expect("read_to_end");
                assert_eq!(buf, MSG0);

                buf.clear();
                let mut recv = conn.accept_uni().await.unwrap();
                let (_, buf) = recv.read_to_end(buf).await.expect("read_to_end");
                assert_eq!(buf, MSG1);
            }

            let conn = endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .into_0rtt()
                .unwrap();

            let mut send = conn.open_uni().unwrap();
            send.write_all(MSG0).await.unwrap();
            send.finish().unwrap();

            let mut recv = conn.accept_uni().await.unwrap();
            let (_, mut buf) = recv.read_to_end(vec![]).await.expect("read_to_end");
            assert_eq!(buf, MSG0);

            assert!(conn.accepted_0rtt().await.unwrap());

            buf.clear();
            let mut recv = conn.accept_uni().await.unwrap();
            let (_, buf) = recv.read_to_end(buf).await.expect("read_to_end");
            assert_eq!(buf, MSG1);
        },
    );

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn two_datagram_readers() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    const MSG1: &[u8] = b"one";
    const MSG2: &[u8] = b"two";

    let (conn1, conn2) = join!(
        async {
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap()
        },
        async { endpoint.wait_incoming().await.unwrap().await.unwrap() },
    );

    let (tx, rx) = flume::bounded::<()>(1);

    let (a, b, _) = join!(
        async {
            let x = conn1.recv_datagram().await.unwrap();
            let _ = tx.try_send(());
            x
        },
        async {
            let x = conn1.recv_datagram().await.unwrap();
            let _ = tx.try_send(());
            x
        },
        async {
            conn2.send_datagram(MSG1.into()).unwrap();
            rx.recv_async().await.unwrap();
            conn2.send_datagram_wait(MSG2.into()).await.unwrap();
        }
    );

    assert!(a == MSG1 || b == MSG1);
    assert!(a == MSG2 || b == MSG2);

    drop(conn1);
    drop(conn2);

    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn try_recv_datagram() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    const MSG1: &[u8] = b"one";
    const MSG2: &[u8] = b"two";

    let (conn1, conn2) = join!(
        async {
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap()
        },
        async { endpoint.wait_incoming().await.unwrap().await.unwrap() },
    );

    conn1.send_datagram_wait(MSG1.into()).await.unwrap();
    conn1.send_datagram_wait(MSG2.into()).await.unwrap();

    assert_eq!(conn2.recv_datagram().await.unwrap(), MSG1);
    assert_eq!(conn2.try_recv_datagram().unwrap().unwrap(), MSG2);

    drop(conn1);
    drop(conn2);

    endpoint.shutdown().await.unwrap();
}

/// Regression test for #1069: an empty UDP datagram must not panic the
/// endpoint worker (`chunk size must be non-zero`).
#[compio_macros::test]
async fn empty_udp_packet_does_not_panic() {
    let _guard = subscribe();

    let (server_config, client_config) = config_pair(None);
    let server = Endpoint::server("127.0.0.1:0", server_config)
        .await
        .unwrap();
    let server_addr = server.local_addr().unwrap();

    // Send an empty UDP datagram to the QUIC endpoint.
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    socket.send_to([], server_addr).await.unwrap();

    // Give the endpoint worker a moment to process the datagram, then
    // verify it is still healthy by completing a normal handshake.
    compio_runtime::time::sleep(Duration::from_millis(50)).await;

    let client = Endpoint::client("127.0.0.1:0").await.unwrap();
    let (server_conn, client_conn) = join!(
        async { server.wait_incoming().await.unwrap().await.unwrap() },
        async {
            client
                .connect(server_addr, "localhost", Some(client_config))
                .unwrap()
                .await
                .unwrap()
        },
    );

    drop(server_conn);
    drop(client_conn);
    client.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn accepted_0rtt_wakes_all() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    let (waiters, conn) = join!(
        async {
            let connecting = endpoint.wait_incoming().await.unwrap().accept().unwrap();
            let conn = connecting.into_0rtt().unwrap();
            // Separate tasks, as each has its own waker.
            let waiters = (0..3).map(|_| {
                let conn = conn.clone();
                compio_runtime::spawn(async move { conn.accepted_0rtt().await })
            });
            timeout(Duration::from_secs(5), join_all(waiters)).await
        },
        async {
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost", None)
                .unwrap()
                .await
                .unwrap()
        },
    );
    for res in waiters.expect("a waiter was not woken") {
        res.unwrap().unwrap();
    }

    drop(conn);
    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn accepted_0rtt_wakes_all_on_close() {
    let _guard = subscribe();

    let endpoint = endpoint().await;

    let connecting = endpoint
        .connect(endpoint.local_addr().unwrap(), "localhost", None)
        .unwrap();
    // Keeps the client's handshake from completing.
    let incoming = endpoint.wait_incoming().await.unwrap();
    let conn = incoming.accept().unwrap().into_0rtt().unwrap();
    drop(connecting);

    let waiters = (0..3)
        .map(|_| {
            let conn = conn.clone();
            compio_runtime::spawn(async move { conn.accepted_0rtt().await })
        })
        .collect::<Vec<_>>();
    // Let every task register before closing.
    sleep(Duration::from_millis(20)).await;
    conn.close(0u32.into(), b"");

    let results = timeout(Duration::from_secs(5), join_all(waiters))
        .await
        .expect("a waiter was not woken");
    for res in results {
        res.unwrap().unwrap_err();
    }

    drop(conn);
    endpoint.shutdown().await.unwrap();
}

#[compio_macros::test]
async fn connect_ipv4_with_only_v6() {
    let _guard = subscribe();

    let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP)).unwrap();
    socket.set_only_v6(true).unwrap();
    socket
        .bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)).into())
        .unwrap();
    let endpoint = Endpoint::new(
        UdpSocket::from_std(socket.into()).unwrap(),
        EndpointConfig::default(),
        None,
        Some(ClientBuilder::new_with_no_server_verification().build()),
    )
    .unwrap();

    for ip in [
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
    ] {
        let addr = SocketAddr::new(ip, 1);
        match endpoint.connect(addr, "localhost", None) {
            Err(ConnectError::InvalidRemoteAddress(remote)) => assert_eq!(remote, addr),
            res => panic!("unexpected result: {res:?}"),
        }
    }
    let ipv6 = (Ipv6Addr::LOCALHOST, 1).into();
    drop(endpoint.connect(ipv6, "localhost", None).unwrap());

    endpoint.shutdown().await.unwrap();
}

/// Connects from `[::]:0` to `server_ip`, sends until `done` and returns the
/// MTU.
async fn dual_stack_mtu(server_ip: IpAddr, done: impl Fn(&Connection) -> bool) -> u16 {
    let (server_config, client_config) = config_pair(None);
    let server = Endpoint::server((server_ip, 0), server_config)
        .await
        .unwrap();
    let client = Endpoint::client("[::]:0").await.unwrap();

    let (server_conn, client_conn) = timeout(Duration::from_secs(10), async {
        let (server_conn, client_conn) = join!(
            async { server.wait_incoming().await.unwrap().await.unwrap() },
            async {
                client
                    .connect(
                        server.local_addr().unwrap(),
                        "localhost",
                        Some(client_config),
                    )
                    .unwrap()
                    .await
                    .unwrap()
            },
        );
        while !done(&client_conn) {
            client_conn.send_datagram("ping".into()).unwrap();
            sleep(Duration::from_millis(1)).await;
        }
        (server_conn, client_conn)
    })
    .await
    .expect("MTU discovery should make progress");
    let mtu = client_conn.stats().path.current_mtu;

    drop((server_conn, client_conn));
    client.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
    mtu
}

/// Being able to reach IPv4 must not cost the MTU discovery over IPv6.
#[compio_macros::test]
#[cfg_attr(any(non_freebsd, solarish), ignore)]
async fn dual_stack_mtu_discovery() {
    let _guard = subscribe();

    let mtu = dual_stack_mtu(Ipv6Addr::LOCALHOST.into(), |conn| {
        conn.stats().path.current_mtu > 1200
    })
    .await;
    assert!(mtu > 1200);
}

/// The kernel may fragment these datagrams, so a larger one that arrives says
/// nothing about the MTU.
#[compio_macros::test]
#[cfg_attr(not(any(freebsd, apple)), ignore)]
async fn dual_stack_mtu_discovery_v4_mapped() {
    let _guard = subscribe();

    let mtu = dual_stack_mtu(Ipv4Addr::LOCALHOST.into(), |conn| {
        let path = conn.stats().path;
        path.lost_plpmtud_probes > 0 || path.current_mtu > 1200
    })
    .await;
    assert_eq!(mtu, 1200);
}
