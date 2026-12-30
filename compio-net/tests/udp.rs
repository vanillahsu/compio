use compio_io::ancillary::{AncillaryBuf, ReturnFlags};
use compio_net::{UdpSocket, UdpSocketBuilder, gro_segment_size};

#[compio_macros::test]
async fn connect() {
    const MSG: &str = "foo bar baz";

    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive_addr = passive.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let active_addr = active.local_addr().unwrap();

    active.connect(passive_addr).await.unwrap();
    active.send(MSG).await.0.unwrap();

    let (_, buffer) = passive.recv(Vec::with_capacity(20)).await.unwrap();
    assert_eq!(MSG.as_bytes(), &buffer);
    assert_eq!(active.local_addr().unwrap(), active_addr);
    assert_eq!(active.peer_addr().unwrap(), passive_addr);
}

#[compio_macros::test]
async fn send_to() {
    const MSG: &str = "foo bar baz";

    macro_rules! must_success {
        ($r:expr, $expect_addr:expr) => {
            let res = $r;
            assert_eq!(res.0.unwrap().1, $expect_addr);
            assert_eq!(res.1, MSG.as_bytes());
        };
    }

    let passive1 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive1_addr = passive1.local_addr().unwrap();

    let passive01 = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let passive01_addr = passive01.local_addr().unwrap();

    let passive2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive2_addr = passive2.local_addr().unwrap();

    let passive3 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive3_addr = passive3.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let active_addr = active.local_addr().unwrap();

    active.send_to(MSG, &passive01_addr).await.0.unwrap();
    active.send_to(MSG, &passive1_addr).await.0.unwrap();
    active.send_to(MSG, &passive2_addr).await.0.unwrap();
    active.send_to(MSG, &passive3_addr).await.0.unwrap();

    must_success!(
        passive1.recv_from(Vec::with_capacity(20)).await,
        active_addr
    );
    must_success!(
        passive2.recv_from(Vec::with_capacity(20)).await,
        active_addr
    );
    must_success!(
        passive3.recv_from(Vec::with_capacity(20)).await,
        active_addr
    );
}

#[compio_macros::test]
async fn send_recv_vectored() {
    const MSG1: &str = "foobar";
    const MSG2: [u8; 5] = [1, 2, 3, 4, 5];
    let msg2: Vec<u8> = Vec::from(MSG2);

    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive_addr = passive.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let active_addr = active.local_addr().unwrap();

    active.connect(passive_addr).await.unwrap();
    active.send_vectored((MSG1, (msg2,))).await.0.unwrap();

    let recv_buf: [u8; 6] = [0; 6];
    let (_, buffer) = passive
        .recv_vectored((recv_buf, (Vec::with_capacity(20),)))
        .await
        .unwrap();

    assert_eq!(MSG1.as_bytes(), &buffer.0);
    assert_eq!(MSG2, buffer.1.0.as_slice());
    assert_eq!(active.local_addr().unwrap(), active_addr);
    assert_eq!(active.peer_addr().unwrap(), passive_addr);
}

#[compio_macros::test]
async fn recv_msg_flags() {
    const MSG: &str = "foo bar baz";

    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive_addr = passive.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let active_addr = active.local_addr().unwrap();

    active.send_to(MSG, passive_addr).await.0.unwrap();

    let ((n, control_len, addr, flags), (buffer, _control)) = passive
        .recv_msg(Vec::with_capacity(20), AncillaryBuf::<64>::new())
        .await
        .unwrap();
    assert_eq!(MSG.as_bytes(), &buffer);
    assert_eq!(n, MSG.len());
    assert_eq!(control_len, 0);
    assert_eq!(addr, active_addr);
    assert_eq!(flags, ReturnFlags::empty());

    active.send_to(MSG, passive_addr).await.0.unwrap();

    let ((n, control_len, addr, flags), (buffer, _control)) = passive
        .recv_msg_vectored(
            ([0; 4], (Vec::with_capacity(20),)),
            AncillaryBuf::<64>::new(),
        )
        .await
        .unwrap();
    assert_eq!(&buffer.0, &MSG.as_bytes()[..4]);
    assert_eq!(buffer.1.0.as_slice(), &MSG.as_bytes()[4..]);
    assert_eq!(n, MSG.len());
    assert_eq!(control_len, 0);
    assert_eq!(addr, active_addr);
    assert_eq!(flags, ReturnFlags::empty());
}

#[compio_macros::test]
async fn gro_segment_size_empty_control() {
    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive_addr = passive.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    active.send_to("foo", passive_addr).await.0.unwrap();

    let ((_n, control_len, _addr, _flags), (_buffer, control)) = passive
        .recv_msg(Vec::with_capacity(20), AncillaryBuf::<64>::new())
        .await
        .unwrap();
    assert_eq!(control_len, 0);
    assert_eq!(unsafe { gro_segment_size(&control) }.unwrap(), None);
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[compio_macros::test]
async fn gso_gro_roundtrip() {
    use compio_net::push_gso_segment_size;

    const SEGMENT_SIZE: usize = 128;
    const SEGMENTS: usize = 4;

    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    passive.set_gro(true).unwrap();
    let passive_addr = passive.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    if active.max_gso_segments() < SEGMENTS {
        return;
    }

    let mut control = AncillaryBuf::<64>::new();
    push_gso_segment_size(&mut control.builder(), SEGMENT_SIZE as u16).unwrap();
    active
        .send_msg(vec![0xAB; SEGMENT_SIZE * SEGMENTS], control, passive_addr)
        .await
        .0
        .unwrap();

    // loopback keeps the GSO batch intact, so it arrives as one coalesced
    // buffer
    let ((n, _control_len, _addr, _flags), (_buffer, control)) = passive
        .recv_msg(
            Vec::with_capacity(u16::MAX as usize),
            AncillaryBuf::<64>::new(),
        )
        .await
        .unwrap();
    assert_eq!(n, SEGMENT_SIZE * SEGMENTS);
    assert_eq!(
        unsafe { gro_segment_size(&control) }.unwrap(),
        Some(SEGMENT_SIZE)
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[compio_macros::test]
async fn recv_msg_flags_truncated_datagram() {
    const MSG: &[u8] = b"foo bar baz";

    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let passive_addr = passive.local_addr().unwrap();

    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let active_addr = active.local_addr().unwrap();

    active.send_to(MSG, passive_addr).await.0.unwrap();

    let ((_n, _control_len, addr, flags), (buffer, _control)) = passive
        .recv_msg(Vec::with_capacity(3), AncillaryBuf::<64>::new())
        .await
        .unwrap();
    assert_eq!(&MSG[..buffer.len()], buffer.as_slice());
    assert_eq!(addr, active_addr);
    assert!(flags.contains(ReturnFlags::TRUNC));
}

/// The next receive should not wait forever if there is an empty datagram or an
/// error behind the received one.
#[cfg(unix)]
async fn recv_behind_datagram(error: bool) {
    use std::time::Duration;

    use compio_runtime::{
        spawn,
        time::{sleep, timeout},
    };

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.connect(peer.local_addr().unwrap()).await.unwrap();
    peer.connect(socket.local_addr().unwrap()).unwrap();

    let receiver = socket.clone();
    let task = spawn(async move {
        let first = receiver.recv(Vec::with_capacity(16)).await.0;
        let second = timeout(
            Duration::from_secs(5),
            receiver.recv(Vec::with_capacity(16)),
        )
        .await
        .expect("the second receive never completes")
        .0;
        (first, second)
    });
    // Let the task wait.
    sleep(Duration::from_millis(20)).await;

    peer.send(&[1; 5]).unwrap();
    if error {
        drop(peer);
        socket.send([1]).await.0.unwrap();
    } else {
        peer.send(&[]).unwrap();
    }
    // Both of them should be there before the task runs.
    std::thread::sleep(Duration::from_millis(50));

    let (first, second) = task.await.unwrap();
    // Linux reports the error first.
    if !(cfg!(target_os = "linux") && error) {
        assert_eq!(first.unwrap(), 5);
        if error {
            assert_eq!(
                second.unwrap_err().kind(),
                std::io::ErrorKind::ConnectionRefused
            );
        } else {
            assert_eq!(second.unwrap(), 0);
        }
    }
}

#[cfg(unix)]
#[compio_macros::test]
async fn recv_empty_datagram_behind() {
    recv_behind_datagram(false).await
}

#[cfg(unix)]
#[compio_macros::test]
async fn recv_error_behind() {
    recv_behind_datagram(true).await
}

#[cfg(unix)]
#[compio_macros::test]
async fn send_msg_with_empty_control() {
    let passive = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = passive.local_addr().unwrap();
    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    let control = AncillaryBuf::<64>::new();
    let (len, _) = active.send_msg("foo", control, addr).await.unwrap();
    assert_eq!(len, 3);
    let (len, _) = active
        .send_msg_vectored(["b", "ar"], Vec::new(), addr)
        .await
        .unwrap();
    assert_eq!(len, 3);

    for msg in ["foo", "bar"] {
        let (_, buffer) = passive.recv(Vec::with_capacity(8)).await.unwrap();
        assert_eq!(buffer, msg.as_bytes());
    }
}

/// Without an address, it returns an error instead of panicking.
#[cfg(unix)]
#[compio_macros::test]
async fn recv_from_empty_buffer() {
    use std::time::Duration;

    use compio_runtime::time::timeout;

    const SHORT: Duration = Duration::from_millis(50);

    let rx = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let tx = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let empty = Vec::<u8>::new;

    // Nothing is received. Some platforms wait in this case.
    if let Ok(res) = timeout(SHORT, rx.recv_from(empty())).await {
        res.0.unwrap_err();
    }
    if let Ok(res) = timeout(SHORT, rx.recv_from_vectored([empty()])).await {
        res.0.unwrap_err();
    }
    if let Ok(res) = timeout(SHORT, rx.recv_msg(empty(), AncillaryBuf::<64>::new())).await {
        res.0.unwrap_err();
    }
    if let Ok(res) = timeout(
        SHORT,
        rx.recv_msg_vectored([empty()], AncillaryBuf::<64>::new()),
    )
    .await
    {
        res.0.unwrap_err();
    }

    // The buffer is too small for the datagram, but the address is known.
    let rx_addr = rx.local_addr().unwrap();
    let tx_addr = tx.local_addr().unwrap();
    tx.send_to("test", rx_addr).await.unwrap();
    let res = timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv_from(empty()).await.0 {
                Ok(res) => break res,
                // It hasn't arrived yet.
                Err(_) => compio_runtime::time::sleep(Duration::from_millis(1)).await,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(res, (0, tx_addr));

    // The error depends on whether the socket is connected.
    socket2::SockRef::from(&rx)
        .shutdown(std::net::Shutdown::Read)
        .ok();
    let buffer = || Vec::<u8>::with_capacity(16);
    if let Ok(res) = timeout(SHORT, rx.recv_from(buffer())).await {
        res.0.unwrap_err();
    }
    if let Ok(res) = timeout(SHORT, rx.recv_msg(buffer(), AncillaryBuf::<64>::new())).await {
        res.0.unwrap_err();
    }
}

#[compio_macros::test]
async fn options_before_bind() {
    let addr = "127.0.0.1:0".parse().unwrap();
    let builder = UdpSocketBuilder::new_v4().await.unwrap();
    assert!(!builder.reuseaddr().unwrap());
    builder.set_reuseaddr(true).unwrap();
    assert!(builder.reuseaddr().unwrap());
    let a = builder.bind(addr).await.unwrap();
    let b = UdpSocket::bind(addr).await.unwrap();
    let to = b.local_addr().unwrap();
    a.send_to("hello", to).await.unwrap();
    let ((_, from), buf) = b.recv_from(Vec::with_capacity(8)).await.unwrap();
    assert_eq!(
        (from, buf.as_slice()),
        (a.local_addr().unwrap(), &b"hello"[..])
    );
    // The port is in use.
    let builder = UdpSocketBuilder::new_v4().await.unwrap();
    assert!(builder.bind(to).await.is_err());
}

/// The datagrams should be distributed among the sockets.
#[cfg(target_os = "freebsd")]
#[compio_macros::test]
async fn reuseport_lb() {
    use std::time::Duration;

    use compio_runtime::time::timeout;

    let mut addr = "127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap();
    let mut sockets = Vec::new();
    for _ in 0..2 {
        let builder = UdpSocketBuilder::new_v4().await.unwrap();
        assert!(!builder.reuseport_lb().unwrap());
        builder.set_reuseport_lb(true).unwrap();
        assert!(builder.reuseport_lb().unwrap());
        let socket = builder.bind(addr).await.unwrap();
        addr = socket.local_addr().unwrap();
        sockets.push(socket);
    }
    for _ in 0..64 {
        let client = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        client.send_to(b"x", addr).unwrap();
    }
    for socket in &sockets {
        timeout(Duration::from_secs(5), socket.recv(Vec::with_capacity(8)))
            .await
            .expect("no datagram for the socket")
            .unwrap();
    }
}
