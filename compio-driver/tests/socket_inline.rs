//! Socket ops which don't block should complete immediately in the poll driver,
//! instead of being sent to the thread pool.

#![cfg(polling)]

use std::{
    io::{self, Read},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    os::fd::{AsRawFd, OwnedFd},
    time::Duration,
};

use compio_buf::{BufResult, IntoInner};
use compio_driver::{
    DriverType, OpCode, Proactor, PushEntry,
    op::{Bind, CloseSocket, CreateSocket, Listen, ShutdownSocket},
};
use socket2::{SockAddr, Socket};

/// A driver without any worker thread. It panics if the thread pool is needed.
fn driver() -> Proactor {
    Proactor::builder()
        .driver_type(DriverType::Poll)
        .thread_pool_limit(0)
        .build()
        .unwrap()
}

fn run<O: OpCode + 'static>(driver: &mut Proactor, op: O) -> BufResult<usize, O> {
    match driver.push(op) {
        PushEntry::Ready(res) => res,
        PushEntry::Pending(_) => panic!("the op should complete immediately"),
    }
}

fn create(driver: &mut Proactor, domain: i32, ty: i32) -> Socket {
    let (res, op) = run(driver, CreateSocket::new(domain, ty, 0)).unwrap();
    let socket = op.into_inner();
    assert_eq!(res, socket.as_raw_fd() as usize);
    socket
}

fn localhost() -> SockAddr {
    SocketAddr::from(([127, 0, 0, 1], 0)).into()
}

fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let a = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let b = listener.accept().unwrap().0;
    b.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    (a, b)
}

#[test]
fn listen_and_close() {
    let mut driver = driver();
    let socket = create(&mut driver, libc::AF_INET, libc::SOCK_STREAM);
    run(
        &mut driver,
        Bind::new(socket.try_clone().unwrap(), localhost()),
    )
    .unwrap();
    run(&mut driver, Listen::new(socket.try_clone().unwrap(), 16)).unwrap();

    let addr = socket.local_addr().unwrap().as_socket().unwrap();
    TcpStream::connect(addr).unwrap();

    run(&mut driver, CloseSocket::new(socket.into())).unwrap();
    match TcpStream::connect(addr) {
        // The kernel chose the same port for the client, so it has connected
        // to itself, which needs a free port, too.
        Ok(client) => assert_eq!(client.local_addr().unwrap(), addr),
        Err(e) => assert_eq!(e.kind(), io::ErrorKind::ConnectionRefused),
    }
}

#[test]
fn bind_udp() {
    let mut driver = driver();
    let socket = create(&mut driver, libc::AF_INET, libc::SOCK_DGRAM);
    run(
        &mut driver,
        Bind::new(socket.try_clone().unwrap(), localhost()),
    )
    .unwrap();
    let addr = socket.local_addr().unwrap().as_socket().unwrap();
    assert_ne!(addr.port(), 0);
}

#[test]
fn shutdown_and_close() {
    let mut driver = driver();
    let (a, mut b) = tcp_pair();
    run(
        &mut driver,
        ShutdownSocket::new(a.try_clone().unwrap(), Shutdown::Write),
    )
    .unwrap();
    assert_eq!(b.read(&mut [0]).unwrap(), 0);

    let (a, mut b) = tcp_pair();
    run(&mut driver, CloseSocket::new(OwnedFd::from(a))).unwrap();
    assert_eq!(b.read(&mut [0]).unwrap(), 0);
}

#[test]
fn errors() {
    let mut driver = driver();
    let used = TcpListener::bind("127.0.0.1:0").unwrap();
    let socket = create(&mut driver, libc::AF_INET, libc::SOCK_STREAM);

    let op = Bind::new(
        socket.try_clone().unwrap(),
        used.local_addr().unwrap().into(),
    );
    let err = run(&mut driver, op).0.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AddrInUse);

    let op = ShutdownSocket::new(socket, Shutdown::Write);
    let err = run(&mut driver, op).0.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotConnected);

    run(&mut driver, CreateSocket::new(libc::AF_INET, -1, 0))
        .0
        .unwrap_err();
}

/// The ops which may block are still sent to the thread pool.
#[test]
fn blocking_ops() {
    fn wait<O: OpCode + 'static>(driver: &mut Proactor, op: O) {
        let mut key = match driver.push(op) {
            PushEntry::Pending(key) => key,
            PushEntry::Ready(_) => panic!("the op should be sent to the thread pool"),
        };
        loop {
            driver.poll(Some(Duration::from_secs(5))).unwrap();
            match driver.pop(key) {
                PushEntry::Pending(k) => key = k,
                PushEntry::Ready(res) => {
                    res.unwrap();
                    break;
                }
            }
        }
    }

    let mut driver = Proactor::builder()
        .driver_type(DriverType::Poll)
        .build()
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bind.sock");
    let socket = create(&mut driver, libc::AF_UNIX, libc::SOCK_STREAM);
    wait(
        &mut driver,
        Bind::new(socket, SockAddr::unix(&path).unwrap()),
    );
    assert!(path.exists());

    let (a, mut b) = tcp_pair();
    let a = Socket::from(a);
    a.set_linger(Some(Duration::from_secs(1))).unwrap();
    wait(&mut driver, CloseSocket::new(a.into()));
    assert_eq!(b.read(&mut [0]).unwrap(), 0);

    // It doesn't wait if the timeout is zero, but resets the connection.
    let (a, mut b) = tcp_pair();
    let a = Socket::from(a);
    a.set_linger(Some(Duration::ZERO)).unwrap();
    run(&mut driver, CloseSocket::new(a.into())).unwrap();
    let err = b.read(&mut [0]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
}
