//! A receive which completes immediately shouldn't allocate with kqueue. If it
//! has to wait, the op is moved to the heap after the first try.

#![cfg(kqueue)]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io::{self, Write},
    net::{SocketAddr, UdpSocket},
    num::NonZero,
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
        unix::net::UnixStream,
    },
    time::Duration,
};

use compio_buf::{BufResult, IntoInner, SetLenExt};
use compio_driver::{
    AsSocketState, Key, OpCode, Proactor, PushEntry, SharedFd, TakeBuffer,
    op::{Recv, RecvFlags, RecvFrom, RecvFromManaged, RecvFromMulti, RecvManaged},
};

struct Counter;

thread_local! {
    static COUNT: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        COUNT.set(COUNT.get() + 1);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Counter = Counter;

const NONE: RecvFlags = RecvFlags::empty();

/// A socket which never knows whether it is empty.
struct Socket(OwnedFd);

impl AsFd for Socket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl AsSocketState for Socket {}

type Fd = SharedFd<Socket>;

fn socket(fd: impl Into<OwnedFd>) -> Fd {
    SharedFd::new(Socket(fd.into()))
}

fn pair() -> (Fd, UnixStream) {
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    (socket(a), b)
}

/// Returns a connected socket, and its peer with the address.
fn udp_pair() -> (Fd, UdpSocket, SocketAddr) {
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = b.local_addr().unwrap();
    a.connect(addr).unwrap();
    b.connect(a.local_addr().unwrap()).unwrap();
    a.set_nonblocking(true).unwrap();
    (socket(a), b, addr)
}

/// Wait until there is data, as a datagram may be delivered later.
fn wait_readable(fd: &Fd) {
    let mut fd = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    assert_eq!(unsafe { libc::poll(&mut fd, 1, 5000) }, 1);
}

/// The op should complete immediately, without any allocation.
fn run<O: OpCode + 'static>(driver: &mut Proactor, op: O) -> BufResult<usize, O> {
    let count = COUNT.get();
    let res = driver.push(op);
    let count = COUNT.get() - count;
    let PushEntry::Ready(res) = res else {
        panic!("the op should complete immediately")
    };
    assert_eq!(count, 0, "it allocates");
    res
}

fn submit<O: OpCode + 'static>(driver: &mut Proactor, op: O) -> Key<O> {
    match driver.push(op) {
        PushEntry::Pending(key) => key,
        PushEntry::Ready(_) => panic!("the op should wait"),
    }
}

fn wait<O: OpCode>(driver: &mut Proactor, mut key: Key<O>) -> BufResult<usize, O> {
    loop {
        driver.poll(Some(Duration::from_secs(5))).unwrap();
        match driver.pop(key) {
            PushEntry::Pending(k) => key = k,
            PushEntry::Ready(res) => return res,
        }
    }
}

fn driver() -> Proactor {
    Proactor::builder()
        .buffer_pool_size(NonZero::new(4).unwrap())
        .buffer_pool_buffer_len(64)
        .build()
        .unwrap()
}

#[test]
fn recv() {
    let mut driver = driver();
    let (a, mut b) = pair();
    b.write_all(b"hello").unwrap();
    let (res, op) = run(&mut driver, Recv::new(a.clone(), [0; 3], NONE)).unwrap();
    assert_eq!((res, op.into_inner()), (3, *b"hel"));
    let (res, op) = run(&mut driver, Recv::new(a.clone(), [0; 3], NONE)).unwrap();
    assert_eq!((res, op.into_inner()), (2, *b"lo\0"));

    drop(b);
    let op = Recv::new(a, [0; 3], NONE);
    assert_eq!(run(&mut driver, op).unwrap().0, 0);
}

#[test]
fn recv_managed() {
    let mut driver = driver();
    let pool = driver.buffer_pool().unwrap();
    let (a, mut b) = pair();
    b.write_all(b"hello").unwrap();
    let op = RecvManaged::new(a, &pool, 0, NONE).unwrap();
    let (res, op) = run(&mut driver, op).unwrap();
    let mut buf = op.take_buffer().unwrap();
    unsafe { buf.advance_to(res) };
    assert_eq!(&buf[..], b"hello");
}

#[test]
fn recv_from() {
    let mut driver = driver();
    let pool = driver.buffer_pool().unwrap();
    let (a, b, addr) = udp_pair();
    for data in [&b"one"[..], b"two", b"three"] {
        b.send(data).unwrap();
    }
    wait_readable(&a);

    let (res, op) = run(&mut driver, RecvFrom::new(a.clone(), [0; 3], NONE)).unwrap();
    let (buf, from) = op.into_inner();
    assert_eq!((res, buf), (3, *b"one"));
    assert_eq!(from.unwrap().as_socket(), Some(addr));

    wait_readable(&a);
    let op = RecvFromManaged::new(a.clone(), &pool, 0, NONE).unwrap();
    let (res, op) = run(&mut driver, op).unwrap();
    let (mut buf, from) = op.take_buffer().unwrap();
    unsafe { buf.advance_to(res) };
    assert_eq!(&buf[..], b"two");
    assert_eq!(from.unwrap().as_socket(), Some(addr));

    // It may allocate, but it should know the length.
    wait_readable(&a);
    let op = RecvFromMulti::new(a, &pool, NONE).unwrap();
    let PushEntry::Ready(BufResult(res, op)) = driver.push(op) else {
        panic!("the op should complete immediately")
    };
    assert_eq!(res.unwrap(), 5);
    let res = op.take_buffer().unwrap();
    assert_eq!(res.data(), b"three");
    assert_eq!(res.addr().unwrap().as_socket(), Some(addr));
}

/// The buffer and the address are parts of the op, which is moved.
#[test]
fn moved_after_first_try() {
    let mut driver = driver();
    let pool = driver.buffer_pool().unwrap();

    let (a, mut b) = pair();
    let key = submit(&mut driver, Recv::new(a.clone(), [0; 3], NONE));
    b.write_all(b"one").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    assert_eq!((res, op.into_inner()), (3, *b"one"));

    let key = submit(&mut driver, RecvManaged::new(a, &pool, 0, NONE).unwrap());
    b.write_all(b"two").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    let mut buf = op.take_buffer().unwrap();
    unsafe { buf.advance_to(res) };
    assert_eq!(&buf[..], b"two");

    let (a, b, addr) = udp_pair();
    let key = submit(&mut driver, RecvFrom::new(a, [0; 5], NONE));
    b.send(b"three").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    let (buf, from) = op.into_inner();
    assert_eq!((res, buf), (5, *b"three"));
    assert_eq!(from.unwrap().as_socket(), Some(addr));
}

/// An error is reported immediately, and the buffer is returned.
#[test]
fn error() {
    let mut driver = driver();
    let a = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    a.set_nonblocking(true).unwrap();
    let a = socket(a);

    let BufResult(res, op) = run(&mut driver, Recv::new(a.clone(), [7; 3], NONE));
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::NotConnected);
    assert_eq!(op.into_inner(), [7; 3]);
    let BufResult(res, op) = run(&mut driver, RecvFrom::new(a, [7; 3], NONE));
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::NotConnected);
    assert_eq!(op.into_inner().0, [7; 3]);
}
