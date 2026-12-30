//! The ops with a control, and `SendTo`, shouldn't allocate with kqueue if they
//! complete immediately. If they have to wait, they are moved to the heap after
//! the first try, and the control has to point to the new address.

#![cfg(kqueue)]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io::{self, Read, Write},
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
    op::{
        RecvFlags, RecvFromVectored, RecvMsg, RecvMsgManaged, RecvMsgMulti, RecvVectored,
        SendFlags, SendMsg, SendTo, SendToVectored, SendVectored,
    },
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
const SEND: SendFlags = SendFlags::empty();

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
        PushEntry::Ready(res) => panic!("the op should wait: {:?}", res.0),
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

/// A control message, or the space for one, inside of the op.
#[derive(Clone, Copy)]
#[repr(C, align(8))]
struct Cmsg([u8; 64]);

impl compio_buf::IoBuf for Cmsg {
    fn as_init(&self) -> &[u8] {
        &self.0[..cmsg_space()]
    }
}

impl compio_buf::SetLen for Cmsg {
    unsafe fn set_len(&mut self, _: usize) {}
}

impl compio_buf::IoBufMut for Cmsg {
    unsafe fn as_uninit(&mut self) -> &mut [std::mem::MaybeUninit<u8>] {
        let slice = &mut self.0[..cmsg_space()];
        // SAFETY: The driver only writes initialized bytes.
        unsafe { std::slice::from_raw_parts_mut(slice.as_mut_ptr().cast(), slice.len()) }
    }
}

fn cmsg_space() -> usize {
    unsafe { libc::CMSG_SPACE(size_of::<libc::c_int>() as _) as _ }
}

impl Cmsg {
    const EMPTY: Self = Self([0; 64]);

    /// Send this fd.
    fn rights(fd: BorrowedFd<'_>) -> Self {
        let mut this = Self::EMPTY;
        unsafe {
            let header = this.0.as_mut_ptr().cast::<libc::cmsghdr>();
            (*header).cmsg_len = libc::CMSG_LEN(size_of::<libc::c_int>() as _) as _;
            (*header).cmsg_level = libc::SOL_SOCKET;
            (*header).cmsg_type = libc::SCM_RIGHTS;
            libc::CMSG_DATA(header)
                .cast::<libc::c_int>()
                .write_unaligned(fd.as_raw_fd());
        }
        this
    }

    /// Take the received fd.
    fn take_fd(&self, len: usize) -> OwnedFd {
        assert!(len >= unsafe { libc::CMSG_LEN(size_of::<libc::c_int>() as _) } as usize);
        unsafe {
            let header = self.0.as_ptr().cast::<libc::cmsghdr>();
            assert_eq!((*header).cmsg_level, libc::SOL_SOCKET);
            assert_eq!((*header).cmsg_type, libc::SCM_RIGHTS);
            let fd = libc::CMSG_DATA(header)
                .cast::<libc::c_int>()
                .read_unaligned();
            std::os::fd::FromRawFd::from_raw_fd(fd)
        }
    }
}

fn read(b: &mut impl Read, len: usize) -> Vec<u8> {
    let mut buf = vec![0; len];
    b.read_exact(&mut buf).unwrap();
    buf
}

/// Fill the buffer of the socket.
fn fill(fd: &Fd) -> usize {
    let mut sent = 0;
    for len in [4096, 1] {
        loop {
            let res = unsafe { libc::write(fd.as_raw_fd(), [0u8; 4096].as_ptr().cast(), len) };
            if res <= 0 {
                break;
            }
            sent += res as usize;
        }
    }
    sent
}

#[test]
fn send_vectored() {
    let mut driver = driver();
    let (a, mut b) = pair();
    let op = SendVectored::new(a.clone(), [*b"one", *b"two"], SEND);
    let (res, op) = run(&mut driver, op).unwrap();
    assert_eq!((res, op.into_inner()), (6, [*b"one", *b"two"]));
    assert_eq!(read(&mut b, 6), b"onetwo");

    // More buffers than the ones stored without an allocation.
    let op = SendVectored::new(a, [*b"1", *b"2", *b"3", *b"4", *b"5", *b"6"], SEND);
    let PushEntry::Ready(BufResult(res, _)) = driver.push(op) else {
        panic!("the op should complete immediately")
    };
    assert_eq!(res.unwrap(), 6);
    assert_eq!(read(&mut b, 6), b"123456");
}

#[test]
fn recv_vectored() {
    let mut driver = driver();
    let (a, mut b) = pair();
    b.write_all(b"hello").unwrap();
    let op = RecvVectored::new(a.clone(), [[0; 2], [0; 2]], NONE);
    let (res, op) = run(&mut driver, op).unwrap();
    assert_eq!((res, op.into_inner()), (4, [*b"he", *b"ll"]));
    let op = RecvVectored::new(a.clone(), [[0; 2], [0; 2]], NONE);
    let (res, op) = run(&mut driver, op).unwrap();
    assert_eq!((res, op.into_inner()), (1, [*b"o\0", *b"\0\0"]));

    drop(b);
    let op = RecvVectored::new(a, [[0; 2], [0; 2]], NONE);
    assert_eq!(run(&mut driver, op).unwrap().0, 0);
}

#[test]
fn datagram() {
    let mut driver = driver();
    let pool = driver.buffer_pool().unwrap();
    let (a, _connected, _) = udp_pair();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    b.set_nonblocking(true).unwrap();
    let to = b.local_addr().unwrap();
    let b = socket(b);
    // It isn't connected, so the address is needed.
    drop(a);
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    a.set_nonblocking(true).unwrap();
    let from = a.local_addr().unwrap();
    let a = socket(a);

    let (res, op) = run(
        &mut driver,
        SendTo::new(a.clone(), *b"one", to.into(), SEND),
    )
    .unwrap();
    assert_eq!((res, op.into_inner()), (3, *b"one"));
    let op = SendToVectored::new(a.clone(), [*b"tw", *b"o!"], to.into(), SEND);
    assert_eq!(run(&mut driver, op).unwrap().0, 4);
    for data in [*b"three", *b"four!", *b"five!"] {
        let op = SendMsg::new(a.clone(), [data], [0u8; 0], Some(to.into()), SEND);
        assert_eq!(run(&mut driver, op).unwrap().0, 5);
    }

    wait_readable(&b);
    let op = RecvFromVectored::new(b.clone(), [[0; 2], [0; 2]], NONE);
    let (res, op) = run(&mut driver, op).unwrap();
    let (buf, addr) = op.into_inner();
    assert_eq!((res, buf), (3, [*b"on", *b"e\0"]));
    assert_eq!(addr.unwrap().as_socket(), Some(from));

    wait_readable(&b);
    let op = RecvMsg::new(b.clone(), [[0; 2], [0; 2]], Cmsg::EMPTY, NONE);
    let (res, op) = run(&mut driver, op).unwrap();
    let ((buf, _), addr, control_len, flags) = op.into_inner();
    assert_eq!((res, buf), (4, [*b"tw", *b"o!"]));
    assert_eq!(addr.unwrap().as_socket(), Some(from));
    assert_eq!(control_len, 0);
    assert!(flags.is_empty(), "{flags:?}");

    wait_readable(&b);
    let op = RecvMsgManaged::new(b.clone(), &pool, 0, Cmsg::EMPTY, NONE).unwrap();
    let (res, op) = run(&mut driver, op).unwrap();
    let ((mut buf, _), addr, control_len, _) = op.take_buffer().unwrap();
    unsafe { buf.advance_to(res) };
    assert_eq!(&buf[..], b"three");
    assert_eq!(addr.unwrap().as_socket(), Some(from));
    assert_eq!(control_len, 0);

    // It is truncated.
    wait_readable(&b);
    let op = RecvMsg::new(b.clone(), [[0; 2]], Cmsg::EMPTY, NONE);
    let (_, op) = run(&mut driver, op).unwrap();
    let ((buf, _), _, _, flags) = op.into_inner();
    assert_eq!(buf, [*b"fo"]);
    assert!(
        flags.contains(compio_driver::op::ReturnFlags::TRUNC),
        "{flags:?}"
    );

    // It may allocate, but it should know the length.
    wait_readable(&b);
    let op = RecvMsgMulti::new(b, &pool, 0, NONE).unwrap();
    let PushEntry::Ready(BufResult(res, op)) = driver.push(op) else {
        panic!("the op should complete immediately")
    };
    assert_eq!(res.unwrap(), 5);
    let res = op.take_buffer().unwrap();
    assert_eq!(res.data(), b"five!");
    assert_eq!(res.addr().unwrap().as_socket(), Some(from));
}

/// Send an fd and receive it. The messages are inside of the ops.
#[test]
fn control_message() {
    let mut driver = driver();
    let (a, b) = pair();
    b.set_nonblocking(true).unwrap();
    let b = socket(b);
    for wait_first in [false, true] {
        let recv = || RecvMsg::new(b.clone(), [[0; 2], [0; 2]], Cmsg::EMPTY, NONE);
        let key = wait_first.then(|| submit(&mut driver, recv()));

        let (sent, mut peer) = pair();
        let op = SendMsg::new(
            a.clone(),
            [*b"da", *b"ta"],
            Cmsg::rights(sent.as_fd()),
            None,
            SEND,
        );
        assert_eq!(run(&mut driver, op).unwrap().0, 4);
        drop(sent);

        let (res, op) = match key {
            Some(key) => wait(&mut driver, key),
            None => run(&mut driver, recv()),
        }
        .unwrap();
        let ((buf, control), _, control_len, _) = op.into_inner();
        assert_eq!((res, buf), (4, [*b"da", *b"ta"]));
        let mut fd = std::fs::File::from(control.take_fd(control_len));
        fd.write_all(b"hello").unwrap();
        assert_eq!(read(&mut peer, 5), b"hello");
    }
}

/// The buffers and the address are parts of the op, which is moved.
#[test]
fn recv_moved_after_first_try() {
    let mut driver = driver();
    let pool = driver.buffer_pool().unwrap();

    let (a, mut b) = pair();
    let key = submit(&mut driver, RecvVectored::new(a, [[0; 2], [0; 2]], NONE));
    b.write_all(b"one").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    assert_eq!((res, op.into_inner()), (3, [*b"on", *b"e\0"]));

    // More buffers than the ones stored without an allocation.
    let (a, mut b) = pair();
    let key = submit(&mut driver, RecvVectored::new(a, [[0; 1]; 6], NONE));
    b.write_all(b"123456").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    assert_eq!((res, op.into_inner().concat()), (6, b"123456".to_vec()));

    let (a, b, addr) = udp_pair();
    let key = submit(
        &mut driver,
        RecvFromVectored::new(a.clone(), [[0; 2], [0; 2]], NONE),
    );
    b.send(b"two").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    let (buf, from) = op.into_inner();
    assert_eq!((res, buf), (3, [*b"tw", *b"o\0"]));
    assert_eq!(from.unwrap().as_socket(), Some(addr));

    let op = RecvMsgManaged::new(a, &pool, 0, Cmsg::EMPTY, NONE).unwrap();
    let key = submit(&mut driver, op);
    b.send(b"three").unwrap();
    let (res, op) = wait(&mut driver, key).unwrap();
    let ((mut buf, _), from, control_len, _) = op.take_buffer().unwrap();
    unsafe { buf.advance_to(res) };
    assert_eq!(&buf[..], b"three");
    assert_eq!(from.unwrap().as_socket(), Some(addr));
    assert_eq!(control_len, 0);
}

#[test]
fn send_moved_after_first_try() {
    let mut driver = driver();
    for message in [false, true] {
        // macOS reports `EMSGSIZE` if there is no space for the control
        // message.
        if message && cfg!(target_vendor = "apple") {
            continue;
        }
        let (a, mut b) = pair();
        let filled = fill(&a);
        let (sent, mut peer) = pair();
        let res = if message {
            let control = Cmsg::rights(sent.as_fd());
            let op = SendMsg::new(a, [*b"da", *b"ta"], control, None, SEND);
            let key = submit(&mut driver, op);
            read(&mut b, filled);
            wait(&mut driver, key).unwrap().0
        } else {
            let op = SendVectored::new(a, [*b"da", *b"ta"], SEND);
            let key = submit(&mut driver, op);
            read(&mut b, filled);
            wait(&mut driver, key).unwrap().0
        };
        assert_eq!(res, 4);
        b.set_nonblocking(true).unwrap();
        let b = socket(b);
        let op = RecvMsg::new(b, [[0; 4]], Cmsg::EMPTY, NONE);
        let (res, op) = run(&mut driver, op).unwrap();
        let ((buf, control), _, control_len, _) = op.into_inner();
        assert_eq!((res, buf), (4, [*b"data"]));
        if message {
            drop(sent);
            let mut fd = std::fs::File::from(control.take_fd(control_len));
            fd.write_all(b"hello").unwrap();
            assert_eq!(read(&mut peer, 5), b"hello");
        } else {
            assert_eq!(control_len, 0);
        }
    }
}

/// An error is reported immediately, and the buffers are returned.
#[test]
fn error() {
    let mut driver = driver();
    let a = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    a.set_nonblocking(true).unwrap();
    let a = socket(a);

    let BufResult(res, op) = run(&mut driver, RecvVectored::new(a.clone(), [[7; 3]], NONE));
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::NotConnected);
    assert_eq!(op.into_inner(), [[7; 3]]);
    let op = RecvMsg::new(a.clone(), [[7; 3]], Cmsg::EMPTY, NONE);
    let BufResult(res, op) = run(&mut driver, op);
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::NotConnected);
    let ((buf, _), _, control_len, _) = op.into_inner();
    assert_eq!((buf, control_len), ([[7; 3]], 0));

    // The address is not one of this family.
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    a.set_nonblocking(true).unwrap();
    let to: SocketAddr = "[::1]:9".parse().unwrap();
    let BufResult(res, op) = run(&mut driver, SendTo::new(socket(a), [7; 3], to.into(), SEND));
    res.unwrap_err();
    assert_eq!(op.into_inner(), [7; 3]);
}
