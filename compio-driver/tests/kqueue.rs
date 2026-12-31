//! Regression tests for the direct kqueue backend: no wakeup may be lost, and
//! there should be no spurious one.

#![cfg(kqueue)]

use std::{
    cell::Cell,
    fs::File,
    io::{self, Read as _, Write},
    net::UdpSocket,
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd},
        unix::net::{UnixDatagram, UnixStream},
    },
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicU64, Ordering},
    task::Poll,
    time::{Duration, Instant},
};

use compio_buf::BufResult;
use compio_driver::{
    AsSocketState, Decision, Extra, Key, OpCode, OpType, PollOpCode, Proactor, PushEntry, SharedFd,
    op::{
        Asyncify, Interest, PollOnce, Read, Recv, RecvFlags, RecvVectored, Send, SendFlags,
        SendVectored, Write as WriteOp, WriteVectored,
    },
};

const TIMEOUT: Duration = Duration::from_secs(5);

/// A socket which remembers whether it is drained by the last receive, and
/// whether it is filled by the last send.
struct Socket {
    inner: OwnedFd,
    drained: Cell<bool>,
    full: Cell<bool>,
    /// A listener which had no more clients after the last accept.
    #[cfg(target_os = "freebsd")]
    accepted_all: Cell<bool>,
    id: u64,
}

impl Socket {
    fn new(inner: impl Into<OwnedFd>, drained: bool) -> SharedFd<Self> {
        Self::new_with_id(inner, drained, 0)
    }

    fn new_with_id(inner: impl Into<OwnedFd>, drained: bool, id: u64) -> SharedFd<Self> {
        SharedFd::new(Self {
            inner: inner.into(),
            drained: Cell::new(drained),
            full: Cell::new(false),
            #[cfg(target_os = "freebsd")]
            accepted_all: Cell::new(false),
            id,
        })
    }
}

impl AsFd for Socket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.inner.as_fd()
    }
}

impl AsSocketState for Socket {
    fn socket_id(&self) -> u64 {
        self.id
    }

    fn recv_poll_first(&self) -> bool {
        self.drained.get()
    }

    fn set_recv(&self, extra: &Extra) {
        if let Ok(nonempty) = extra.sock_nonempty() {
            self.drained.set(!nonempty);
        }
    }

    #[cfg(target_os = "freebsd")]
    fn accept_poll_first(&self) -> bool {
        self.accepted_all.get()
    }

    fn send_poll_first(&self) -> bool {
        self.full.get()
    }

    fn set_send_full(&self, full: bool) {
        self.full.set(full);
    }
}

fn pair() -> (SharedFd<Socket>, UnixStream) {
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    (Socket::new(a, false), b)
}

/// The driver registers the socket only once to receive from it.
fn pair_with_id() -> (SharedFd<Socket>, UnixStream) {
    static NEXT: AtomicU64 = AtomicU64::new(1);

    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    (Socket::new_with_id(a, false, id), b)
}

/// Run the test with both kinds of sockets.
fn with_and_without_id(test: impl Fn(fn() -> (SharedFd<Socket>, UnixStream))) {
    test(pair);
    test(pair_with_id);
}

fn recv(fd: &SharedFd<Socket>, len: usize) -> Recv<Vec<u8>, SharedFd<Socket>> {
    Recv::new(fd.clone(), Vec::with_capacity(len), RecvFlags::empty())
}

fn submit<T: OpCode + 'static>(driver: &mut Proactor, op: T) -> Key<T> {
    match driver.push(op) {
        PushEntry::Pending(key) => key,
        PushEntry::Ready(_) => panic!("the op should be pending"),
    }
}

fn wait<T: OpCode>(driver: &mut Proactor, mut key: Key<T>) -> io::Result<usize> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match driver.pop(key) {
            PushEntry::Ready(BufResult(res, _)) => return res,
            PushEntry::Pending(k) => key = k,
        }
        assert!(Instant::now() < deadline, "the op stalled");
        match driver.poll(Some(Duration::from_millis(100))) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::TimedOut => {}
            Err(e) => panic!("poll failed: {e}"),
        }
    }
}

fn run<T: OpCode + 'static>(driver: &mut Proactor, op: T) -> io::Result<usize> {
    let key = submit(driver, op);
    wait(driver, key)
}

/// Wait for the fd of the driver, as an external event loop does.
fn driver_readable(driver: &Proactor, timeout: Duration) -> bool {
    let mut fd = libc::pollfd {
        fd: driver.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    unsafe { libc::poll(&mut fd, 1, timeout.as_millis() as _) == 1 }
}

#[test]
fn read_remaining_data() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        b.write_all(&[0; 8]).unwrap();
        for _ in 0..2 {
            let op = Read::new(a.clone(), Vec::with_capacity(4));
            assert_eq!(run(&mut driver, op).unwrap(), 4);
        }
    });
}

#[test]
fn poll_ready_fd_repeatedly() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        b.write_all(&[0]).unwrap();
        for _ in 0..3 {
            for interest in [Interest::Readable, Interest::Writable] {
                run(&mut driver, PollOnce::new(a.clone(), interest)).unwrap();
            }
        }
    });
}

#[test]
fn one_event_for_many_waiters() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        let keys = [(); 4].map(|_| submit(&mut driver, recv(&a, 4)));
        b.write_all(&[0; 16]).unwrap();
        for key in keys {
            assert_eq!(wait(&mut driver, key).unwrap(), 4);
        }
    });
}

#[test]
fn eof_for_many_waiters() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, b) = pair();
        let keys = [(); 4].map(|_| submit(&mut driver, recv(&a, 4)));
        drop(b);
        for key in keys {
            assert_eq!(wait(&mut driver, key).unwrap(), 0);
        }
    });
}

#[test]
fn cancel_one_of_waiters() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        let first = submit(&mut driver, recv(&a, 4));
        let second = submit(&mut driver, recv(&a, 4));
        assert!(driver.cancel(first).is_none());
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, second).unwrap(), 4);

        // The registration is deleted with the last waiter, and then added
        // back.
        let key = submit(&mut driver, recv(&a, 4));
        assert!(driver.cancel(key).is_none());
        let key = submit(&mut driver, recv(&a, 4));
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
    });
}

/// A fd without any state.
struct Stateless<'a>(BorrowedFd<'a>);

impl AsFd for Stateless<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0
    }
}

impl AsSocketState for Stateless<'_> {}

/// The fd is not attached to the driver, which is allowed for polling.
#[test]
fn reuse_fd_without_attach() {
    let mut driver = Proactor::new().unwrap();
    // Choose a large number, or it may be taken by other tests.
    let (placeholder, _) = pair();
    let raw = unsafe { libc::fcntl(placeholder.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 200) };
    assert!(raw >= 200);
    for _ in 0..2 {
        let (a, mut b) = pair();
        // It closes the fd used in the last iteration.
        assert_eq!(unsafe { libc::dup2(a.as_raw_fd(), raw) }, raw);
        let fd = Stateless(unsafe { BorrowedFd::borrow_raw(raw) });
        let op = Recv::new(fd, Vec::<u8>::with_capacity(4), RecvFlags::empty());
        let key = submit(&mut driver, op);
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
    }
    drop(unsafe { OwnedFd::from_raw_fd(raw) });
}

#[test]
fn flush_submits_changes() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let key = submit(&mut driver, recv(&a, 4));
    assert!(!driver.flush());
    assert!(!driver_readable(&driver, Duration::ZERO));
    b.write_all(&[0; 4]).unwrap();
    assert!(driver_readable(&driver, TIMEOUT));
    driver.poll(Some(Duration::ZERO)).unwrap();
    assert!(matches!(driver.pop(key), PushEntry::Ready(_)));
}

#[test]
fn flush_reports_failed_change() {
    let mut driver = Proactor::new().unwrap();
    let fd = unsafe { BorrowedFd::borrow_raw(RawFd::MAX >> 8) };
    let key = submit(&mut driver, PollOnce::new(fd, Interest::Readable));
    assert!(driver.flush());
    let err = wait(&mut driver, key).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EBADF));
}

/// The changes are kept if the kernel fails the whole call, and the next poll
/// should still wait for events after submitting them.
#[test]
fn poll_waits_after_failed_flush() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let key = submit(&mut driver, recv(&a, 4));

    // Replace the kqueue with another file for a while to fail the call.
    let kq = driver.as_raw_fd();
    let null = File::open("/dev/null").unwrap();
    let saved = unsafe { BorrowedFd::borrow_raw(kq) }
        .try_clone_to_owned()
        .unwrap();
    assert_eq!(unsafe { libc::dup2(null.as_raw_fd(), kq) }, kq);
    let need_poll = driver.flush();
    assert_eq!(unsafe { libc::dup2(saved.as_raw_fd(), kq) }, kq);
    assert!(need_poll);

    let err = driver.poll(Some(Duration::from_millis(100))).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);

    b.write_all(&[0; 4]).unwrap();
    assert_eq!(wait(&mut driver, key).unwrap(), 4);
}

/// The number of failures is larger than the default size of the event list.
#[test]
fn many_failed_changes() {
    let mut driver = Proactor::builder().capacity(1).build().unwrap();
    let bad = unsafe { BorrowedFd::borrow_raw(100_000) };
    let keys = (0..200)
        .map(|_| submit(&mut driver, PollOnce::new(bad, Interest::Readable)))
        .collect::<Vec<_>>();
    let (a, _b) = pair();
    let good = submit(&mut driver, PollOnce::new(a, Interest::Writable));
    for key in keys {
        let err = wait(&mut driver, key).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EBADF));
    }
    wait(&mut driver, good).unwrap();
}

#[test]
fn blocking_op_completes_while_waiting() {
    let mut driver = Proactor::new().unwrap();
    let op = Asyncify::new(|| {
        std::thread::sleep(Duration::from_millis(100));
        BufResult(Ok(1), ())
    });
    let key = submit(&mut driver, op);
    driver.poll(Some(TIMEOUT)).unwrap();
    assert!(matches!(driver.pop(key), PushEntry::Ready(_)));
}

struct PanicOp(SharedFd<Socket>);

unsafe impl PollOpCode for PanicOp {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        Ok(Decision::wait_writable(self.0.as_raw_fd()))
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.0.as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        panic!("expected panic")
    }
}

#[test]
fn usable_after_panic() {
    let mut driver = Proactor::new().unwrap();
    let (a, _b) = pair();
    let _key = submit(&mut driver, PanicOp(a.clone()));
    catch_unwind(AssertUnwindSafe(|| driver.poll(Some(TIMEOUT)))).unwrap_err();
    run(&mut driver, PollOnce::new(a, Interest::Writable)).unwrap();
}

#[test]
fn no_spurious_wakeup() {
    const WAIT: Duration = Duration::from_millis(100);

    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let key = submit(&mut driver, recv(&a, 4));
    let waker = driver.waker();
    driver.update_waker(&key, &waker);
    b.write_all(&[0; 4]).unwrap();
    driver.poll(Some(TIMEOUT)).unwrap();
    assert!(matches!(driver.pop(key), PushEntry::Ready(_)));

    // The first iteration is after the waker of the driver is called by the op,
    // and there is no waiter for the data in all iterations.
    for _ in 0..3 {
        b.write_all(&[0]).unwrap();
        let start = Instant::now();
        let err = driver.poll(Some(WAIT)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(start.elapsed() >= WAIT);
    }
}

#[test]
fn huge_timeout() {
    for timeout in [Duration::from_secs(1 << 31), Duration::MAX] {
        let mut driver = Proactor::new().unwrap();
        let (a, _b) = pair();
        let key = submit(&mut driver, PollOnce::new(a, Interest::Writable));
        driver.poll(Some(timeout)).unwrap();
        assert!(matches!(driver.pop(key), PushEntry::Ready(_)));
    }
}

#[test]
fn recv_waits_first_if_drained() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();

        // There is more data to read.
        let key = submit(&mut driver, recv(&a, 4));
        b.write_all(&[0; 6]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert!(!a.drained.get());
        assert!(matches!(
            driver.push(recv(&a, 4)),
            PushEntry::Ready(BufResult(Ok(2), _))
        ));

        // There may be more data if the buffer is full.
        let key = submit(&mut driver, recv(&a, 4));
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert!(!a.drained.get());

        // A short read drains the socket.
        let key = submit(&mut driver, recv(&a, 8));
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert!(a.drained.get());

        // The data is not lost if it comes before the next op.
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(run(&mut driver, recv(&a, 8)).unwrap(), 4);
        assert!(a.drained.get());

        // The state is updated when a buffer is filled after waiting first.
        b.write_all(&[0; 8]).unwrap();
        assert_eq!(run(&mut driver, recv(&a, 4)).unwrap(), 4);
        assert!(!a.drained.get());
        assert!(matches!(
            driver.push(recv(&a, 8)),
            PushEntry::Ready(BufResult(Ok(4), _))
        ));

        // An empty buffer doesn't need any data, so it is always tried. There
        // should be some data, because it fails with EAGAIN on an empty Unix
        // socket since FreeBSD 15.
        b.write_all(&[0; 4]).unwrap();
        a.drained.set(true);
        assert!(matches!(
            driver.push(recv(&a, 0)),
            PushEntry::Ready(BufResult(Ok(0), _))
        ));
        assert_eq!(run(&mut driver, recv(&a, 8)).unwrap(), 4);

        drop(b);
        assert_eq!(run(&mut driver, recv(&a, 4)).unwrap(), 0);
    });
}

#[test]
fn peek_does_not_drain() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        let peek = Recv::new(a.clone(), Vec::<u8>::with_capacity(8), RecvFlags::PEEK);
        let key = submit(&mut driver, peek);
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert!(!a.drained.get());
        assert!(matches!(
            driver.push(recv(&a, 4)),
            PushEntry::Ready(BufResult(Ok(4), _))
        ));
    });
}

/// An empty datagram has no bytes to read, but it should complete the op.
#[test]
fn empty_datagram_after_drained() {
    let mut driver = Proactor::new().unwrap();
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    b.connect(a.local_addr().unwrap()).unwrap();
    a.set_nonblocking(true).unwrap();
    let a = Socket::new(a, true);

    b.send(&[]).unwrap();
    assert_eq!(run(&mut driver, recv(&a, 4)).unwrap(), 0);

    a.drained.set(true);
    let key = submit(&mut driver, recv(&a, 4));
    b.send(&[]).unwrap();
    assert_eq!(wait(&mut driver, key).unwrap(), 0);
}

/// The bytes of all datagrams are reported, but one is received at a time.
#[test]
fn short_datagram_does_not_drain() {
    let mut driver = Proactor::new().unwrap();
    let (a, b) = UnixDatagram::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    let a = Socket::new(a, true);

    b.send(&[0; 4]).unwrap();
    b.send(&[0; 4]).unwrap();
    assert_eq!(run(&mut driver, recv(&a, 16)).unwrap(), 4);
    assert!(!a.drained.get());
    assert!(matches!(
        driver.push(recv(&a, 16)),
        PushEntry::Ready(BufResult(Ok(4), _))
    ));
}

fn send(fd: &SharedFd<Socket>, len: usize) -> Send<Vec<u8>, SharedFd<Socket>> {
    Send::new(fd.clone(), vec![0; len], SendFlags::empty())
}

/// Send until the socket is full, and return the length sent.
fn fill(driver: &mut Proactor, fd: &SharedFd<Socket>) -> usize {
    const LEN: usize = 16 << 20;

    match driver.push(send(fd, LEN)) {
        PushEntry::Ready(BufResult(res, _)) => {
            let sent = res.unwrap();
            assert!(sent < LEN);
            assert!(fd.full.get());
            sent
        }
        PushEntry::Pending(_) => panic!("the first send should be tried"),
    }
}

#[test]
fn send_waits_first_if_full() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let sent = fill(&mut driver, &a);
    b.read_exact(&mut vec![0; sent]).unwrap();

    // It is still regarded as full, and the event is not lost.
    let key = submit(&mut driver, send(&a, 4));
    assert_eq!(wait(&mut driver, key).unwrap(), 4);
    assert!(!a.full.get());

    // A complete send doesn't fill the socket.
    assert!(matches!(
        driver.push(send(&a, 4)),
        PushEntry::Ready(BufResult(Ok(4), _))
    ));
    assert!(!a.full.get());

    // An empty buffer doesn't need any space, and tells nothing.
    a.full.set(true);
    assert!(matches!(
        driver.push(send(&a, 0)),
        PushEntry::Ready(BufResult(Ok(0), _))
    ));
    assert!(a.full.get());
}

#[test]
fn send_vectored_waits_first_if_full() {
    fn op(fd: &SharedFd<Socket>, len: usize) -> SendVectored<[Vec<u8>; 2], SharedFd<Socket>> {
        SendVectored::new(fd.clone(), [vec![0; len], vec![0; len]], SendFlags::empty())
    }

    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let PushEntry::Ready(BufResult(res, _)) = driver.push(op(&a, 8 << 20)) else {
        panic!("the first send should be tried");
    };
    assert!(a.full.get());
    b.read_exact(&mut vec![0; res.unwrap()]).unwrap();

    let key = submit(&mut driver, op(&a, 2));
    assert_eq!(wait(&mut driver, key).unwrap(), 4);
    assert!(!a.full.get());
    assert!(matches!(
        driver.push(op(&a, 2)),
        PushEntry::Ready(BufResult(Ok(4), _))
    ));
}

#[test]
fn many_senders_on_full_socket() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let sent = fill(&mut driver, &a);
    let keys = [(); 4].map(|_| submit(&mut driver, send(&a, 4)));

    let err = driver.poll(Some(Duration::from_millis(50))).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);

    b.read_exact(&mut vec![0; sent]).unwrap();
    for key in keys {
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
    }
}

#[test]
fn close_peer_of_full_socket() {
    let mut driver = Proactor::new().unwrap();
    let (a, b) = pair();
    fill(&mut driver, &a);
    let key = submit(&mut driver, send(&a, 4));
    drop(b);
    wait(&mut driver, key).unwrap_err();

    a.full.set(true);
    run(&mut driver, send(&a, 4)).unwrap_err();
}

#[test]
fn recv_vectored_waits_first_if_drained() {
    with_and_without_id(|pair| {
        fn op(fd: &SharedFd<Socket>, len: usize) -> RecvVectored<[Vec<u8>; 2], SharedFd<Socket>> {
            let bufs = [Vec::with_capacity(len / 2), Vec::with_capacity(len / 2)];
            RecvVectored::new(fd.clone(), bufs, RecvFlags::empty())
        }

        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();

        // There may be more data if both buffers are full.
        let key = submit(&mut driver, op(&a, 4));
        b.write_all(&[0; 6]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert!(!a.drained.get());
        assert!(matches!(
            driver.push(op(&a, 4)),
            PushEntry::Ready(BufResult(Ok(2), _))
        ));

        // A short read drains the socket, even if the first buffer is full.
        let key = submit(&mut driver, op(&a, 8));
        b.write_all(&[0; 6]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 6);
        assert!(a.drained.get());

        // The data is not lost if it comes before the next op.
        b.write_all(&[0; 6]).unwrap();
        let key = submit(&mut driver, op(&a, 8));
        assert_eq!(wait(&mut driver, key).unwrap(), 6);

        drop(b);
        assert_eq!(run(&mut driver, op(&a, 8)).unwrap(), 0);
    });
}

fn pipe(nonblocking: bool) -> (File, SharedFd<OwnedFd>) {
    let (r, w) = rustix::pipe::pipe().unwrap();
    if nonblocking {
        rustix::fs::fcntl_setfl(&w, rustix::fs::OFlags::NONBLOCK).unwrap();
    }
    (r.into(), SharedFd::new(w))
}

#[test]
fn small_write_does_not_wait() {
    let mut driver = Proactor::new().unwrap();
    let (mut r, w) = pipe(true);

    assert!(matches!(
        driver.push(WriteOp::new(w.clone(), vec![1; 4])),
        PushEntry::Ready(BufResult(Ok(4), _))
    ));
    assert!(matches!(
        driver.push(WriteVectored::new(w.clone(), [vec![2; 2], vec![3; 2]])),
        PushEntry::Ready(BufResult(Ok(4), _))
    ));
    let mut buf = [0; 8];
    r.read_exact(&mut buf).unwrap();
    assert_eq!(buf, [1, 1, 1, 1, 2, 2, 3, 3]);

    // A large one waits first.
    let key = submit(&mut driver, WriteOp::new(w, vec![0; 4097]));
    assert_eq!(wait(&mut driver, key).unwrap(), 4097);
}

#[test]
fn write_to_full_pipe() {
    let mut driver = Proactor::new().unwrap();
    let (mut r, w) = pipe(true);

    let mut written = 0;
    let key = loop {
        match driver.push(WriteOp::new(w.clone(), vec![0; 4096])) {
            PushEntry::Ready(res) => written += res.0.unwrap(),
            PushEntry::Pending(key) => break key,
        }
    };
    let err = driver.poll(Some(Duration::from_millis(20))).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);

    r.read_exact(&mut vec![0; written]).unwrap();
    let len = wait(&mut driver, key).unwrap();
    r.read_exact(&mut vec![0; len]).unwrap();

    drop(r);
    let PushEntry::Ready(res) = driver.push(WriteOp::new(w, vec![0; 4])) else {
        panic!("the op should fail immediately");
    };
    assert_eq!(res.0.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
}

/// A write to a blocking pipe should never block the driver. It's only tried
/// first if there is enough space.
#[test]
fn write_to_blocking_pipe() {
    let mut driver = Proactor::new().unwrap();
    let (mut r, w) = pipe(false);
    let mut written = 0;
    let key = loop {
        match driver.push(WriteOp::new(w.clone(), vec![0; 512])) {
            PushEntry::Ready(BufResult(res, _)) => written += res.unwrap(),
            // It may also wait because of too many ops completed before.
            PushEntry::Pending(key) => {
                poll_now(&mut driver);
                match driver.pop(key) {
                    PushEntry::Ready(BufResult(res, _)) => written += res.unwrap(),
                    PushEntry::Pending(key) => break key,
                }
            }
        }
    };
    assert!(written > 0);
    let vectored = submit(
        &mut driver,
        WriteVectored::new(w.clone(), [vec![0; 256], vec![0; 256]]),
    );
    r.read_exact(&mut vec![0; written]).unwrap();
    assert_eq!(wait(&mut driver, key).unwrap(), 512);
    assert_eq!(wait(&mut driver, vectored).unwrap(), 512);
    r.read_exact(&mut [0; 1024]).unwrap();

    let res = driver.push(WriteVectored::new(w, [vec![0; 2], vec![0; 2]]));
    assert!(matches!(res, PushEntry::Ready(BufResult(Ok(4), _))));
    r.read_exact(&mut [0; 4]).unwrap();
}

/// The driver should be polled from time to time even if every write succeeds
/// immediately, or a task that keeps writing blocks the timers.
#[test]
fn write_to_blocking_pipe_yields() {
    let mut driver = Proactor::new().unwrap();
    let (mut r, w) = pipe(false);
    for _ in 0..3 {
        let mut ready = 0;
        let key = loop {
            match driver.push(WriteOp::new(w.clone(), vec![0; 4])) {
                PushEntry::Ready(BufResult(res, _)) => assert_eq!(res.unwrap(), 4),
                PushEntry::Pending(key) => break key,
            }
            r.read_exact(&mut [0; 4]).unwrap();
            ready += 1;
            assert!(ready < 1000, "it never waits");
        };
        assert!(ready > 0);
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        r.read_exact(&mut [0; 4]).unwrap();
    }
}

/// A small write is tried first, but not before the ones submitted earlier.
#[test]
fn write_to_blocking_pipe_in_order() {
    let mut driver = Proactor::new().unwrap();
    let (mut r, w) = pipe(false);
    let large = submit(&mut driver, WriteOp::new(w.clone(), vec![1; 5000]));
    let small = submit(&mut driver, WriteOp::new(w, vec![2; 4]));
    assert_eq!(wait(&mut driver, large).unwrap(), 5000);
    assert_eq!(wait(&mut driver, small).unwrap(), 4);
    let mut buf = [0; 5004];
    r.read_exact(&mut buf).unwrap();
    assert!(buf[..5000].iter().all(|b| *b == 1));
    assert_eq!(buf[5000..], [2; 4]);
}

fn poll_now(driver: &mut Proactor) -> bool {
    match driver.poll(Some(Duration::ZERO)) {
        Ok(()) => true,
        Err(e) if e.kind() == io::ErrorKind::TimedOut => false,
        Err(e) => panic!("poll failed: {e}"),
    }
}

/// A cancelled receive has found the socket empty.
#[test]
fn recv_waits_first_after_cancel() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        let key = submit(&mut driver, recv(&a, 4));
        assert!(!a.drained.get());
        assert!(driver.cancel(key).is_none());
        assert!(poll_now(&mut driver));
        assert!(a.drained.get());

        // The data is not lost if it comes before the next op.
        b.write_all(&[0; 8]).unwrap();
        assert_eq!(run(&mut driver, recv(&a, 4)).unwrap(), 4);
        assert!(!a.drained.get());
        assert!(matches!(
            driver.push(recv(&a, 4)),
            PushEntry::Ready(BufResult(Ok(4), _))
        ));

        // A cancelled send tells nothing about it.
        fill(&mut driver, &a);
        let key = submit(&mut driver, send(&a, 4));
        assert!(driver.cancel(key).is_none());
        assert!(poll_now(&mut driver));
        assert!(!a.drained.get());
    });
}

/// The deletion replaces the pending registration of the same filter only.
#[test]
fn cancel_before_registered() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    fill(&mut driver, &a);
    let write = submit(&mut driver, send(&a, 4));

    // Neither registered nor known by the kernel.
    let key = submit(&mut driver, recv(&a, 4));
    assert!(driver.cancel(key).is_none());
    // Registered already, and then registered again.
    assert!(poll_now(&mut driver));
    let key = submit(&mut driver, recv(&a, 4));
    poll_now(&mut driver);
    assert!(driver.cancel(key).is_none());
    let key = submit(&mut driver, recv(&a, 4));
    assert!(driver.cancel(key).is_none());
    assert!(poll_now(&mut driver));

    // Nobody waits for it now.
    b.write_all(&[0; 4]).unwrap();
    assert!(!poll_now(&mut driver));
    assert_eq!(run(&mut driver, recv(&a, 4)).unwrap(), 4);

    // The send is still waiting.
    b.set_nonblocking(true).unwrap();
    let mut buf = vec![0; 65536];
    while b.read(&mut buf).is_ok_and(|len| len > 0) {}
    assert_eq!(wait(&mut driver, write).unwrap(), 4);
}

/// The remaining data of a closed peer can be read without waiting.
#[test]
fn recv_remaining_data_after_eof() {
    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (a, mut b) = pair();
        a.drained.set(true);
        b.write_all(&[0; 8]).unwrap();
        drop(b);
        assert_eq!(run(&mut driver, recv(&a, 4)).unwrap(), 4);
        assert!(!a.drained.get());
        for len in [4, 0] {
            match driver.push(recv(&a, 4)) {
                PushEntry::Ready(BufResult(res, _)) => assert_eq!(res.unwrap(), len),
                PushEntry::Pending(_) => panic!("the op should be completed"),
            }
        }
    });
}

/// Submit a receive for each of the sockets, all of which have data.
#[allow(clippy::type_complexity)]
fn recv_many(
    driver: &mut Proactor,
    count: usize,
) -> Vec<(
    SharedFd<Socket>,
    UnixStream,
    Option<Key<Recv<Vec<u8>, SharedFd<Socket>>>>,
)> {
    (0..count)
        .map(|i| {
            let (a, mut b) = if i % 3 == 0 { pair() } else { pair_with_id() };
            let key = submit(driver, recv(&a, 4));
            b.write_all(&[0; 4]).unwrap();
            (a, b, Some(key))
        })
        .collect()
}

/// The tasks should have a chance to run before all events are dispatched, and
/// the driver should not wait until then.
#[test]
fn many_events_in_batches() {
    const COUNT: usize = 100;

    let mut driver = Proactor::new().unwrap();
    let mut ops = recv_many(&mut driver, COUNT);
    let start = Instant::now();
    let mut polls = 0;
    let mut total = 0;
    while total < COUNT {
        driver.poll(Some(TIMEOUT)).unwrap();
        polls += 1;
        let mut completed = 0;
        for (.., op) in &mut ops {
            match op.take().map(|key| driver.pop(key)) {
                Some(PushEntry::Ready(BufResult(res, _))) => {
                    assert_eq!(res.unwrap(), 4);
                    completed += 1;
                }
                Some(PushEntry::Pending(key)) => *op = Some(key),
                None => {}
            }
        }
        assert!(completed > 0 && completed < COUNT / 2);
        total += completed;
        // The fd of the driver may be not readable, so the caller shouldn't
        // wait for it.
        assert!(total == COUNT || driver.flush());
    }
    assert!(polls > 1);
    assert!(start.elapsed() < TIMEOUT);
    // Nothing is left.
    assert!(!poll_now(&mut driver));
}

/// An op is cancelled after its event is reported, but before the event is
/// dispatched. Then the event belongs to nobody, or to a new op.
#[test]
fn cancel_before_dispatched() {
    let mut driver = Proactor::new().unwrap();
    let mut ops = recv_many(&mut driver, 60);
    driver.poll(Some(TIMEOUT)).unwrap();

    let mut cancelled = 0;
    let mut again = vec![];
    for (i, (a, _, op)) in ops.iter_mut().enumerate() {
        let PushEntry::Pending(key) = driver.pop(op.take().unwrap()) else {
            continue;
        };
        assert!(driver.cancel(key).is_none());
        cancelled += 1;
        if i % 2 == 0 {
            again.push(submit_or_ready(&mut driver, recv(a, 4)));
        }
    }
    assert!(cancelled > 0);
    for op in again {
        let len = match op {
            Ok(len) => len,
            Err(key) => wait(&mut driver, key).unwrap(),
        };
        assert_eq!(len, 4);
    }
    while poll_now(&mut driver) {}
}

fn submit_or_ready<T: OpCode + 'static>(driver: &mut Proactor, op: T) -> Result<usize, Key<T>> {
    match driver.push(op) {
        PushEntry::Pending(key) => Err(key),
        PushEntry::Ready(BufResult(res, _)) => Ok(res.unwrap()),
    }
}

/// The failures should not be left to the next poll, when the fd may have been
/// reused by another op.
#[test]
fn failed_changes_in_one_poll() {
    let mut driver = Proactor::new().unwrap();
    let _ops = recv_many(&mut driver, 40);
    let bad = unsafe { BorrowedFd::borrow_raw(RawFd::MAX >> 8) };
    let keys = (0..40)
        .map(|_| submit(&mut driver, PollOnce::new(bad, Interest::Readable)))
        .collect::<Vec<_>>();
    driver.poll(Some(TIMEOUT)).unwrap();
    for key in keys {
        let PushEntry::Ready(BufResult(res, _)) = driver.pop(key) else {
            panic!("the failure is not handled")
        };
        assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EBADF));
    }
}

/// An op which makes the decision before it is pinned.
struct UnpinnedOp {
    fd: SharedFd<Socket>,
    decision: Option<io::Result<Decision>>,
}

unsafe impl PollOpCode for UnpinnedOp {
    type Control = ();

    fn pre_submit(&mut self, _: &mut Self::Control) -> io::Result<Decision> {
        panic!("the decision has been made")
    }

    fn pre_submit_unpinned(&mut self) -> Option<io::Result<Decision>> {
        Some(self.decision.take().unwrap())
    }

    fn op_type(&mut self, _: &mut Self::Control) -> Option<OpType> {
        Some(OpType::fd(self.fd.as_raw_fd()))
    }

    fn operate(&mut self, _: &mut Self::Control) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(2))
    }
}

#[test]
fn decide_before_pinned() {
    let mut driver = Proactor::new().unwrap();
    let (a, _b) = pair();
    let mut push = |decision| {
        driver.push(UnpinnedOp {
            fd: a.clone(),
            decision: Some(decision),
        })
    };

    let PushEntry::Ready(BufResult(res, _)) = push(Ok(Decision::Completed(1))) else {
        panic!("the op has completed")
    };
    assert_eq!(res.unwrap(), 1);
    let err = io::Error::from_raw_os_error(libc::EPIPE);
    let PushEntry::Ready(BufResult(res, _)) = push(Err(err)) else {
        panic!("the op has failed")
    };
    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EPIPE));
    let PushEntry::Pending(key) = push(Ok(Decision::wait_writable(a.as_raw_fd()))) else {
        panic!("the op should wait")
    };
    assert_eq!(wait(&mut driver, key).unwrap(), 2);
}

/// The buffer is moved with the op after the send is tried.
#[test]
fn send_inline_buffer_after_full() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair();
    let sent = fill(&mut driver, &a);
    // Try to send again even if it is full.
    a.full.set(false);
    let op = Send::new(a.clone(), [1u8, 2, 3, 4], SendFlags::empty());
    let key = submit(&mut driver, op);
    b.read_exact(&mut vec![0; sent]).unwrap();
    assert_eq!(wait(&mut driver, key).unwrap(), 4);
    let mut buf = [0; 4];
    b.read_exact(&mut buf).unwrap();
    assert_eq!(buf, [1, 2, 3, 4]);

    // An error is reported immediately.
    drop(b);
    let op = Send::new(a, [0u8; 4], SendFlags::empty());
    let PushEntry::Ready(BufResult(res, _)) = driver.push(op) else {
        panic!("the send should fail")
    };
    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EPIPE));
}

/// Count the wakeups when `count` messages come, and nobody waits for them.
fn wakeups_without_waiters(driver: &mut Proactor, peer: &mut UnixStream, count: usize) -> usize {
    (0..count)
        .filter(|_| {
            peer.write_all(&[0; 4]).unwrap();
            poll_now(driver)
        })
        .count()
}

/// The registration of a socket with an id is kept, but not forever.
#[test]
fn few_spurious_wakeups_with_id() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair_with_id();
    for _ in 0..3 {
        // Completed, and then cancelled.
        let key = submit(&mut driver, recv(&a, 64));
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert!(wakeups_without_waiters(&mut driver, &mut b, 6) <= 2);
        assert_eq!(run_or_ready(&mut driver, recv(&a, 64)).unwrap(), 24);

        let key = submit(&mut driver, recv(&a, 64));
        poll_now(&mut driver);
        assert!(driver.cancel(key).is_none());
        assert!(poll_now(&mut driver));
        assert!(wakeups_without_waiters(&mut driver, &mut b, 6) <= 2);
        assert_eq!(run_or_ready(&mut driver, recv(&a, 64)).unwrap(), 24);
    }
}

/// The registration is also kept if the op waits without a try, so the next
/// message wakes the driver.
#[test]
fn registered_with_id_if_drained() {
    let mut driver = Proactor::new().unwrap();
    for vectored in [false, true] {
        let (a, mut b) = pair_with_id();
        a.drained.set(true);
        if vectored {
            let bufs = [Vec::with_capacity(32), Vec::<u8>::with_capacity(32)];
            let op = RecvVectored::new(a.clone(), bufs, RecvFlags::empty());
            let key = submit(&mut driver, op);
            b.write_all(&[0; 4]).unwrap();
            assert_eq!(wait(&mut driver, key).unwrap(), 4);
        } else {
            let key = submit(&mut driver, recv(&a, 64));
            b.write_all(&[0; 4]).unwrap();
            assert_eq!(wait(&mut driver, key).unwrap(), 4);
        }
        let wakeups = wakeups_without_waiters(&mut driver, &mut b, 6);
        assert!((1..=2).contains(&wakeups), "{vectored} {wakeups}");
    }
}

/// The kernel doesn't change the mode of the registration, if it is used by an
/// op without the id later.
#[test]
fn few_spurious_wakeups_with_mixed_ops() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair_with_id();
    for cancel in [false, true, false, true] {
        let key = submit(&mut driver, recv(&a, 64));
        b.write_all(&[0; 4]).unwrap();
        assert_eq!(wait(&mut driver, key).unwrap(), 4);

        let key = submit(&mut driver, PollOnce::new(a.clone(), Interest::Readable));
        poll_now(&mut driver);
        if cancel {
            assert!(driver.cancel(key).is_none());
            assert!(poll_now(&mut driver));
        } else {
            b.write_all(&[0; 4]).unwrap();
            wait(&mut driver, key).unwrap();
        }
        assert!(wakeups_without_waiters(&mut driver, &mut b, 6) <= 2);

        let len = if cancel { 24 } else { 28 };
        assert_eq!(run_or_ready(&mut driver, recv(&a, 64)).unwrap(), len);
    }
}

/// Ops with and without the id wait for the same socket.
#[test]
fn mixed_waiters() {
    let mut driver = Proactor::new().unwrap();
    let (a, mut b) = pair_with_id();
    for i in 0..24 {
        let poll =
            |driver: &mut Proactor| submit(driver, PollOnce::new(a.clone(), Interest::Readable));
        let before = (i % 2 == 0).then(|| poll(&mut driver));
        let key = submit(&mut driver, recv(&a, 4));
        let after = (i % 3 == 0).then(|| poll(&mut driver));
        if i % 4 < 2 {
            poll_now(&mut driver);
        }
        // There are still 4 bytes for the last one.
        b.write_all(&[0; 8]).unwrap();
        for key in before.into_iter().chain(after) {
            wait(&mut driver, key).unwrap();
        }
        assert_eq!(wait(&mut driver, key).unwrap(), 4);
        assert_eq!(run_or_ready(&mut driver, recv(&a, 4)).unwrap(), 4);
    }
}

/// A new socket takes the fd of the closed one, which was registered.
#[test]
fn reuse_registered_fd() {
    let mut driver = Proactor::new().unwrap();
    // Choose a large number, or it may be taken by other tests.
    let (placeholder, _) = pair();
    let raw = unsafe { libc::fcntl(placeholder.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 300) };
    assert!(raw >= 300);
    let mut fd = unsafe { OwnedFd::from_raw_fd(raw) };
    for id in 1..=30 {
        let (a, mut b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        // It closes the socket used in the last iteration.
        assert_eq!(unsafe { libc::dup2(a.as_raw_fd(), raw) }, raw);
        let socket = Socket::new_with_id(fd, false, id);
        let key = submit(&mut driver, recv(&socket, 64));
        if id % 2 == 0 {
            poll_now(&mut driver);
        }
        if id % 3 == 0 {
            // The registration is kept.
            assert!(driver.cancel(key).is_none());
            poll_now(&mut driver);
        } else {
            b.write_all(&[0; 4]).unwrap();
            assert_eq!(wait(&mut driver, key).unwrap(), 4);
        }
        fd = socket.try_unwrap().ok().unwrap().inner;
    }
}

/// The peer keeps sending to a slow receiver, while the driver is busy with
/// another socket. It should be woken up only a few times for each receive.
#[test]
fn slow_receiver() {
    const ROUNDS: usize = 50;
    const MESSAGES: usize = 20;

    with_and_without_id(|pair| {
        let mut driver = Proactor::new().unwrap();
        let (slow, mut slow_peer) = pair();
        let (busy, mut busy_peer) = pair();
        let mut polls = 0;
        for _ in 0..ROUNDS {
            let mut len = 0;
            let key = submit(&mut driver, recv(&slow, 8));
            for _ in 0..MESSAGES {
                slow_peer.write_all(&[0; 8]).unwrap();
                let mut key = submit(&mut driver, recv(&busy, 8));
                busy_peer.write_all(&[0; 4]).unwrap();
                loop {
                    driver.poll(Some(TIMEOUT)).unwrap();
                    polls += 1;
                    match driver.pop(key) {
                        PushEntry::Ready(BufResult(res, _)) => {
                            assert_eq!(res.unwrap(), 4);
                            break;
                        }
                        PushEntry::Pending(k) => key = k,
                    }
                }
            }
            len += wait(&mut driver, key).unwrap();
            // All of the data is still there.
            while len < MESSAGES * 8 {
                len += run_or_ready(&mut driver, recv(&slow, 24)).unwrap();
            }
            assert_eq!(len, MESSAGES * 8);
        }
        assert!(polls <= ROUNDS * (MESSAGES + 3), "polled {polls} times");
    });
}

fn run_or_ready<T: OpCode + 'static>(driver: &mut Proactor, op: T) -> io::Result<usize> {
    match submit_or_ready(driver, op) {
        Ok(len) => Ok(len),
        Err(key) => wait(driver, key),
    }
}

/// The events which are not dispatched yet should be ignored if the fd is
/// closed and reused.
#[test]
fn stale_event_of_reused_fd() {
    let mut driver = Proactor::new().unwrap();
    // More than the events dispatched in one poll.
    let mut ops: Vec<_> = (0..60)
        .map(|_| {
            let (a, b) = UnixStream::pair().unwrap();
            let fd = SharedFd::new(OwnedFd::from(a));
            let key = submit(&mut driver, PollOnce::new(fd.clone(), Interest::Writable));
            (fd, b, key)
        })
        .collect();
    let (mut full, _peer) = UnixStream::pair().unwrap();
    full.set_nonblocking(true).unwrap();
    for len in [4096, 1] {
        while full.write(&vec![0; len]).is_ok() {}
    }
    driver.poll(Some(TIMEOUT)).unwrap();

    let (fd, _b, key) = ops.pop().unwrap();
    assert!(driver.cancel(key).is_none());
    // Release the cancelled op. Some events are still not dispatched.
    driver.poll(Some(Duration::ZERO)).unwrap();
    let raw = fd.as_raw_fd();
    drop(fd.try_unwrap().ok().unwrap());
    // SAFETY: the new fd is owned.
    let new = unsafe { OwnedFd::from_raw_fd(libc::fcntl(full.as_raw_fd(), libc::F_DUPFD, raw)) };
    if new.as_raw_fd() != raw {
        // The fd is taken by another test.
        return;
    }

    let mut key = submit(
        &mut driver,
        PollOnce::new(SharedFd::new(new), Interest::Writable),
    );
    for _ in 0..8 {
        driver.poll(Some(Duration::from_millis(20))).ok();
        key = match driver.pop(key) {
            PushEntry::Pending(key) => key,
            PushEntry::Ready(_) => panic!("a full socket is reported as writable"),
        };
    }
}

/// The socket is registered only once, so the event which is not dispatched yet
/// is the only one, and should not be ignored.
#[test]
fn undispatched_event_after_cancelled() {
    const COUNT: usize = 60;

    let mut driver = Proactor::new().unwrap();
    let mut sockets: Vec<_> = (0..COUNT).map(|_| pair_with_id()).collect();
    let keys: Vec<_> = sockets
        .iter()
        .map(|(fd, _)| submit(&mut driver, recv(fd, 16)))
        .collect();
    driver.poll(Some(Duration::ZERO)).ok();
    for (_, peer) in &mut sockets {
        peer.write_all(&[1; 8]).unwrap();
    }
    // Only some of the events are dispatched.
    driver.poll(Some(TIMEOUT)).unwrap();
    let mut undispatched = vec![];
    for (key, (fd, _peer)) in keys.into_iter().zip(&sockets) {
        match driver.pop(key) {
            PushEntry::Ready(BufResult(res, _)) => assert_eq!(res.unwrap(), 8),
            PushEntry::Pending(key) => {
                // The data may still be received by the cancelled op.
                assert!(driver.cancel(key).is_none());
                undispatched.push(fd);
            }
        }
    }
    assert!(!undispatched.is_empty());
    for fd in undispatched {
        // Wait for the event instead of receiving immediately.
        fd.drained.set(true);
        assert_eq!(run(&mut driver, recv(fd, 16)).unwrap(), 8);
    }
}

/// A receive with flags doesn't tell whether the socket is empty, even if it is
/// cancelled.
#[test]
fn cancel_recv_with_flags() {
    let mut driver = Proactor::new().unwrap();
    for (flags, drained) in [(RecvFlags::empty(), true), (RecvFlags::PEEK, false)] {
        let (fd, _peer) = pair();
        let op = Recv::new(fd.clone(), Vec::with_capacity(16), flags);
        let key = submit(&mut driver, op);
        driver.poll(Some(Duration::ZERO)).ok();
        assert!(driver.cancel(key).is_none());
        driver.poll(Some(TIMEOUT)).unwrap();
        assert_eq!(fd.drained.get(), drained);

        let (fd, _peer) = pair();
        let bufs = [Vec::with_capacity(16)];
        let key = submit(&mut driver, RecvVectored::new(fd.clone(), bufs, flags));
        driver.poll(Some(Duration::ZERO)).ok();
        assert!(driver.cancel(key).is_none());
        driver.poll(Some(TIMEOUT)).unwrap();
        assert_eq!(fd.drained.get(), drained);
    }
}

/// An op should complete even if it is always submitted again before its event
/// is dispatched, because other fds are ready as well.
#[test]
fn resubmitted_among_ready_fds() {
    fn check(id: bool, wait: fn(&SharedFd<Socket>) -> PollOnce<SharedFd<Socket>>) {
        let mut driver = Proactor::new().unwrap();
        // More than the events dispatched in one poll.
        let busy: Vec<_> = (0..40).map(|_| pair()).collect();
        let writable = |fd: &SharedFd<Socket>| PollOnce::new(fd.clone(), Interest::Writable);
        let mut keys: Vec<_> = busy
            .iter()
            .map(|(fd, _)| submit(&mut driver, writable(fd)))
            .collect();

        let (fd, mut peer) = if id { pair_with_id() } else { pair() };
        peer.write_all(&[1; 8]).unwrap();
        fd.drained.set(true);
        for i in 0..100 {
            // Take turns to test both kinds of ops.
            let received = if i % 2 == 0 {
                let key = submit(&mut driver, wait(&fd));
                driver.poll(Some(TIMEOUT)).unwrap();
                complete_or_cancel(&mut driver, key)
            } else {
                fd.drained.set(true);
                let key = submit(&mut driver, recv(&fd, 16));
                driver.poll(Some(TIMEOUT)).unwrap();
                complete_or_cancel(&mut driver, key)
            };
            if received {
                return;
            }
            keys = keys
                .into_iter()
                .zip(&busy)
                .map(|(key, (fd, _))| match driver.pop(key) {
                    PushEntry::Pending(key) => key,
                    PushEntry::Ready(_) => submit(&mut driver, writable(fd)),
                })
                .collect();
        }
        panic!("the op never completes");
    }

    fn complete_or_cancel<T: OpCode + 'static>(driver: &mut Proactor, key: Key<T>) -> bool {
        match driver.pop(key) {
            PushEntry::Ready(_) => true,
            PushEntry::Pending(key) => driver.cancel(key).is_some(),
        }
    }

    for id in [false, true] {
        check(id, |fd| PollOnce::new(fd.clone(), Interest::Readable));
    }
}

/// Small writes to a regular file don't wait for an event, and are in order.
#[test]
fn write_file() {
    let mut driver = Proactor::new().unwrap();
    let mut file = tempfile::tempfile().unwrap();
    let fd = SharedFd::new(file.try_clone().unwrap());

    let mut pending = Vec::new();
    let mut expected = Vec::new();
    for i in 0..100u8 {
        expected.extend([i; 3]);
        let res = if i % 2 == 0 {
            driver
                .push(WriteOp::new(fd.clone(), vec![i; 3]))
                .map_ready(|res| res.0)
                .map_pending(|key| pending.push(Box::new(key) as Box<dyn std::any::Any>))
        } else {
            driver
                .push(WriteVectored::new(fd.clone(), [vec![i; 2], vec![i]]))
                .map_ready(|res| res.0)
                .map_pending(|key| pending.push(Box::new(key) as Box<dyn std::any::Any>))
        };
        match res {
            PushEntry::Ready(res) => assert_eq!(res.unwrap(), 3),
            // Timers and other tasks should be able to run.
            PushEntry::Pending(()) => assert!(i >= 8),
        }
    }
    assert!(!pending.is_empty());

    let start = Instant::now();
    let mut data = Vec::new();
    while data.len() < expected.len() {
        assert!(start.elapsed() < TIMEOUT);
        driver.poll(Some(Duration::from_millis(10))).ok();
        io::Seek::rewind(&mut file).unwrap();
        data.clear();
        file.read_to_end(&mut data).unwrap();
        io::Seek::seek(&mut file, io::SeekFrom::End(0)).unwrap();
    }
    assert_eq!(data, expected);
}

/// A shared memory object looks like a regular file, but the kernel rejects its
/// events.
#[cfg(target_os = "freebsd")]
#[test]
fn write_memfd() {
    let mut driver = Proactor::new().unwrap();
    let raw = unsafe { libc::memfd_create(c"compio".as_ptr(), 0) };
    assert!(raw >= 0, "{}", io::Error::last_os_error());
    let file = unsafe { File::from_raw_fd(raw) };
    let fd = SharedFd::new(file.try_clone().unwrap());

    for len in std::iter::repeat_n(10, 100).chain([5000]) {
        let res = match driver.push(WriteOp::new(fd.clone(), vec![1u8; len])) {
            PushEntry::Ready(res) => res.0,
            PushEntry::Pending(key) => wait(&mut driver, key),
        };
        assert_eq!(res.unwrap(), len);
    }
    assert_eq!(file.metadata().unwrap().len(), 6000);
}

/// The error of a listener which is shut down is returned only once. It should
/// not be lost if the event is not dispatched before the next accept.
#[cfg(target_os = "freebsd")]
#[test]
fn undispatched_shutdown() {
    use compio_driver::op::Accept;

    const COUNT: usize = 60;

    let mut undispatched = 0;
    // The kernel decides the order of the events.
    for pos in (0..=COUNT).step_by(6) {
        for cancel in [false, true] {
            let mut driver = Proactor::new().unwrap();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let raw = listener.as_raw_fd();
            let fd = Socket::new(listener, false);
            fd.accepted_all.set(true);

            let mut first = None;
            let mut others = vec![];
            for i in 0..=COUNT {
                if i == pos {
                    first = Some(submit(&mut driver, Accept::new(fd.clone())));
                } else {
                    let (a, b) = UnixStream::pair().unwrap();
                    let a = SharedFd::new(OwnedFd::from(a));
                    others.push((b, submit(&mut driver, PollOnce::new(a, Interest::Writable))));
                }
            }
            unsafe { libc::shutdown(raw, libc::SHUT_RDWR) };
            driver.poll(Some(TIMEOUT)).unwrap();

            let first = match driver.pop(first.unwrap()) {
                PushEntry::Ready(BufResult(res, _)) => {
                    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::ECONNABORTED));
                    continue;
                }
                PushEntry::Pending(key) => key,
            };
            undispatched += 1;
            // One of the waiters gets the error.
            let mut keys = vec![];
            if cancel {
                assert!(driver.cancel(first).is_none());
            } else {
                keys.push(first);
            }
            keys.push(submit(&mut driver, Accept::new(fd.clone())));
            let deadline = Instant::now() + TIMEOUT;
            'outer: loop {
                assert!(Instant::now() < deadline, "the error is lost");
                driver.poll(Some(Duration::from_millis(10))).ok();
                for key in std::mem::take(&mut keys) {
                    match driver.pop(key) {
                        PushEntry::Ready(BufResult(res, _)) => {
                            assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::ECONNABORTED));
                            break 'outer;
                        }
                        PushEntry::Pending(key) => keys.push(key),
                    }
                }
            }
        }
    }
    assert!(undispatched > 0);
}

/// FreeBSD is late by 5% of the timeout if it is waited for at once.
#[test]
fn accurate_timeout() {
    const TIMEOUT: Duration = Duration::from_millis(600);
    const MAX_LATE: Duration = Duration::from_millis(12);

    let mut driver = Proactor::new().unwrap();
    driver.poll(Some(Duration::ZERO)).ok();
    // The machine may be busy, so once is enough.
    let mut late = vec![];
    while late.len() < 10 {
        let start = Instant::now();
        let err = driver.poll(Some(TIMEOUT)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        late.push(start.elapsed().checked_sub(TIMEOUT).expect("too early"));
        if late.last() < Some(&MAX_LATE) {
            return;
        }
    }
    panic!("always late: {late:?}");
}

/// The events should be reported in each part of the time.
#[test]
fn event_before_timeout() {
    for delay in [50, 370, 392] {
        for wake in [false, true] {
            // The machine may be busy, so once is enough.
            let delay = Duration::from_millis(delay);
            assert!(
                (0..10).any(|_| poll_with_event_after(delay, wake)),
                "always late, {delay:?}, {wake}"
            );
        }
    }
}

/// Returns false if the event is reported late, or not by the first poll.
fn poll_with_event_after(delay: Duration, wake: bool) -> bool {
    const TIMEOUT: Duration = Duration::from_millis(400);
    const LONG_TIMEOUT: Duration = Duration::from_secs(20);

    let mut driver = Proactor::new().unwrap();
    driver.poll(Some(Duration::ZERO)).ok();
    let (mut tx, rx) = UnixStream::pair().unwrap();
    let fd = SharedFd::new(rx);
    driver.attach(fd.as_raw_fd()).unwrap();
    let PushEntry::Pending(key) = driver.push(PollOnce::new(fd, Interest::Readable)) else {
        panic!("there is no data yet");
    };
    let waker = driver.waker();
    let start = Instant::now();
    let thread = std::thread::spawn(move || {
        // Sleeping may take some 5% longer.
        std::thread::sleep(delay - Duration::from_millis(40));
        while start.elapsed() < delay {
            std::hint::spin_loop();
        }
        if wake {
            waker.wake();
        } else {
            tx.write_all(b"x").unwrap();
        }
        tx
    });
    let res = driver.poll(Some(TIMEOUT));
    let end = start.elapsed();
    let _tx = thread.join().unwrap();
    if let Err(e) = &res {
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        // FreeBSD reports a timeout even if there was an event before, if the
        // thread doesn't run again until the deadline. The event isn't lost:
        // the next poll doesn't wait, but it may report a timeout if the
        // driver was woken while it didn't wait.
        let start = Instant::now();
        let res = driver.poll(Some(LONG_TIMEOUT));
        assert!(start.elapsed() < LONG_TIMEOUT, "the event is lost, {wake}");
        assert!(wake || res.is_ok());
    }
    if !wake {
        assert!(driver.pop(key).is_ready());
    }
    res.is_ok() && end < delay + Duration::from_millis(100)
}
