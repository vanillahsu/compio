//! Only some ops may complete immediately between two polls. The others are
//! performed by the next poll, so they can still be cancelled without losing
//! data.

#![cfg(polling)]

use std::{
    cell::Cell,
    io::{self, Read, Write},
    net::Shutdown,
    os::{
        fd::{AsFd, BorrowedFd},
        unix::net::UnixStream,
    },
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    time::Duration,
};

use compio_buf::{BufResult, IntoInner};
use compio_driver::{
    AsSocketState, DriverType, Key, OpCode, Proactor, PushEntry, SharedFd,
    op::{Asyncify, CloseFile, CloseSocket, Recv, RecvFlags, Send, SendFlags, ShutdownSocket},
};

/// A socket which never knows whether it is empty.
struct Socket(UnixStream);

impl AsFd for Socket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl AsSocketState for Socket {}

type Op = Recv<Vec<u8>, SharedFd<Socket>>;

const LEN: usize = 100_000;

fn driver() -> Proactor {
    Proactor::builder()
        .driver_type(DriverType::Poll)
        .build()
        .unwrap()
}

/// Returns a socket which has `LEN` bytes, and its peer.
fn filled() -> (SharedFd<Socket>, UnixStream) {
    let (rx, mut tx) = UnixStream::pair().unwrap();
    let size = LEN * 4;
    socket2::SockRef::from(&tx).set_send_buffer_size(size).ok();
    socket2::SockRef::from(&rx).set_recv_buffer_size(size).ok();
    rx.set_nonblocking(true).unwrap();
    tx.set_nonblocking(true).unwrap();
    let data = (0..LEN).map(|i| i as u8).collect::<Vec<_>>();
    let mut sent = 0;
    while sent < LEN {
        match tx.write(&data[sent..]) {
            Ok(n) => sent += n,
            Err(e) => {
                assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
                break;
            }
        }
    }
    assert!(sent >= 1000);
    (SharedFd::new(Socket(rx)), tx)
}

fn recv(driver: &mut Proactor, rx: &SharedFd<Socket>) -> PushEntry<Key<Op>, BufResult<usize, Op>> {
    // One byte each, and not too fast.
    std::thread::sleep(Duration::from_micros(20));
    driver.push(Recv::new(
        rx.clone(),
        Vec::with_capacity(1),
        RecvFlags::empty(),
    ))
}

/// Receive until an op doesn't complete immediately.
fn exhaust(driver: &mut Proactor, rx: &SharedFd<Socket>, next: &mut u8) -> Key<Op> {
    for _ in 0..500 {
        match recv(driver, rx) {
            PushEntry::Ready(res) => check(res, next),
            PushEntry::Pending(key) => return key,
        }
    }
    panic!("the ops always complete immediately")
}

fn check(res: BufResult<usize, Op>, next: &mut u8) {
    let (len, op) = res.unwrap();
    let mut buf = op.into_inner();
    // SAFETY: The op received `len` bytes.
    unsafe { buf.set_len(len) };
    assert_eq!(buf, [*next]);
    *next = next.wrapping_add(1);
}

#[test]
fn delayed_ops_run_in_order() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let mut next = 0;
    for _ in 0..3 {
        let mut keys = vec![exhaust(&mut driver, &rx, &mut next)];
        for _ in 0..3 {
            match recv(&mut driver, &rx) {
                PushEntry::Pending(key) => keys.push(key),
                PushEntry::Ready(_) => panic!("it should not overtake the others"),
            }
        }
        // The fd of the driver isn't readable, so the caller should poll.
        assert!(driver.flush());
        driver.poll(None).unwrap();
        for key in keys {
            match driver.pop(key) {
                PushEntry::Ready(res) => check(res, &mut next),
                PushEntry::Pending(_) => panic!("the next poll should complete the op"),
            }
        }
    }
}

#[test]
fn cancel_delayed_op() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let mut next = 0;
    let key = exhaust(&mut driver, &rx, &mut next);
    let token = driver.register_cancel(&key);
    driver.cancel_token(token);
    driver.poll(Some(Duration::ZERO)).ok();
    let PushEntry::Ready(BufResult(res, _)) = driver.pop(key) else {
        panic!("it should be cancelled")
    };
    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::ECANCELED));

    // The drop of a future does the same.
    let key = exhaust(&mut driver, &rx, &mut next);
    driver.cancel(key);
    driver.poll(Some(Duration::ZERO)).ok();

    // No data is lost.
    let mut byte = [0];
    (&rx.0).read_exact(&mut byte).unwrap();
    assert_eq!(byte, [next]);
}

#[test]
fn drop_driver_with_delayed_op() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let key = exhaust(&mut driver, &rx, &mut 0);
    drop(driver);
    drop(key);
    assert!(rx.try_unwrap().is_ok(), "the op is leaked");
}

/// A file is closed even if the op is cancelled at once.
#[test]
fn cancelled_close() {
    for socket in [true, false] {
        for cancel in [true, false] {
            let mut driver = driver();
            let (rx, _tx) = filled();
            let _delayed = exhaust(&mut driver, &rx, &mut 0);

            let (fd, mut peer) = UnixStream::pair().unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            if socket {
                close(&mut driver, CloseSocket::new(fd.into()), cancel);
            } else {
                close(&mut driver, CloseFile::new(fd.into()), cancel);
            }
            drop(driver);
            assert_eq!(peer.read(&mut [0]).unwrap(), 0, "it should be closed");
        }
    }
}

fn close<O: OpCode + 'static>(driver: &mut Proactor, op: O, cancel: bool) {
    if let PushEntry::Pending(key) = driver.push(op)
        && cancel
    {
        driver.cancel(key);
        driver.poll(Some(Duration::ZERO)).ok();
    }
}

/// The panic of a submission belongs to the caller, not to the next poll.
#[test]
fn panic_in_submission() {
    let mut driver = Proactor::builder()
        .driver_type(DriverType::Poll)
        .thread_pool_limit(0)
        .build()
        .unwrap();
    let (rx, _tx) = filled();
    let _delayed = exhaust(&mut driver, &rx, &mut 0);
    let res = catch_unwind(AssertUnwindSafe(|| {
        driver.push(Asyncify::new(|| BufResult(Ok(0), ())))
    }));
    assert!(res.is_err());
    driver.poll(Some(Duration::ZERO)).unwrap();
}

/// A socket which panics if the flag is set.
struct Panicking(UnixStream, Rc<Cell<bool>>);

impl AsFd for Panicking {
    fn as_fd(&self) -> BorrowedFd<'_> {
        assert!(!self.1.get(), "intended panic");
        self.0.as_fd()
    }
}

impl AsSocketState for Panicking {}

/// The panic of a delayed op is resumed when the result is taken.
#[test]
fn panic_in_delayed_op() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let mut next = 0;
    let delayed = exhaust(&mut driver, &rx, &mut next);

    let panics = Rc::new(Cell::new(false));
    let socket = Panicking(UnixStream::pair().unwrap().0, panics.clone());
    let op = Recv::new(socket, Vec::<u8>::with_capacity(1), RecvFlags::empty());
    let PushEntry::Pending(key) = driver.push(op) else {
        panic!("it should be delayed")
    };
    panics.set(true);
    driver.poll(None).unwrap();
    panics.set(false);

    let PushEntry::Ready(res) = driver.pop(delayed) else {
        panic!("the other op should complete")
    };
    check(res, &mut next);
    let res = catch_unwind(AssertUnwindSafe(|| driver.pop(key).is_ready()));
    assert!(res.is_err());
}

/// The panic of a delayed op is not resumed when it's cancelled, because it may
/// be in a destructor.
#[test]
fn cancel_panicked_delayed_op() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let _delayed = exhaust(&mut driver, &rx, &mut 0);

    let panics = Rc::new(Cell::new(false));
    let socket = Panicking(UnixStream::pair().unwrap().0, panics.clone());
    let op = Recv::new(socket, Vec::<u8>::with_capacity(1), RecvFlags::empty());
    let PushEntry::Pending(key) = driver.push(op) else {
        panic!("it should be delayed")
    };
    panics.set(true);
    driver.poll(None).unwrap();
    panics.set(false);

    let res = driver.cancel(key).expect("the op is completed");
    assert_eq!(res.0.unwrap_err().kind(), io::ErrorKind::Other);
}

/// An op which is not delayed doesn't overtake the delayed ones.
#[test]
fn shutdown_after_delayed_send() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let mut next = 0;
    let delayed = exhaust(&mut driver, &rx, &mut next);

    let (fd, mut peer) = UnixStream::pair().unwrap();
    fd.set_nonblocking(true).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let fd = SharedFd::new(Socket(fd));
    let op = Send::new(fd.clone(), b"hello", SendFlags::empty());
    let PushEntry::Pending(send) = driver.push(op) else {
        panic!("it should be delayed")
    };
    let shutdown = driver.push(ShutdownSocket::new(fd, Shutdown::Write));

    let mut buf = vec![];
    peer.read_to_end(&mut buf).unwrap();
    assert_eq!(buf, b"hello");
    // The delayed ops are completed. The driver should not wait for more.
    assert!(driver.flush());
    driver.poll(None).unwrap();
    assert!(driver.pop(send).is_ready());
    let PushEntry::Ready(res) = driver.pop(delayed) else {
        panic!("it should complete")
    };
    check(res, &mut next);
    if let PushEntry::Ready(BufResult(res, _)) = shutdown {
        res.unwrap();
    }
}

/// A delayed op may be performed before the next poll. It is too late to cancel
/// it then, and the data should not be lost.
#[test]
fn cancel_performed_op() {
    let mut driver = driver();
    let (rx, _tx) = filled();
    let mut next = 0;
    let key = exhaust(&mut driver, &rx, &mut next);
    let socket = SharedFd::new(Socket(UnixStream::pair().unwrap().0));
    let _shutdown = driver.push(ShutdownSocket::new(socket, Shutdown::Write));

    let token = driver.register_cancel(&key);
    driver.cancel_token(token);
    driver.poll(None).unwrap();
    let PushEntry::Ready(res) = driver.pop(key) else {
        panic!("it should complete")
    };
    check(res, &mut next);
}
