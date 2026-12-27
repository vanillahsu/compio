//! Fds shared with other processes, such as an inherited stdout, may be
//! blocking, and writing to them should not block the runtime.

#![cfg(unix)]

use std::{
    io,
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixStream,
    },
    sync::mpsc,
    thread,
    time::Duration,
};

use compio_buf::BufResult;
use compio_io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use compio_runtime::{
    Runtime,
    fd::AsyncFd,
    spawn,
    time::{sleep, timeout},
};

const TIMEOUT: Duration = Duration::from_secs(20);
const LEN: usize = 1 << 20;

/// Run the test with a new runtime. A timer of the runtime is useless if the
/// thread is blocked, so wait for it in this thread.
fn run<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        Runtime::new().unwrap().block_on(test());
        tx.send(()).ok();
    });
    if rx.recv_timeout(TIMEOUT) == Err(mpsc::RecvTimeoutError::Timeout) {
        panic!("the runtime is blocked");
    }
    handle.join().unwrap();
}

fn async_fd(fd: impl Into<OwnedFd>) -> AsyncFd<OwnedFd> {
    AsyncFd::new(fd.into()).unwrap()
}

fn pipe() -> (AsyncFd<OwnedFd>, AsyncFd<OwnedFd>) {
    let (rx, tx) = io::pipe().unwrap();
    (async_fd(rx), async_fd(tx))
}

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

async fn write_and_read(mut rx: AsyncFd<OwnedFd>, mut tx: AsyncFd<OwnedFd>) {
    let writer = spawn(async move { tx.write_all(data(LEN)).await.0 });
    let BufResult(res, received) = rx.read_to_end(vec![]).await;
    res.unwrap();
    writer.await.unwrap().unwrap();
    assert!(received == data(LEN));
}

#[test]
fn write_pipe() {
    run(|| async {
        let (rx, tx) = pipe();
        write_and_read(rx, tx).await;
    });
}

#[test]
fn write_socket() {
    run(|| async {
        let (rx, tx) = UnixStream::pair().unwrap();
        write_and_read(async_fd(rx), async_fd(tx)).await;
    });
}

/// Named pipes are sockets internally on macOS.
#[test]
fn write_fifo() {
    run(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fifo");
        nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap();
        // Opening one end waits for the other.
        let reader = thread::spawn({
            let path = path.clone();
            move || std::fs::File::open(path).unwrap()
        });
        let tx = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        let (mut rx, mut tx) = (async_fd(reader.join().unwrap()), async_fd(tx));
        // Fill it with small writes.
        let mut written = 0;
        while let Ok(res) = timeout(Duration::from_millis(200), tx.write(data(300))).await {
            written += res.0.unwrap();
        }
        rx.read_exact(Vec::with_capacity(written)).await.unwrap();
        // macOS doesn't wake the reader up when the other end is closed, so
        // don't wait for that.
        let writer = spawn(async move { (tx.write_all(data(LEN)).await.0, tx) });
        let (_, received) = rx.read_exact(Vec::with_capacity(LEN)).await.unwrap();
        writer.await.unwrap().0.unwrap();
        assert!(received == data(LEN));
    });
}

/// FreeBSD waits for the reader to take 8192 bytes or more, even if the pipe
/// has enough space.
#[test]
fn write_without_reader() {
    run(|| async {
        let (mut rx, mut tx) = pipe();
        let (len, buf) = tx.write(data(8192)).await.unwrap();
        assert!(len > 0);
        let (_, received) = rx.read_exact(Vec::with_capacity(len)).await.unwrap();
        assert!(received == buf[..len]);
    });
}

#[test]
fn write_pipe_vectored() {
    run(|| async {
        for (count, len) in [(4, LEN / 4), (3000, 100)] {
            let (mut rx, mut tx) = pipe();
            let data = data(count * len);
            let bufs: Vec<_> = data.chunks(len).map(<[u8]>::to_vec).collect();
            let writer = spawn(async move { tx.write_vectored_all(bufs).await.0 });
            let (_, received) = rx.read_to_end(vec![]).await.unwrap();
            writer.await.unwrap().unwrap();
            assert!(received == data);
        }
    });
}

/// The end of the file is not reached, although the first buffers are empty.
#[test]
fn read_too_many_buffers() {
    run(|| async {
        let (mut rx, mut tx) = pipe();
        tx.write_all(b"data").await.unwrap();
        let mut bufs = vec![vec![]; 3000];
        bufs[2999].reserve_exact(4);
        let (len, bufs) = rx.read_vectored(bufs).await.unwrap();
        assert_eq!(len, 4);
        assert_eq!(bufs[2999], b"data");
    });
}

/// The same as `app 2>&1`. Both of the fds are reported as writable, but there
/// may be space for only one of the writes.
#[test]
fn write_duplicated_pipe() {
    run(|| async {
        let (mut rx, tx) = pipe();
        let writers: Vec<_> = (0..2)
            .map(|_| {
                let mut tx = async_fd(tx.as_fd().try_clone_to_owned().unwrap());
                spawn(async move { tx.write_all(data(LEN)).await.0 })
            })
            .collect();
        drop(tx);
        let (_, received) = rx.read_to_end(vec![]).await.unwrap();
        for writer in writers {
            writer.await.unwrap().unwrap();
        }
        assert_eq!(received.len(), 2 * LEN);
    });
}

/// A cancelled write should not write anything later, or block the runtime when
/// it is dropped.
#[test]
fn cancel_write() {
    run(|| async {
        let (mut rx, mut tx) = pipe();
        let mut written = 0;
        while let Ok(res) = timeout(Duration::from_millis(200), tx.write(vec![1; LEN])).await {
            written += res.0.unwrap();
        }
        let (_, received) = rx.read_exact(Vec::with_capacity(written)).await.unwrap();
        assert!(received.iter().all(|byte| *byte == 1));
        tx.write_all(b"end").await.unwrap();
        let (len, received) = rx.read(Vec::with_capacity(8)).await.unwrap();
        assert_eq!(&received[..len], b"end");
    });
}

#[test]
fn write_closed_pipe() {
    run(|| async {
        let (rx, mut tx) = pipe();
        let writer = spawn(async move { tx.write_all(data(LEN)).await.0 });
        sleep(Duration::from_millis(10)).await;
        drop(rx);
        let err = writer.await.unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    });
}

#[cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "dragonfly"
))]
mod kqueue {
    use std::{
        fs::File,
        os::fd::{AsRawFd, FromRawFd},
        ptr::null_mut,
    };

    use super::*;

    /// The space reported for a terminal is not reliable, and must not prevent
    /// the write.
    #[test]
    fn write_terminal() {
        run(|| async {
            let (mut master, mut slave) = (-1, -1);
            let res = unsafe {
                libc::openpty(&mut master, &mut slave, null_mut(), null_mut(), null_mut())
            };
            assert_eq!(res, 0);
            let [mut master, mut slave] =
                [master, slave].map(|fd| async_fd(unsafe { OwnedFd::from_raw_fd(fd) }));
            master.write_all(b"input\n").await.unwrap();
            let (len, received) = slave.read(Vec::with_capacity(64)).await.unwrap();
            assert_eq!(&received[..len], b"input\n");
            slave.write_all(b"output\n").await.unwrap();
            // The input is echoed.
            let expected = b"input\r\noutput\r\n";
            let buf = Vec::with_capacity(expected.len());
            let (_, received) = master.read_exact(buf).await.unwrap();
            assert_eq!(received, expected);
        });
    }

    /// `kqueue` doesn't support some of them, depending on the platform.
    #[test]
    fn devices() {
        run(|| async {
            let null = File::options().write(true).open("/dev/null").unwrap();
            let mut null = async_fd(null);
            null.write_all(data(LEN)).await.unwrap();
            let bufs: [_; 2] = [data(100), data(100)];
            null.write_vectored_all(bufs).await.unwrap();

            for path in ["/dev/zero", "/dev/urandom", "/dev/random"] {
                let mut file = async_fd(File::open(path).unwrap());
                let (_, buf) = file.read_exact(Vec::with_capacity(1000)).await.unwrap();
                assert_eq!(buf.iter().all(|byte| *byte == 0), path == "/dev/zero");
                let bufs = [Vec::with_capacity(10), Vec::with_capacity(10)];
                let (len, _) = file.read_vectored(bufs).await.unwrap();
                assert_eq!(len, 20);
            }
        });
    }

    #[test]
    fn write_socket_small_buffer() {
        run(|| async {
            let (rx, tx) = UnixStream::pair().unwrap();
            let size: libc::c_int = 100;
            // SAFETY: the pointer is valid for the length passed.
            let res = unsafe {
                libc::setsockopt(
                    tx.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_SNDBUF,
                    (&raw const size).cast(),
                    size_of_val(&size) as _,
                )
            };
            assert_eq!(res, 0);
            let (mut rx, mut tx) = (async_fd(rx), async_fd(tx));
            let writer = spawn(async move { tx.write_all(data(5000)).await.0 });
            let (_, received) = rx.read_to_end(vec![]).await.unwrap();
            writer.await.unwrap().unwrap();
            assert!(received == data(5000));
        });
    }

    /// `kqueue` doesn't support them, and they are not ready without any input.
    #[cfg(any(target_os = "freebsd", target_os = "macos"))]
    #[test]
    fn devices_without_input() {
        run(|| async {
            for (path, error) in [
                ("/dev/sysmouse", libc::ENODEV),
                ("/dev/kbdmux0", libc::ENODEV),
                ("/dev/auditsessions", libc::EINVAL),
            ] {
                // They may not exist, and only root can open them.
                let Ok(file) = File::open(path) else { continue };
                let mut file = async_fd(file);
                let res = timeout(Duration::from_millis(200), file.read(Vec::with_capacity(8)));
                if let Ok(BufResult(res, _)) = res.await {
                    assert_eq!(res.unwrap_err().raw_os_error(), Some(error));
                }
            }
        });
    }

    /// Two ops wait for the same device.
    #[test]
    fn concurrent_reads_of_device() {
        run(|| async {
            let file = async_fd(File::open("/dev/urandom").unwrap());
            let (mut a, mut b) = (file.clone(), file);
            let (a, b) = futures_util::join!(
                a.read(Vec::with_capacity(16)),
                b.read(Vec::with_capacity(16))
            );
            assert_eq!((a.0.unwrap(), b.0.unwrap()), (16, 16));
        });
    }
}
