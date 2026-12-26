//! Per-op cost of waiting for fds through the poll driver.
//!
//! Each op is pushed before its fd gets ready, so that it has to be registered
//! to the kernel and reaped from an event. The results include the syscalls of
//! the peer, which are the same for all backends.

#[cfg(polling)]
mod imp {
    use std::{
        io::Write,
        os::{
            fd::{AsFd, BorrowedFd},
            unix::net::UnixStream,
        },
        time::Duration,
    };

    use compio_buf::BufResult;
    use compio_driver::{
        AsSocketState, DriverType, Key, OpCode, Proactor, PushEntry, SharedFd,
        op::{Interest, PollOnce, Recv, RecvFlags},
    };
    use criterion::{BenchmarkId, Criterion, Throughput};

    /// Bytes received by each op.
    const LEN: usize = 16;

    /// The io_uring ops need the socket state, even if the driver is polling.
    struct Socket(UnixStream);

    impl AsFd for Socket {
        fn as_fd(&self) -> BorrowedFd<'_> {
            self.0.as_fd()
        }
    }

    impl AsSocketState for Socket {}

    type Fd = SharedFd<Socket>;

    fn driver() -> Proactor {
        Proactor::builder()
            .driver_type(DriverType::Poll)
            .build()
            .unwrap()
    }

    fn pairs(count: usize) -> Vec<(Fd, UnixStream)> {
        (0..count)
            .map(|_| {
                let (a, b) = UnixStream::pair().unwrap();
                a.set_nonblocking(true).unwrap();
                (SharedFd::new(Socket(a)), b)
            })
            .collect()
    }

    fn recv(fd: &Fd) -> Recv<Vec<u8>, Fd> {
        Recv::new(fd.clone(), Vec::with_capacity(LEN), RecvFlags::empty())
    }

    fn push<T: OpCode + 'static>(driver: &mut Proactor, op: T) -> Key<T> {
        match driver.push(op) {
            PushEntry::Pending(key) => key,
            PushEntry::Ready(_) => unreachable!("the fd is not ready"),
        }
    }

    fn wait<T: OpCode>(driver: &mut Proactor, mut key: Key<T>) -> usize {
        loop {
            match driver.pop(key) {
                PushEntry::Pending(k) => key = k,
                PushEntry::Ready(BufResult(res, _)) => return res.unwrap(),
            }
            driver.poll(None).unwrap();
        }
    }

    /// Wait for data on `fds` fds, with `waiters` ops on each of them.
    fn bench_recv(c: &mut Criterion, name: &str, fds: usize, waiters: usize) {
        let mut driver = driver();
        let mut pairs = pairs(fds);
        let mut keys = Vec::with_capacity(fds * waiters);
        let data = vec![0; LEN * waiters];

        let mut g = c.benchmark_group("readiness");
        g.throughput(Throughput::Elements((fds * waiters) as u64));
        g.bench_function(BenchmarkId::new(name, fds), |b| {
            b.iter(|| {
                for (fd, _) in &pairs {
                    for _ in 0..waiters {
                        keys.push(push(&mut driver, recv(fd)));
                    }
                }
                for (_, peer) in &mut pairs {
                    peer.write_all(&data).unwrap();
                }
                for key in keys.drain(..) {
                    assert_eq!(wait(&mut driver, key), LEN);
                }
            })
        });
        g.finish();
    }

    pub fn recv_many_fds(c: &mut Criterion) {
        // Each pair takes 2 fds, and the default limit is 256 on macOS.
        for fds in [1, 10, 100] {
            bench_recv(c, "recv", fds, 1);
        }
    }

    pub fn recv_many_waiters(c: &mut Criterion) {
        bench_recv(c, "recv_8_waiters", 10, 8);
    }

    /// Wait for an fd that is always ready.
    pub fn poll_once_ready(c: &mut Criterion) {
        let mut driver = driver();
        let pairs = pairs(1);
        let fd = &pairs[0].0;

        let mut g = c.benchmark_group("readiness");
        g.throughput(Throughput::Elements(1));
        g.bench_function("poll_once_ready", |b| {
            b.iter(|| {
                let key = push(&mut driver, PollOnce::new(fd.clone(), Interest::Writable));
                wait(&mut driver, key)
            })
        });
        g.finish();
    }

    /// Cancel ops before their fds get ready.
    pub fn cancel(c: &mut Criterion) {
        const FDS: usize = 100;

        let mut driver = driver();
        let pairs = pairs(FDS);

        let mut g = c.benchmark_group("readiness");
        g.throughput(Throughput::Elements(FDS as u64));
        g.bench_function(BenchmarkId::new("cancel", FDS), |b| {
            b.iter(|| {
                for (fd, _) in &pairs {
                    let key = push(&mut driver, recv(fd));
                    assert!(driver.cancel(key).is_none());
                }
                driver.poll(Some(Duration::ZERO)).unwrap();
            })
        });
        g.finish();
    }
}

#[cfg(polling)]
criterion::criterion_group!(
    benches,
    imp::recv_many_fds,
    imp::recv_many_waiters,
    imp::poll_once_ready,
    imp::cancel
);
#[cfg(polling)]
criterion::criterion_main!(benches);

#[cfg(not(polling))]
fn main() {}
