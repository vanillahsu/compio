//! The timeouts may be too long for the types of the kernel or for `Instant`.

use std::{
    net::UdpSocket,
    time::{Duration, Instant},
};

use compio_buf::BufResult;
#[cfg(unix)]
use compio_driver::op::{Interest, PollOnce};
#[cfg(windows)]
use compio_driver::op::{RecvFlags, RecvFrom};
use compio_driver::{AsRawFd, Proactor, SharedFd, op::Asyncify};

#[test]
fn long_poll_timeout() {
    const DELAY: Duration = Duration::from_millis(200);

    for timeout in [
        // The milliseconds are 0 and 1 if they are truncated to 32 bits.
        Duration::from_millis(1 << 32),
        Duration::from_millis((1 << 32) + 1),
        // The seconds are negative if they are converted to `i64`.
        Duration::MAX,
    ] {
        let mut driver = Proactor::new().unwrap();
        // Handle the notifications of the initialization.
        driver.poll(Some(Duration::ZERO)).ok();

        let waker = driver.waker();
        let start = Instant::now();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(DELAY);
            waker.wake();
        });
        // Some drivers report a timeout if they are only woken.
        driver.poll(Some(timeout)).ok();
        assert!(start.elapsed() >= DELAY / 2, "the driver doesn't wait");
        thread.join().unwrap();
    }
}

#[test]
fn long_drop_timeout() {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut driver = Proactor::builder()
        .drop_timeout(Duration::MAX)
        .build()
        .unwrap();
    let fd = SharedFd::new(socket2::Socket::from(socket));
    driver.attach(fd.as_raw_fd()).unwrap();
    #[cfg(unix)]
    let op = PollOnce::new(fd, Interest::Readable);
    #[cfg(windows)]
    let op = RecvFrom::new(fd, Vec::<u8>::with_capacity(1), RecvFlags::empty());
    // Nothing is sent to the socket.
    let wait = driver.push(op);
    let blocking = driver.push(Asyncify::new(|| {
        std::thread::sleep(Duration::from_millis(50));
        BufResult(Ok(0), ())
    }));
    assert!(!wait.is_ready() && !blocking.is_ready());
    driver.poll(Some(Duration::ZERO)).ok();
    drop(driver);
}
