//! The timeouts may be too long for `Instant`.

use std::{net::UdpSocket, time::Duration};

use compio_buf::BufResult;
#[cfg(unix)]
use compio_driver::op::{Interest, PollOnce};
#[cfg(windows)]
use compio_driver::op::{RecvFlags, RecvFrom};
use compio_driver::{AsRawFd, Proactor, SharedFd, op::Asyncify};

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
