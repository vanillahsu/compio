//! The event stream should not change the open file description of stdin, which
//! is shared with stdout, stderr and the parent process.
//!
//! This test replaces stdin, so it should be the only one in this file.

#![cfg(any(
    target_os = "linux",
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "illumos"
))]

use std::{fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt, time::Duration};

use compio_term::event::{Event, EventStream, KeyCode};
use futures_util::StreamExt;
use rustix::{
    fs::{OFlags, fcntl_getfl},
    pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt},
    stdio::{dup2_stdin, stdin},
};

#[compio_macros::test]
async fn stdin_stays_blocking() {
    let pty = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&pty).unwrap();
    unlockpt(&pty).unwrap();
    let name = ptsname(&pty, Vec::new()).unwrap();
    let terminal = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(OFlags::NOCTTY.bits() as i32)
        .open(name.to_str().unwrap())
        .unwrap();
    dup2_stdin(&terminal).unwrap();

    let is_nonblocking = || fcntl_getfl(stdin()).unwrap().contains(OFlags::NONBLOCK);
    assert!(!is_nonblocking());

    let mut events = EventStream::new().unwrap();
    assert!(!is_nonblocking());

    // The terminal is in canonical mode, so a line is needed.
    let mut pty = std::fs::File::from(pty);
    pty.write_all(b"q\n").unwrap();
    let event = compio_runtime::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("no event is received")
        .unwrap()
        .unwrap();
    assert!(matches!(event, Event::Key(key) if key.code == KeyCode::Char('q')));

    drop(events);
    assert!(!is_nonblocking());
}
