//! It may be impossible to open the terminal of stdin again. The flags of stdin
//! are restored in this case.
//!
//! This test replaces stdin, so it should be the only one in this file.

#![cfg(any(target_vendor = "apple", target_os = "freebsd"))]

use std::{
    fs::{File, OpenOptions, Permissions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    time::Duration,
};

use compio_term::event::{Event, EventStream, KeyCode};
use futures_util::StreamExt;
use rustix::{
    fs::{OFlags, fcntl_getfl},
    pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt},
    stdio::{dup2_stdin, stdin},
};

/// Returns the master and the slave.
fn open_pty(accessible: bool) -> (File, File) {
    let pty = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&pty).unwrap();
    unlockpt(&pty).unwrap();
    let name = ptsname(&pty, Vec::new()).unwrap();
    let name = name.to_str().unwrap();
    let terminal = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(OFlags::NOCTTY.bits() as i32)
        .open(name)
        .unwrap();
    if !accessible {
        std::fs::set_permissions(name, Permissions::from_mode(0o000)).unwrap();
    }
    (pty.into(), terminal)
}

async fn check(terminal: &File, writer: &mut File) {
    dup2_stdin(terminal).unwrap();
    let flags = fcntl_getfl(stdin()).unwrap();
    assert!(!flags.contains(OFlags::NONBLOCK));

    let mut events = EventStream::new().unwrap();
    writer.write_all(b"q\n").unwrap();
    let event = compio_runtime::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("no event is received")
        .unwrap()
        .unwrap();
    assert!(matches!(event, Event::Key(key) if key.code == KeyCode::Char('q')));

    drop(events);
    assert_eq!(fcntl_getfl(stdin()).unwrap(), flags);
}

#[compio_macros::test]
async fn stdin_is_restored() {
    // The terminal of another user. It is always accessible for root.
    let (mut pty, terminal) = open_pty(false);
    check(&terminal, &mut pty).await;

    // The master cannot be opened again.
    let (pty, mut terminal) = open_pty(true);
    check(&pty, &mut terminal).await;
}
