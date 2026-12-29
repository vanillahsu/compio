//! What happens if no thread can be created for the blocking pool.

#![cfg(all(unix, target_pointer_width = "64"))]

use std::{io, net::ToSocketAddrs, panic::AssertUnwindSafe, process::Command, thread};

use compio_net::TcpStream;
use compio_runtime::{JoinError, Runtime};
use futures_util::FutureExt;

/// Run the named test in a process that cannot create threads: the default
/// stack is larger than the address space.
fn in_child(name: &str) -> bool {
    const VAR: &str = "COMPIO_TEST_NO_THREAD";
    if std::env::var_os(VAR).is_some() {
        assert!(thread::Builder::new().spawn(|| ()).is_err());
        return true;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env(VAR, "1")
        .env("RUST_MIN_STACK", (1u64 << 50).to_string())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

#[test]
fn resolve() {
    if !in_child("resolve") {
        return;
    }
    assert!(("localhost", 1).to_socket_addrs().is_ok());
    Runtime::new().unwrap().block_on(async {
        let res = AssertUnwindSafe(TcpStream::connect(("localhost", 1)))
            .catch_unwind()
            .await;
        let error = res.expect("it should not panic").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(
            error.to_string().contains("failed to spawn"),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn spawn_blocking() {
    if !in_child("spawn_blocking") {
        return;
    }
    Runtime::new().unwrap().block_on(async {
        let res = compio_runtime::spawn_blocking(|| 1).await;
        assert!(matches!(res, Err(JoinError::Panicked(_))));
        // The runtime still works.
        assert_eq!(compio_runtime::spawn(async { 2 }).await.unwrap(), 2);
    });
}
