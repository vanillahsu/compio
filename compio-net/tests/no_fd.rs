//! What happens if the process has no free fd.

#![cfg(unix)]

use std::{
    fs::File,
    net::TcpStream,
    process::Command,
    sync::{Arc, Barrier},
    thread,
    time::Duration,
};

use compio_net::TcpListener;
use compio_runtime::{Runtime, time::timeout};

const VAR: &str = "COMPIO_TEST_NO_FD";
const TIMEOUT: Duration = Duration::from_secs(5);

/// Run the test in a new process with few fds. Returns true if it is the new
/// one.
fn in_child(name: &str) -> bool {
    if std::env::var_os(VAR).is_some() {
        return true;
    }
    let output = Command::new("sh")
        .args(["-c", "ulimit -n 64 && exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(VAR, "1")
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

/// Open files until there is no free fd.
fn exhaust() -> Vec<File> {
    let mut files = Vec::new();
    while let Ok(file) = File::open("/dev/null") {
        files.push(file);
    }
    files
}

/// A listener without clients waits, although an fd for the next client can't
/// be allocated.
#[test]
fn accept() {
    if !in_child("accept") {
        return;
    }
    let runtime = Runtime::new().unwrap();
    if !runtime.driver_type().is_polling() {
        // io_uring allocates the fd in the kernel.
        return;
    }
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut files = exhaust();

        // Nobody is connecting.
        let res = timeout(Duration::from_millis(50), listener.accept()).await;
        assert!(res.is_err(), "{:?}", res.unwrap().err());

        // The error is still returned for a client.
        files.pop();
        let client = TcpStream::connect(addr).unwrap();
        listener.to_poll_fd().unwrap().read_ready().await.unwrap();
        let res = timeout(TIMEOUT, listener.accept()).await.unwrap();
        assert_eq!(res.unwrap_err().raw_os_error(), Some(24));

        // macOS closes the connection in this case.
        if cfg!(target_vendor = "apple") {
            return;
        }

        // Then it is accepted when there is a free fd.
        files.pop();
        let (_, peer) = timeout(TIMEOUT, listener.accept()).await.unwrap().unwrap();
        assert_eq!(peer, client.local_addr().unwrap());
    });
}

fn is_ready(fd: &impl std::os::fd::AsRawFd) -> bool {
    let mut fd = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    unsafe { libc::poll(&mut fd, 1, 0) > 0 }
}

/// A client wakes up both listeners, but there is only an fd for one of them.
#[test]
fn accept_shared() {
    if !in_child("accept_shared") {
        return;
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let threads = [0, 1].map(|_| {
        let listener = listener.try_clone().unwrap();
        let barrier = barrier.clone();
        thread::spawn(move || {
            let runtime = Runtime::new().unwrap();
            let polling = runtime.driver_type().is_polling();
            let res = runtime.block_on(async {
                let listener = TcpListener::from_std(listener).unwrap();
                let mut taken = false;
                barrier.wait();
                barrier.wait();
                timeout(Duration::from_millis(500), async {
                    loop {
                        match listener.accept().await {
                            // The other one has taken the fd, but not the
                            // client yet.
                            Err(_) if is_ready(&listener) => {}
                            // It has taken the client after our `accept`
                            // failed. There is no other client, so the next
                            // `accept` should wait.
                            Err(_) if polling && !taken => taken = true,
                            res => break res,
                        }
                    }
                })
                .await
            });
            // The connection is alive until both of them finish.
            barrier.wait();
            (polling, res.map(|res| res.map(|_| ())))
        })
    });
    barrier.wait();
    let mut files = exhaust();
    files.truncate(files.len() - 2);
    barrier.wait();
    thread::sleep(Duration::from_millis(50));
    let _client = TcpStream::connect(addr).unwrap();
    barrier.wait();

    let mut accepted = 0;
    for thread in threads {
        let (polling, res) = thread.join().unwrap();
        match res {
            Ok(Ok(())) => accepted += 1,
            Ok(Err(e)) => assert!(!polling, "{e}"),
            Err(_) => {}
        }
    }
    assert_eq!(accepted, 1);
}
