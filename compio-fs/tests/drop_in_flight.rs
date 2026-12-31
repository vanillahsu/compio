// The polling driver doesn't wait for AIOs yet on illumos and Solaris.
#![cfg(all(unix, not(any(target_os = "illumos", target_os = "solaris"))))]

use std::{future::poll_fn, io::Write, pin::pin, task::Poll};

use compio_fs::File;
use compio_io::AsyncReadAt;
use compio_runtime::Runtime;

fn count_fds() -> usize {
    (0..4096)
        .filter(|fd| unsafe { libc::fcntl(*fd, libc::F_GETFD) } != -1)
        .count()
}

/// The runtime waits for the operations in flight, instead of leaking their
/// buffers, their fds and the AIO slots of the process. It should be the only
/// test here, because it counts the fds.
#[test]
fn drop_in_flight() {
    const LEN: usize = 1 << 20;

    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&vec![1; LEN]).unwrap();

    // FreeBSD opens `libgcc_s.so.1` for a moment when the first thread of the
    // process exits. Don't count it if a worker of the runtime is that thread.
    std::thread::spawn(|| {}).join().unwrap();

    // Some fds are created once and kept.
    let run = || {
        Runtime::new().unwrap().block_on(async {
            let file = File::open(file.path()).await.unwrap();
            let mut read = pin!(file.read_at(Vec::with_capacity(LEN), 0));
            poll_fn(|cx| {
                let _ = read.as_mut().poll(cx);
                Poll::Ready(())
            })
            .await;
        })
    };
    run();
    let before = count_fds();
    // More than the default limit of AIOs of a process on FreeBSD.
    for _ in 0..300 {
        run();
    }
    assert_eq!(count_fds(), before);
}
