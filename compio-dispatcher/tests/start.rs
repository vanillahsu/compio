//! Errors when the workers are started.

use std::num::NonZeroUsize;

use compio_dispatcher::{Dispatcher, DispatcherBuilder};

fn builder(threads: usize) -> DispatcherBuilder {
    Dispatcher::builder().worker_threads(NonZeroUsize::new(threads).unwrap())
}

/// The thread cannot be created.
#[test]
#[cfg(all(unix, target_pointer_width = "64"))]
fn no_thread() {
    assert!(builder(4).stack_size(1 << 50).build().is_err());
}

/// The threads are created, but there are too few fds for their runtimes.
#[test]
#[cfg(unix)]
fn no_runtime() {
    use std::process::Command;

    const VAR: &str = "COMPIO_TEST_NO_RUNTIME";
    if std::env::var_os(VAR).is_none() {
        let output = Command::new("sh")
            .args(["-c", "ulimit -n 24 && exec \"$0\" \"$@\""])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", "no_runtime", "--nocapture"])
            .env(VAR, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    for _ in 0..50 {
        // Some of the workers may be able to start.
        let error = builder(32).build().unwrap_err();
        assert_eq!(error.raw_os_error(), Some(24), "{error}");

        // Their fds are free again.
        let dispatcher = builder(1).build().unwrap();
        let runtime = compio_runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_eq!(dispatcher.dispatch(async || 1).unwrap().await.unwrap(), 1);
            dispatcher.join().await.unwrap();
        });
    }
}
