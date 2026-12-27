use std::process::Stdio;

use compio_process::Command;

#[compio_macros::test]
async fn exit_code() {
    let mut cmd;

    if cfg!(windows) {
        cmd = Command::new("cmd");
        cmd.arg("/c");
    } else {
        cmd = Command::new("sh");
        cmd.arg("-c");
    }

    let child = cmd.arg("exit 2").spawn().unwrap();

    let id = child.id();
    assert!(id > 0);

    let status = child.wait().await.unwrap();
    assert_eq!(status.code(), Some(2));
}

#[compio_macros::test]
async fn echo() {
    let mut cmd;

    if cfg!(windows) {
        cmd = Command::new("cmd");
        cmd.arg("/c");
    } else {
        cmd = Command::new("sh");
        cmd.arg("-c");
    }

    let child = cmd
        .arg("echo hello world")
        .stdout(Stdio::piped())
        .unwrap()
        .spawn()
        .unwrap();

    let id = child.id();
    assert!(id > 0);

    let output = child.wait_with_output().await.unwrap();
    assert!(output.status.success());

    let out = String::from_utf8(output.stdout).unwrap();
    assert_eq!(out.trim(), "hello world");
}

#[cfg(unix)]
#[compio_macros::test]
async fn arg0() {
    let mut cmd = Command::new("sh");
    cmd.arg0("test_string")
        .arg("-c")
        .arg("echo $0")
        .stdout(Stdio::piped())
        .unwrap();

    let output = cmd.output().await.unwrap();
    assert_eq!(output.stdout, b"test_string\n");
}

#[cfg(unix)]
#[compio_macros::test]
async fn exited_before_wait() {
    let child = Command::new("sh").arg("-c").arg("exit 3").spawn().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let status = child.wait().await.unwrap();
    assert_eq!(status.code(), Some(3));
}

#[cfg(unix)]
#[compio_macros::test]
async fn killed() {
    use std::os::unix::process::ExitStatusExt;

    let mut child = Command::new("sleep").arg("30").spawn().unwrap();
    child.kill().unwrap();
    let status = child.wait().await.unwrap();
    assert_eq!(status.signal(), Some(9));
}

#[cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "dragonfly"
))]
mod kqueue {
    use std::time::{Duration, Instant};

    use compio_process::Command;
    use compio_runtime::{
        Runtime, spawn, spawn_blocking,
        time::{sleep, timeout},
    };
    use rustix::process::{Pid, test_kill_process};

    /// Waiting for children should not occupy the thread pool.
    #[test]
    fn wait_without_thread() {
        let mut proactor = compio_driver::ProactorBuilder::new();
        proactor.thread_pool_limit(1);
        let runtime = Runtime::builder().with_proactor(proactor).build().unwrap();
        runtime.block_on(async {
            let mut children = Vec::new();
            for _ in 0..4 {
                let child = Command::new("sleep").arg("2").spawn().unwrap();
                children.push(spawn(child.wait()));
            }
            // Let the tasks start waiting.
            sleep(Duration::from_millis(100)).await;

            let start = Instant::now();
            spawn_blocking(|| ()).await.unwrap();
            assert!(start.elapsed() < Duration::from_secs(1));

            for child in children {
                assert!(child.await.unwrap().unwrap().success());
            }
        });
    }

    /// The children should be reaped even if nobody waits for them any more.
    #[test]
    fn reap_abandoned() {
        let runtime = Runtime::new().unwrap();
        let pids = runtime.block_on(async {
            let mut pids = Vec::new();
            for _ in 0..8 {
                let child = Command::new("sleep").arg("0.5").spawn().unwrap();
                pids.push(Pid::from_raw(child.id() as _).unwrap());
                timeout(Duration::from_millis(10), child.wait())
                    .await
                    .unwrap_err();
            }
            pids
        });
        // It doesn't rely on the runtime.
        drop(runtime);

        // A zombie process still exists.
        assert!(pids.iter().any(|pid| test_kill_process(*pid).is_ok()));
        let start = Instant::now();
        while pids.iter().any(|pid| test_kill_process(*pid).is_ok()) {
            assert!(start.elapsed() < Duration::from_secs(10), "not reaped");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

#[cfg(unix)]
mod stdin {
    use std::{
        process::Stdio,
        time::{Duration, Instant},
    };

    use compio_buf::BufResult;
    use compio_io::{AsyncReadExt, AsyncWriteExt};
    use compio_process::Command;
    use compio_runtime::{
        spawn,
        time::{sleep, timeout},
    };

    /// Neither side could finish if a write blocks the runtime.
    #[compio_macros::test]
    async fn write_and_read() {
        const LEN: usize = 1 << 20;

        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .unwrap()
            .stdout(Stdio::piped())
            .unwrap()
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let writer = spawn(async move { stdin.write_all(vec![1u8; LEN]).await.0 });
        let BufResult(res, data) = timeout(Duration::from_secs(5), stdout.read_to_end(Vec::new()))
            .await
            .expect("the runtime is blocked");
        res.unwrap();
        assert_eq!(data.len(), LEN);
        writer.await.unwrap().unwrap();
        assert!(child.wait().await.unwrap().success());
    }

    /// Other tasks should run while the child doesn't read.
    #[compio_macros::test]
    async fn slow_child() {
        let mut child = Command::new("sh")
            .args(["-c", "sleep 2; cat >/dev/null"])
            .stdin(Stdio::piped())
            .unwrap()
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let writer = spawn(async move { stdin.write_all(vec![1u8; 1 << 20]).await.0 });
        let start = Instant::now();
        sleep(Duration::from_millis(20)).await;
        assert!(start.elapsed() < Duration::from_secs(1));
        writer.await.unwrap().unwrap();
        assert!(child.wait().await.unwrap().success());
    }

    /// The pipe should be blocking if it becomes the stdout of another child.
    #[compio_macros::test]
    async fn into_stdio_is_blocking() {
        use compio_driver::AsFd;
        use rustix::fs::{OFlags, fcntl_getfl};

        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .unwrap()
            .stdout(Stdio::null())
            .unwrap()
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        // It shares the flags.
        let other = stdin.as_fd().try_clone_to_owned().unwrap();
        let stdio = Stdio::try_from(stdin).ok().unwrap();
        assert!(!fcntl_getfl(&other).unwrap().contains(OFlags::NONBLOCK));
        drop((stdio, other));
        assert!(child.wait().await.unwrap().success());
    }
}

/// `cat` exits only if its stdin is closed.
#[cfg(unix)]
#[compio_macros::test]
async fn wait_closes_stdin() {
    use compio_io::AsyncWriteExt;

    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .unwrap()
        .stdout(Stdio::null())
        .unwrap()
        .spawn()
        .unwrap();
    let stdin = child.stdin.as_mut().unwrap();
    stdin.write_all("hello stdin").await.unwrap();

    let status = child.wait().await.unwrap();
    assert!(status.success());
}

#[cfg(unix)]
#[compio_macros::test]
async fn wait_with_output_closes_stdin() {
    use compio_io::AsyncWriteExt;

    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .unwrap()
        .stdout(Stdio::piped())
        .unwrap()
        .spawn()
        .unwrap();
    let stdin = child.stdin.as_mut().unwrap();
    stdin.write_all("hello stdin").await.unwrap();

    let output = child.wait_with_output().await.unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"hello stdin");
}
