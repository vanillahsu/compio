//! `kqueue` doesn't report the end of regular files and `/dev/null`. Reading
//! them should not wait forever.

#![cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "dragonfly"
))]

use std::{
    fs::File,
    io::Write,
    pin::pin,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use compio_buf::BufResult;
use compio_io::AsyncRead;
use compio_runtime::{
    FixedPool, FixedRef, FixedRefExt,
    fd::AsyncFd,
    io::{AsyncReadFixed, AsyncReadManaged, AsyncReadMulti},
    register_pool,
    time::{sleep, timeout},
};
use futures_util::{FutureExt, StreamExt};

const TIMEOUT: Duration = Duration::from_secs(5);
const DATA: &[u8] = b"hello";

fn data_file() -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(DATA).unwrap();
    file
}

/// Open an fd whose content is the returned one.
fn cases() -> Vec<(File, &'static [u8])> {
    vec![
        (File::open(data_file().path()).unwrap(), DATA),
        (File::open("/dev/null").unwrap(), b""),
    ]
}

#[compio_macros::test]
async fn read() {
    for (file, data) in cases() {
        let mut fd = AsyncFd::new(file).unwrap();
        let mut got = vec![];
        loop {
            let BufResult(res, buf) = timeout(TIMEOUT, fd.read(Vec::with_capacity(3)))
                .await
                .expect("never completes");
            if res.unwrap() == 0 {
                break;
            }
            got.extend(buf);
        }
        assert_eq!(got, data);
    }
}

#[compio_macros::test]
async fn read_vectored() {
    for (file, data) in cases() {
        let mut fd = AsyncFd::new(file).unwrap();
        for data in [data, b""] {
            let buf = [Vec::with_capacity(2), Vec::with_capacity(8)];
            let BufResult(res, buf) = timeout(TIMEOUT, fd.read_vectored(buf))
                .await
                .expect("never completes");
            assert_eq!(res.unwrap(), data.len());
            assert_eq!(buf.concat(), data);
        }
    }
}

#[compio_macros::test]
async fn read_fixed() {
    register_pool(FixedPool::builder().count(1).build().unwrap()).unwrap();
    for (file, data) in cases() {
        let mut fd = AsyncFd::new(file).unwrap();
        for data in [data, b""] {
            let buf = FixedRef::get().await.unwrap();
            let BufResult(res, buf) = timeout(TIMEOUT, fd.read_fixed(buf))
                .await
                .expect("never completes");
            assert_eq!(res.unwrap(), data.len());
            assert_eq!(&*buf, data);
        }
    }
}

#[compio_macros::test]
async fn read_managed() {
    for (file, data) in cases() {
        let mut fd = AsyncFd::new(file).unwrap();
        for data in [data, b""] {
            let buf = timeout(TIMEOUT, fd.read_managed(16))
                .await
                .expect("never completes")
                .unwrap();
            assert_eq!(buf.as_deref().unwrap_or_default(), data);
        }
    }
}

#[compio_macros::test]
async fn read_multi() {
    for (file, data) in cases() {
        // The clones should know it as well.
        let mut fd = AsyncFd::new(file).unwrap().clone();
        let mut stream = pin!(fd.read_multi(3));
        let mut got = vec![];
        while let Some(buf) = timeout(TIMEOUT, stream.next())
            .await
            .expect("never completes")
        {
            let buf = buf.unwrap();
            if buf.is_empty() {
                break;
            }
            got.extend_from_slice(&buf);
        }
        assert_eq!(got, data);
    }
}

/// The data should not be lost if a read is cancelled.
#[compio_macros::test]
async fn cancel_file_read() {
    let mut fd = AsyncFd::new(File::open(data_file().path()).unwrap()).unwrap();
    assert!(fd.read(Vec::with_capacity(3)).now_or_never().is_none());
    sleep(Duration::from_millis(50)).await;
    let BufResult(res, buf) = fd.read(Vec::with_capacity(8)).await;
    res.unwrap();
    assert_eq!(buf, DATA);
}

/// A pipe should still be waited for, and the read could be cancelled.
#[compio_macros::test]
async fn cancel_pipe_read() {
    let (reader, mut writer) = std::io::pipe().unwrap();
    let mut fd = AsyncFd::new(std::os::fd::OwnedFd::from(reader)).unwrap();
    timeout(Duration::from_millis(50), fd.read(Vec::with_capacity(8)))
        .await
        .unwrap_err();
    writer.write_all(DATA).unwrap();
    let BufResult(res, buf) = timeout(TIMEOUT, fd.read(Vec::with_capacity(8)))
        .await
        .expect("the data is lost");
    res.unwrap();
    assert_eq!(buf, DATA);
}

/// The child process of [`redirected_stdin`].
#[test]
#[ignore = "it reads stdin"]
fn stdin_child() {
    let mut stdin = compio_fs::stdin();
    let data = compio_runtime::Runtime::new().unwrap().block_on(async {
        let mut data = vec![];
        loop {
            let BufResult(res, buf) = stdin.read(Vec::with_capacity(3)).await;
            if res.unwrap() == 0 {
                break data;
            }
            data.extend(buf);
        }
    });
    assert_eq!(data.len().to_string(), std::env::var("DATA_LEN").unwrap());
}

/// `app < file` and `app < /dev/null`.
#[test]
fn redirected_stdin() {
    for (file, data) in cases() {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "stdin_child", "--ignored"])
            .env("DATA_LEN", data.len().to_string())
            .stdin(file)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let start = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if start.elapsed() > TIMEOUT {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("the child never exits");
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(status.success());
    }
}
