use std::io::Write;

#[compio_macros::test]
async fn path_read_write() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();

    compio_fs::write(dir.join("bar"), b"bytes").await.unwrap();
    let out = compio_fs::read(dir.join("bar")).await.unwrap();

    assert_eq!(out, b"bytes");
}

#[compio_macros::test]
async fn read_sizes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("file");
    for size in [
        0,
        1,
        32,
        8191,
        8192,
        8193,
        1 << 20,
        (1 << 20) + 1,
        3_000_000,
    ] {
        let data: Vec<u8> = (0..size as u32).map(|i| i as u8).collect();
        std::fs::write(&path, &data).unwrap();
        assert!(compio_fs::read(&path).await.unwrap() == data);
    }
}

#[compio_macros::test]
async fn write_sizes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("file");
    // The last one should replace all of the larger one.
    for size in [0, 1, 65536, 524_288, 524_289, 3_000_000, 5] {
        let data: Vec<u8> = (0..size as u32).map(|i| i as u8).collect();
        let (_, data) = compio_fs::write(&path, data).await.unwrap();
        assert_eq!(data.len(), size);
        assert!(std::fs::read(&path).unwrap() == data);
    }
}

#[compio_macros::test]
async fn read_write_errors() {
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("missing").join("file");
    let err = compio_fs::read(&missing).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    compio_fs::read(temp.path()).await.unwrap_err();

    let compio_buf::BufResult(res, buf) = compio_fs::write(&missing, vec![1, 2, 3]).await;
    assert_eq!(res.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    assert_eq!(buf, [1, 2, 3]);
    #[cfg(unix)]
    {
        let compio_buf::BufResult(res, buf) = compio_fs::write("a\0b", vec![4]).await;
        assert_eq!(res.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(buf, [4]);
        let err = compio_fs::read("a\0b").await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}

/// The buffer is always dropped in the thread of the runtime.
#[compio_macros::test]
async fn write_buffer_of_thread() {
    use std::{
        cell::Cell,
        future::{Future, poll_fn},
        pin::pin,
        rc::Rc,
        task::Poll,
        thread::ThreadId,
    };

    struct Buf(Vec<u8>, ThreadId, Rc<Cell<usize>>);

    impl compio_buf::IoBuf for Buf {
        fn as_init(&self) -> &[u8] {
            &self.0
        }
    }

    impl Drop for Buf {
        fn drop(&mut self) {
            assert_eq!(std::thread::current().id(), self.1);
            self.2.set(self.2.get() + 1);
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("file");
    let dropped = Rc::new(Cell::new(0));
    let buf = || Buf(vec![7; 100], std::thread::current().id(), dropped.clone());
    drop(compio_fs::write(&path, buf()).await.unwrap());
    assert_eq!(dropped.get(), 1);
    assert_eq!(std::fs::read(&path).unwrap(), [7; 100]);

    // Give up while the job may be running.
    for _ in 0..50 {
        let mut write = pin!(compio_fs::write(&path, buf()));
        poll_fn(|cx| {
            let _ = write.as_mut().poll(cx);
            Poll::Ready(())
        })
        .await;
    }
    for _ in 0..500 {
        if dropped.get() == 51 {
            return;
        }
        compio_runtime::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("only {} buffers are dropped", dropped.get());
}

/// The buffer comes back if the operation is cancelled.
#[compio_macros::test]
async fn write_cancelled() {
    use compio_runtime::{CancelToken, FutureExt};

    let temp = tempfile::tempdir().unwrap();
    let token = CancelToken::new();
    token.clone().cancel();
    let path = temp.path().join("file");
    let compio_buf::BufResult(res, buf) = compio_fs::write(&path, vec![1, 2])
        .with_cancel(token.clone())
        .await;
    assert_eq!(buf, [1, 2]);
    if res.is_ok() {
        assert_eq!(std::fs::read(&path).unwrap(), [1, 2]);
    }
    let _ = compio_fs::read(&path).with_cancel(token).await;
}

/// A write which is given up shouldn't replace the data of a later one.
#[compio_macros::test]
async fn write_after_dropped() {
    use std::{
        future::{Future, poll_fn},
        task::Poll,
        time::Duration,
    };

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("file");
    let mut replaced = 0;
    for _ in 0..200 {
        {
            let mut write = std::pin::pin!(compio_fs::write(&path, vec![1; 65536]));
            poll_fn(|cx| {
                let _ = write.as_mut().poll(cx);
                Poll::Ready(())
            })
            .await;
        }
        compio_fs::write(&path, vec![2; 100]).await.unwrap();
        compio_runtime::time::sleep(Duration::from_millis(1)).await;
        replaced += usize::from(std::fs::read(&path).unwrap() != [2; 100]);
    }
    // It can't be stopped if it is running already.
    assert!(replaced < 20, "{replaced} of 200 are replaced");
}

/// The other operations are not performed any more either if they are given up
/// while they wait for a thread.
#[cfg(unix)]
#[test]
fn abandoned_in_queue() {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::Duration,
    };

    use compio_driver::ProactorBuilder;
    use compio_fs::File;
    use futures_util::FutureExt;

    const THREADS: usize = 20;
    let mut proactor = ProactorBuilder::new();
    proactor.thread_pool_limit(THREADS);
    let runtime = compio_runtime::Runtime::builder()
        .with_proactor(proactor)
        .build()
        .unwrap();
    if !runtime.driver_type().is_polling() {
        return;
    }
    runtime.block_on(async {
        let temp = tempfile::tempdir().unwrap();
        let [file, other, dir] = ["file", "other", "dir"].map(|name| temp.path().join(name));
        std::fs::write(&file, b"data").unwrap();
        std::fs::write(&other, b"data").unwrap();

        // Occupy all threads until the sender is dropped.
        let started = Arc::new(AtomicUsize::new(0));
        let (release, blocked) = mpsc::channel::<()>();
        let blocked = Arc::new(Mutex::new(blocked));
        let busy: Vec<_> = (0..THREADS)
            .map(|_| {
                let (started, blocked) = (started.clone(), blocked.clone());
                compio_runtime::spawn_blocking(move || {
                    started.fetch_add(1, Ordering::SeqCst);
                    _ = blocked.lock().unwrap().recv();
                })
            })
            .collect();
        while started.load(Ordering::SeqCst) < THREADS {
            compio_runtime::time::sleep(Duration::from_millis(1)).await;
        }

        assert!(File::create(&file).now_or_never().is_none());
        assert!(compio_fs::remove_file(&other).now_or_never().is_none());
        assert!(
            compio_fs::create_dir_all(dir.join("a"))
                .now_or_never()
                .is_none()
        );
        drop(release);
        for job in busy {
            job.await.unwrap();
        }
        // These are queued after them.
        for _ in 0..100 {
            compio_fs::metadata(&file).await.unwrap();
        }
        assert_eq!(std::fs::read(&file).unwrap(), b"data");
        assert!(other.exists());
        assert!(!dir.exists());
    });
}

/// A file which isn't a regular one may block.
#[cfg(unix)]
#[compio_macros::test]
async fn read_not_regular() {
    let data = compio_fs::read("/dev/null").await.unwrap();
    assert!(data.is_empty());
    compio_fs::write("/dev/null", b"bytes").await.unwrap();
}

/// The size of these files is reported as zero.
#[cfg(target_os = "linux")]
#[compio_macros::test]
async fn read_proc() {
    let data = compio_fs::read("/proc/self/status").await.unwrap();
    assert!(data.starts_with(b"Name:"));
}

#[compio_macros::test]
async fn create_dir() {
    let base_dir = tempfile::tempdir().unwrap();
    let new_dir = base_dir.path().join("foo");

    compio_fs::create_dir(&new_dir).await.unwrap();

    assert!(compio_fs::metadata(&new_dir).await.unwrap().is_dir());
}

#[compio_macros::test]
async fn create_all() {
    let base_dir = tempfile::tempdir().unwrap();
    let new_dir = base_dir.path().join("foo").join("bar");

    compio_fs::create_dir_all(&new_dir).await.unwrap();
    assert!(compio_fs::metadata(&new_dir).await.unwrap().is_dir());
}

/// The same results as of `std` for these paths.
#[cfg(unix)]
#[compio_macros::test]
async fn create_all_like_std() {
    let (ours, std) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    for dir in [ours.path(), std.path()] {
        std::fs::create_dir(dir.join("dir")).unwrap();
        std::fs::write(dir.join("file"), b"").unwrap();
        std::os::unix::fs::symlink("dir", dir.join("link")).unwrap();
        std::os::unix::fs::symlink("missing", dir.join("dangling")).unwrap();
    }
    for (path, ok) in [
        ("", true),
        ("dir", true),
        ("dir/", true),
        ("link", true),
        ("link/a/b", true),
        ("a", true),
        ("b/c/d/e/f", true),
        ("b/c/d/e/f", true),
        ("b/c/x/y", true),
        ("c//d/./e/", true),
        ("dir/../d/e", true),
        ("file", false),
        ("file/a", false),
        ("file/a/b", false),
        ("dangling", false),
        ("dangling/a", false),
        ("a\0b", false),
    ] {
        let res = compio_fs::create_dir_all(ours.path().join(path)).await;
        let expected = std::fs::create_dir_all(std.path().join(path));
        assert_eq!(res.is_ok(), ok, "{path:?}: {res:?}");
        assert_eq!(
            res.map_err(|e| e.kind()),
            expected.map_err(|e| e.kind()),
            "{path:?}"
        );
        assert_eq!(
            ours.path().join(path).is_dir(),
            std.path().join(path).is_dir(),
            "{path:?}"
        );
    }
    compio_fs::create_dir_all("").await.unwrap();
    compio_fs::create_dir_all("/").await.unwrap();
}

/// Several tasks may create the same directories.
#[compio_macros::test]
async fn create_all_at_once() {
    let base_dir = tempfile::tempdir().unwrap();
    for i in 0..20 {
        let dir = base_dir.path().join(i.to_string()).join("a/b/c");
        let tasks = (0..16).map(|j| compio_fs::create_dir_all(dir.join((j % 4).to_string())));
        futures_util::future::try_join_all(tasks).await.unwrap();
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 4);
    }
}

#[compio_macros::test]
async fn build_dir() {
    let base_dir = tempfile::tempdir().unwrap();
    let new_dir = base_dir.path().join("foo").join("bar");

    compio_fs::DirBuilder::new()
        .recursive(true)
        .create(&new_dir)
        .await
        .unwrap();

    assert!(compio_fs::metadata(&new_dir).await.unwrap().is_dir());
    compio_fs::DirBuilder::new()
        .recursive(false)
        .create(&new_dir)
        .await
        .unwrap_err();
}

#[compio_macros::test]
#[cfg(unix)]
async fn build_dir_mode_read_only() {
    use std::os::unix::fs::DirBuilderExt;

    let base_dir = tempfile::tempdir().unwrap();
    let new_dir = base_dir.path().join("abc");

    compio_fs::DirBuilder::new()
        .recursive(true)
        .mode(0o444)
        .create(&new_dir)
        .await
        .unwrap();

    assert!(
        compio_fs::metadata(new_dir)
            .await
            .expect("metadata result")
            .permissions()
            .readonly()
    );
}

/// The parents have the same mode.
#[cfg(unix)]
#[compio_macros::test]
async fn build_all_mode() {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    let base_dir = tempfile::tempdir().unwrap();
    let parent = base_dir.path().join("a");
    compio_fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent.join("b"))
        .await
        .unwrap();
    for dir in [&parent, &parent.join("b")] {
        let mode = std::fs::metadata(dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }
}

#[compio_macros::test]
async fn remove() {
    let base_dir = tempfile::tempdir().unwrap();
    let new_dir = base_dir.path().join("foo");

    std::fs::create_dir(&new_dir).unwrap();

    compio_fs::remove_dir(&new_dir).await.unwrap();
    assert!(compio_fs::metadata(&new_dir).await.is_err());
}

#[compio_macros::test]
async fn test_hard_link() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.txt");
    let dst = dir.path().join("dst.txt");

    std::fs::File::create(&src)
        .unwrap()
        .write_all(b"hello")
        .unwrap();

    compio_fs::hard_link(&src, &dst).await.unwrap();

    std::fs::File::create(&src)
        .unwrap()
        .write_all(b"new-data")
        .unwrap();

    let content = compio_fs::read(&dst).await.unwrap();
    assert_eq!(content, b"new-data");

    // test that this is not a symlink:
    assert!(std::fs::read_link(&dst).is_err());
}

#[compio_macros::test]
#[cfg(unix)]
async fn test_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.txt");
    let dst = dir.path().join("dst.txt");

    std::fs::File::create(&src)
        .unwrap()
        .write_all(b"hello")
        .unwrap();

    compio_fs::symlink(&src, &dst).await.unwrap();

    std::fs::File::create(&src)
        .unwrap()
        .write_all(b"new-data")
        .unwrap();

    let content = compio_fs::read(&dst).await.unwrap();
    assert_eq!(content, b"new-data");

    let read = std::fs::read_link(dst.clone()).unwrap();
    assert!(read == src);

    let symlink_meta = compio_fs::symlink_metadata(dst.clone()).await.unwrap();
    assert!(symlink_meta.file_type().is_symlink());
}

#[compio_macros::test]
#[cfg(windows)]
async fn symlink_file_windows() {
    let dir = tempfile::tempdir().unwrap();

    let source_path = dir.path().join("foo.txt");
    let dest_path = dir.path().join("bar.txt");

    compio_fs::write(&source_path, b"Hello File!")
        .await
        .unwrap();
    compio_fs::symlink_file(&source_path, &dest_path)
        .await
        .unwrap();

    compio_fs::write(&source_path, b"new data!").await.unwrap();

    let from = compio_fs::read(&source_path).await.unwrap();
    let to = compio_fs::read(&dest_path).await.unwrap();

    assert_eq!(from, to);
}

#[compio_macros::test]
#[cfg(windows)]
async fn symlink_dir_windows() {
    const FILE_NAME: &str = "abc.txt";

    let temp_dir = tempfile::tempdir().unwrap();

    let dir1 = temp_dir.path().join("a");
    compio_fs::create_dir(&dir1).await.unwrap();

    let file1 = dir1.as_path().join(FILE_NAME);
    compio_fs::write(&file1, b"Hello File!").await.unwrap();

    let dir2 = temp_dir.path().join("b");
    compio_fs::symlink_dir(&dir1, &dir2).await.unwrap();

    compio_fs::write(&file1, b"new data!").await.unwrap();

    let file2 = dir2.as_path().join(FILE_NAME);

    let from = compio_fs::read(&file1).await.unwrap();
    let to = compio_fs::read(&file2).await.unwrap();

    assert_eq!(from, to);
}

/// Some reads wait for the writer of a named pipe. They should not block the
/// others.
#[cfg(unix)]
#[compio_macros::test]
async fn read_beside_named_pipes() {
    use std::{ffi::CString, os::unix::ffi::OsStrExt, time::Duration};

    let temp = tempfile::tempdir().unwrap();
    let (pipe, file) = (temp.path().join("pipe"), temp.path().join("file"));
    let path = CString::new(pipe.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    std::fs::write(&file, b"data").unwrap();

    let mut waiting = futures_util::stream::FuturesUnordered::new();
    for _ in 0..20 {
        waiting.push(compio_fs::read(&pipe));
    }
    let read = async {
        for _ in 0..50 {
            assert_eq!(compio_fs::read(&file).await.unwrap(), b"data");
        }
    };
    let read = std::pin::pin!(compio_runtime::time::timeout(Duration::from_secs(10), read));
    let res = match futures_util::future::select(read, futures_util::StreamExt::next(&mut waiting))
        .await
    {
        futures_util::future::Either::Left((res, _)) => res,
        _ => panic!("the pipe has no writer"),
    };
    // Let the threads go on before the runtime is dropped.
    drop(waiting);
    let _writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&pipe)
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    res.unwrap();
}

/// The same for the other operations when files are opened.
#[cfg(unix)]
#[compio_macros::test]
async fn metadata_beside_named_pipes() {
    use std::{ffi::CString, os::unix::ffi::OsStrExt, time::Duration};

    let temp = tempfile::tempdir().unwrap();
    let (pipe, file) = (temp.path().join("pipe"), temp.path().join("file"));
    let path = CString::new(pipe.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);

    let waiting: Vec<_> = (0..20)
        .map(|_| compio_runtime::spawn(compio_fs::File::open(pipe.clone())))
        .collect();
    let others = async {
        for _ in 0..50 {
            compio_fs::File::create(&file).await.unwrap();
            assert!(compio_fs::metadata(&file).await.unwrap().is_file());
            compio_fs::remove_file(&file).await.unwrap();
        }
    };
    let res = compio_runtime::time::timeout(Duration::from_secs(10), others).await;
    // The files are opened when there's a writer.
    let writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&pipe)
        .unwrap();
    for file in waiting {
        file.await.unwrap().unwrap();
    }
    drop(writer);
    res.unwrap();
}
