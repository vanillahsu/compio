//! Read and write a whole small file, or create several directories, in one job
//! of the thread pool.
//!
//! The polling drivers open files and create directories in the thread pool
//! anyway. It is much cheaper to do the rest there as well than to come back to
//! the driver after each step.

use std::{
    ffi::CString,
    io,
    os::fd::AsFd,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use compio_buf::{BufResult, IntoInner, IoBuf, buf_try};
use compio_driver::op::{CreateDirAll, Mode, ReadFile, WriteFile};
use compio_io::{AsyncReadAtExt, AsyncWriteAtExt};

use crate::{File, path_string};

/// Larger files are left to the driver. They would occupy a thread for a long
/// time, even if the future is dropped, and there is little to save.
const MAX_READ: usize = 1 << 20;

/// The same for writes. On FreeBSD with ZFS, those of 512 KiB are still faster
/// in the thread pool, but a single one of 1 MiB isn't.
///
/// Many small writes at the same time finish earlier here, but may take more
/// CPU time in total than with the AIO of FreeBSD.
const MAX_WRITE: usize = 512 << 10;

/// Tells the job to stop when the future is dropped. Otherwise a write which is
/// given up could replace the data of a later one.
#[derive(Default)]
struct Guard(Arc<AtomicBool>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Whether to use the functions here. `io_uring` doesn't need the thread pool.
pub(crate) fn is_supported() -> bool {
    compio_runtime::Runtime::with_current(|r| r.driver_type()).is_polling()
}

fn read_op<D: AsFd>(dir: D, path: &Path, guard: &Guard) -> io::Result<ReadFile<D>> {
    Ok(ReadFile::new(
        dir,
        path_string(path)?,
        MAX_READ,
        guard.0.clone(),
    ))
}

pub(crate) async fn read(dir: impl AsFd + 'static, path: &Path) -> io::Result<Vec<u8>> {
    let guard = Guard::default();
    let op = read_op(dir, path, &guard)?;
    let BufResult(res, op) = compio_runtime::submit(op).await;
    res?;
    let (buffer, file) = op.into_inner();
    let Some(file) = file else {
        return Ok(buffer);
    };
    let file = File::from_std(file.into())?;
    let BufResult(res, buffer) = file.read_to_end_at(buffer, 0).await;
    res?;
    Ok(buffer)
}

fn write_op<T: IoBuf, D: AsFd>(dir: D, path: CString, buf: T, guard: &Guard) -> WriteFile<T, D> {
    let mode = Mode::from_bits_retain(0o666);
    WriteFile::new(dir, path, mode, buf, MAX_WRITE, guard.0.clone())
}

pub(crate) async fn write<B: IoBuf>(
    dir: impl AsFd + 'static,
    path: &Path,
    buf: B,
) -> BufResult<(), B> {
    let (path, buf) = buf_try!(path_string(path), buf);
    let guard = Guard::default();
    let op = write_op(dir, path, buf, &guard);
    let BufResult(res, op) = compio_runtime::submit(op).await;
    let (buf, file) = op.into_inner();
    let (_, buf) = buf_try!(res, buf);
    let Some(file) = file else {
        return BufResult(Ok(()), buf);
    };
    let (mut file, buf) = buf_try!(File::from_std(file.into()), buf);
    file.write_all_at(buf, 0).await
}

pub(crate) async fn create_dir_all(
    dir: impl AsFd + 'static,
    path: &Path,
    mode: Mode,
) -> io::Result<()> {
    let guard = Guard::default();
    let op = CreateDirAll::new(dir, path_string(path)?, mode, guard.0.clone());
    compio_runtime::submit(op).await.0?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use compio_driver::op::CurrentDir;

    use super::*;

    /// Only the files within the limits are done in one job.
    #[compio_macros::test]
    async fn limits() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("file");
        let guard = Guard::default();
        for (len, done) in [(MAX_WRITE, true), (MAX_WRITE + 1, false)] {
            let path = path_string(&path).unwrap();
            let op = write_op(CurrentDir, path, vec![1; len], &guard);
            let BufResult(res, op) = compio_runtime::submit(op).await;
            assert_eq!(res.unwrap(), if done { len } else { 0 });
            assert_eq!(op.into_inner().1.is_none(), done);
        }
        for (len, done) in [(MAX_READ, true), (MAX_READ + 1, false)] {
            std::fs::write(&path, vec![1; len]).unwrap();
            let op = read_op(CurrentDir, &path, &guard).unwrap();
            let BufResult(res, op) = compio_runtime::submit(op).await;
            assert_eq!(res.unwrap(), if done { len } else { 0 });
            assert_eq!(op.into_inner().1.is_none(), done);
        }
    }

    /// Nothing is created after the guard of the future is dropped.
    #[compio_macros::test]
    async fn abandoned() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("a").join("b");
        let guard = Guard::default();
        let op = |guard: &Guard| {
            let path = path_string(&path).unwrap();
            CreateDirAll::new(CurrentDir, path, Mode::RWXU, guard.0.clone())
        };
        let create = op(&guard);
        drop(guard);
        compio_runtime::submit(create).await.0.unwrap_err();
        assert!(!temp.path().join("a").exists());

        let guard = Guard::default();
        compio_runtime::submit(op(&guard)).await.0.unwrap();
        assert!(path.is_dir());
    }
}
