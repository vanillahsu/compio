use std::{future::poll_fn, io, pin::pin, task::Poll};

use futures_util::future::{Either, select};

use crate::{
    AsyncRead, AsyncWrite, AsyncWriteExt, IoResult,
    util::{DEFAULT_BUF_SIZE, Splittable},
};

/// The largest buffer of [`copy`], unless the size is specified.
const MAX_COPY_BUF_SIZE: usize = 64 * 1024;

/// Which side failed.
enum CopyError {
    Read(io::Error),
    Write(io::Error),
}

impl From<CopyError> for io::Error {
    fn from(e: CopyError) -> Self {
        match e {
            CopyError::Read(e) | CopyError::Write(e) => e,
        }
    }
}

/// Asynchronously copies the entire contents of a reader into a writer.
///
/// This function returns a future that will continuously read data from
/// `reader` and then write it into `writer` in a streaming fashion until
/// `reader` returns EOF or fails.
///
/// On success, the total number of bytes that were copied from `reader` to
/// `writer` is returned.
///
/// This is an asynchronous version of [`std::io::copy`][std].
///
/// A heap-allocated copy buffer with 8 KiB is created to take data from the
/// reader to the writer. It grows up to 64 KiB if the reader fills it.
pub async fn copy<R: AsyncRead, W: AsyncWrite>(reader: &mut R, writer: &mut W) -> IoResult<u64> {
    Ok(copy_growing(reader, writer, DEFAULT_BUF_SIZE, MAX_COPY_BUF_SIZE).await?)
}

/// Asynchronously copies the entire contents of a reader into a writer with
/// specified buffer sizes.
///
/// This function returns a future that will continuously read data from
/// `reader` and then write it into `writer` in a streaming fashion until
/// `reader` returns EOF or fails.
///
/// On success, the total number of bytes that were copied from `reader` to
/// `writer` is returned.
///
/// This is an asynchronous version of [`std::io::copy`][std].
pub async fn copy_with_size<R: AsyncRead, W: AsyncWrite>(
    reader: &mut R,
    writer: &mut W,
    buf_size: usize,
) -> IoResult<u64> {
    Ok(copy_growing(reader, writer, buf_size, buf_size).await?)
}

/// Copy with a buffer of `size` bytes. It is doubled each time the reader fills
/// it, until it reaches `max_size`.
async fn copy_growing<R: AsyncRead, W: AsyncWrite>(
    reader: &mut R,
    writer: &mut W,
    mut size: usize,
    max_size: usize,
) -> Result<u64, CopyError> {
    let mut buf = Vec::with_capacity(size);
    let mut total = 0u64;

    loop {
        let res;
        (res, buf) = reader.read(buf).await.into();
        let full = match res {
            Ok(0) => break,
            Ok(read) => {
                total += read as u64;
                read >= size
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {
                continue;
            }
            Err(e) => return Err(CopyError::Read(e)),
        };
        let res;
        (res, buf) = writer.write_all(buf).await.into();
        res.map_err(CopyError::Write)?;
        if full && size < max_size {
            size = (size * 2).min(max_size);
            buf = Vec::with_capacity(size);
        } else {
            buf.clear();
        }
    }

    writer.flush().await.map_err(CopyError::Write)?;
    writer.shutdown().await.map_err(CopyError::Write)?;

    Ok(total)
}

/// Asynchronously copies data bidirectionally between two pairs of reader and
/// writer.
///
/// This function takes two `Splittable` objects, `reader` and `writer`, and
/// splits them into their respective read and write halves. It then
/// concurrently copies data from the read half of `reader` to the write half of
/// `writer`, and from the read half of `writer` to the write half of `reader`.
/// The function returns a tuple containing the results of both copy operations,
/// which indicate the total number of bytes copied in each direction or any
/// errors that occurred during the copying process.
///
/// If the system reports that a connection is gone when it is read, such as
/// [`ConnectionReset`], the other direction is stopped with an error of the
/// same kind. It could not write to that connection either, but it wouldn't
/// know until there is data. This also happens if the halves belong to
/// different connections. After other errors, such as the reset of only one
/// direction of a QUIC stream, it continues.
///
/// [`ConnectionReset`]: io::ErrorKind::ConnectionReset
///
/// Each direction has its own buffer, which is the same as the one of [`copy`].
pub async fn copy_bidirectional<A, B>(reader: A, writer: B) -> (IoResult<u64>, IoResult<u64>)
where
    A: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite>,
    B: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite>,
{
    let (mut ar, mut aw) = reader.split();
    let (mut br, mut bw) = writer.split();

    join_copies(
        copy_growing(&mut ar, &mut bw, DEFAULT_BUF_SIZE, MAX_COPY_BUF_SIZE),
        copy_growing(&mut br, &mut aw, DEFAULT_BUF_SIZE, MAX_COPY_BUF_SIZE),
    )
    .await
}

/// Whether neither a read nor a write can succeed any more. The errors of other
/// protocols are not from the system, and may be about one direction only.
fn is_connection_lost(e: &io::Error) -> bool {
    e.raw_os_error().is_some()
        && matches!(
            e.kind(),
            io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::NotConnected
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::TimedOut
        )
}

/// Wait for both directions. If one of them cannot read because the connection
/// is lost, the other one cannot write any more, but it doesn't know that while
/// it waits for data.
async fn join_copies(
    a_to_b: impl Future<Output = Result<u64, CopyError>>,
    b_to_a: impl Future<Output = Result<u64, CopyError>>,
) -> (IoResult<u64>, IoResult<u64>) {
    match select(pin!(a_to_b), pin!(b_to_a)).await {
        Either::Left((a, b)) => finish_copies(a, b).await,
        Either::Right((b, a)) => {
            let (b, a) = finish_copies(b, a).await;
            (a, b)
        }
    }
}

async fn finish_copies(
    first: Result<u64, CopyError>,
    second: impl Future<Output = Result<u64, CopyError>>,
) -> (IoResult<u64>, IoResult<u64>) {
    let mut second = pin!(second);
    let second = match &first {
        Err(CopyError::Read(e)) if is_connection_lost(e) => {
            // It may have finished as well.
            let res = poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await;
            match res {
                Poll::Ready(res) => res.map_err(Into::into),
                Poll::Pending => Err(io::Error::new(
                    e.kind(),
                    "stopped because the other direction failed to read",
                )),
            }
        }
        _ => second.await.map_err(Into::into),
    };
    (first.map_err(Into::into), second)
}

/// Asynchronously copies data bidirectionally between two pairs of reader and
/// writer with specified buffer sizes.
///
/// This function is like `copy_bidirectional`, but allows you to specify the
/// buffer sizes for each direction of copying.
pub async fn copy_bidirectional_with_sizes<A, B>(
    reader: A,
    writer: B,
    a_to_b_size: usize,
    b_to_a_size: usize,
) -> (IoResult<u64>, IoResult<u64>)
where
    A: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite>,
    B: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite>,
{
    let (mut ar, mut aw) = reader.split();
    let (mut br, mut bw) = writer.split();

    join_copies(
        copy_growing(&mut ar, &mut bw, a_to_b_size, a_to_b_size),
        copy_growing(&mut br, &mut aw, b_to_a_size, b_to_a_size),
    )
    .await
}
