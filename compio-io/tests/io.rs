use std::io::Cursor;

use compio_buf::{
    BufResult, IntoInner, IoBuf, IoBufExt, IoBufMut, IoBufMutExt, IoVectoredBuf, IoVectoredBufMut,
    SetLenExt, arrayvec::ArrayVec,
};
use compio_io::{
    AsyncBufRead, AsyncRead, AsyncReadAt, AsyncReadAtExt, AsyncReadExt, AsyncWrite, AsyncWriteAt,
    AsyncWriteAtExt, AsyncWriteExt, AsyncWriteZerocopy, BufReader, BufWriter, split,
};
use futures_executor::block_on;

#[test]
fn io_read() {
    block_on(async {
        let mut src = &[1u8, 1, 4, 5, 1, 4, 1, 9, 1, 9, 8, 1, 0][..];
        let (len, buf) = src.read(vec![1; 6]).await.unwrap();

        assert_eq!(len, 6);
        assert_eq!(buf, [1, 1, 4, 5, 1, 4]);
        assert_eq!(src.len(), 7);
        assert_eq!(src, [1, 9, 1, 9, 8, 1, 0]);

        let (len, buf) = src.read(vec![0; 20]).await.unwrap();
        assert_eq!(len, 7);
        assert_eq!(buf.len(), 20);
        assert_eq!(&buf[..7], [1, 9, 1, 9, 8, 1, 0]);
    })
}

#[test]
fn io_write() {
    block_on(async {
        let mut dst = Cursor::new([0u8; 10]);
        let (len, _) = dst.write(vec![1, 1, 4, 5, 1, 4]).await.unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst.position(), 6);
        assert_eq!(dst.into_inner(), [1, 1, 4, 5, 1, 4, 0, 0, 0, 0]);

        let mut dst = Cursor::new([0u8; 10]);
        let (len, _) = dst
            .write(vec![1, 1, 4, 5, 1, 4, 1, 9, 1, 9, 8, 1, 0])
            .await
            .unwrap();

        assert_eq!(len, 10);
        assert_eq!(dst.into_inner(), [1, 1, 4, 5, 1, 4, 1, 9, 1, 9]);
    })
}

#[test]
fn io_write_at() {
    block_on(async {
        let mut dst = [0u8; 10];
        let (len, _) = dst.write_at(vec![1, 1, 4, 5, 1, 4], 2).await.unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst, [0, 0, 1, 1, 4, 5, 1, 4, 0, 0]);

        let mut dst = [0u8; 5];
        let (len, _) = dst.write_at(vec![1, 1, 4, 5, 1, 4], 2).await.unwrap();

        assert_eq!(len, 3);
        assert_eq!(dst, [0, 0, 1, 1, 4]);

        let mut dst = [0u8; 5];
        let (len, _) = dst.write_at(vec![1, 1, 4], 6).await.unwrap();

        assert_eq!(len, 0);
        assert_eq!(dst, [0, 0, 0, 0, 0]);

        let mut dst = vec![];
        let (len, _) = dst.write_at(vec![1, 1, 4], 5).await.unwrap();

        assert_eq!(len, 3);
        assert_eq!(dst, [0, 0, 0, 0, 0, 1, 1, 4]);
    })
}

#[test]
fn io_read_at() {
    block_on(async {
        const SRC: [u8; 6] = [1, 1, 4, 5, 1, 4];

        let (len, buf) = SRC.read_at(ArrayVec::<u8, 10>::new(), 2).await.unwrap();

        assert_eq!(len, 4);
        assert_eq!(buf.as_init(), [4, 5, 1, 4]);

        let (len, buf) = SRC.read_at(ArrayVec::<u8, 3>::new(), 2).await.unwrap();

        assert_eq!(len, 3);
        assert_eq!(buf.as_init(), [4, 5, 1]);

        let (len, buf) = SRC.read_at(ArrayVec::<u8, 1>::new(), 7).await.unwrap();

        assert_eq!(len, 0);
        assert!(buf.as_init().is_empty());
    })
}

#[test]
fn readv() {
    block_on(async {
        let mut src = &[1u8, 1, 4, 5, 1, 4, 1, 9, 1, 9, 8, 1, 0][..];
        let (len, buf) = src
            .read_vectored([Vec::with_capacity(6), Vec::with_capacity(4)])
            .await
            .unwrap();
        assert_eq!(len, 10);
        assert_eq!(buf[0], [1, 1, 4, 5, 1, 4]);
        assert_eq!(buf[1], [1, 9, 1, 9]);

        let mut src = &[1u8, 1, 4, 5, 1, 4, 1, 9, 1, 9, 8, 1, 0][..];
        let (len, buf) = src
            .read_vectored([vec![0; 6], Vec::with_capacity(10)])
            .await
            .unwrap();
        assert_eq!(len, 13);
        assert_eq!(buf[0], [1, 1, 4, 5, 1, 4]);
        assert_eq!(buf[1], [1, 9, 1, 9, 8, 1, 0]);

        let mut src = &[1u8, 1, 4, 5, 1, 4, 1, 9, 1, 9, 8, 1, 0][..];
        let (len, buf) = src
            .read_vectored([vec![], Vec::with_capacity(20)])
            .await
            .unwrap();
        assert_eq!(len, 13);
        assert!(buf[0].is_empty());
        assert_eq!(buf[1], [1, 1, 4, 5, 1, 4, 1, 9, 1, 9, 8, 1, 0]);
    })
}

#[test]
fn writev() {
    block_on(async {
        let mut dst = Cursor::new([0u8; 10]);
        let (len, _) = dst
            .write_vectored([vec![1, 1, 4], vec![5, 1, 4]])
            .await
            .unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst.position(), 6);
        assert_eq!(dst.into_inner(), [1, 1, 4, 5, 1, 4, 0, 0, 0, 0]);

        let mut dst = Cursor::new([0u8; 10]);
        let (len, _) = dst
            .write_vectored([vec![1, 1, 4, 5, 1, 4], vec![1, 9, 1, 9, 8, 1, 0]])
            .await
            .unwrap();

        assert_eq!(len, 10);
        assert_eq!(dst.into_inner(), [1, 1, 4, 5, 1, 4, 1, 9, 1, 9]);

        let mut dst = vec![];
        let (len, _) = dst
            .write_vectored([vec![1, 1, 4], vec![5, 1, 4]])
            .await
            .unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst.len(), 6);
        assert_eq!(dst, [1, 1, 4, 5, 1, 4]);

        let mut dst = vec![7u8; 100];
        let (len, _) = dst
            .write_vectored([vec![1, 1, 4], vec![5, 1, 4]])
            .await
            .unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst.len(), 106);
        assert_eq!(&dst[..100], [7; 100]);
        assert_eq!(&dst[100..], [1, 1, 4, 5, 1, 4]);
    })
}

#[test]
fn writev_zerocopy_vec() {
    block_on(async {
        let mut dst = vec![7u8; 100];
        let BufResult(len, ready) = dst
            .write_zerocopy_vectored([vec![1, 1, 4], vec![5, 1, 4]])
            .await;

        assert_eq!(len.unwrap(), 6);
        assert_eq!(dst.len(), 106);
        assert_eq!(&dst[..100], [7; 100]);
        assert_eq!(&dst[100..], [1, 1, 4, 5, 1, 4]);
        let _bufs = ready.await;
    })
}

#[test]
fn readv_at() {
    block_on(async {
        const SRC: [u8; 6] = [1, 1, 4, 5, 1, 4];

        let (len, buf) = SRC
            .read_vectored_at([ArrayVec::<u8, 5>::new(), ArrayVec::<u8, 5>::new()], 2)
            .await
            .unwrap();

        assert_eq!(len, 4);
        assert_eq!(buf[0].as_init(), [4, 5, 1, 4]);
        assert!(buf[1].is_empty());

        let (len, buf) = SRC
            .read_vectored_at([vec![0; 3], Vec::with_capacity(1)], 2)
            .await
            .unwrap();

        assert_eq!(len, 4);
        assert_eq!(buf[0].as_init(), [4, 5, 1]);
        assert_eq!(buf[1].as_init(), [4]);
    })
}

#[test]
fn writev_at() {
    block_on(async {
        let mut dst = [0u8; 10];
        let (len, _) = dst
            .write_vectored_at([vec![1, 1, 4], vec![5, 1, 4]], 2)
            .await
            .unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst, [0, 0, 1, 1, 4, 5, 1, 4, 0, 0]);

        let mut dst = [0u8; 5];
        let (len, _) = dst
            .write_vectored_at([vec![1, 1, 4], vec![5, 1, 4]], 2)
            .await
            .unwrap();

        assert_eq!(len, 3);
        assert_eq!(dst, [0, 0, 1, 1, 4]);

        let mut dst = vec![0u8; 5];
        let (len, _) = dst
            .write_vectored_at([vec![1, 1, 4], vec![5, 1, 4]], 2)
            .await
            .unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst.len(), 8);
        assert_eq!(dst, [0, 0, 1, 1, 4, 5, 1, 4]);

        let mut dst = vec![7u8; 100];
        let (len, _) = dst
            .write_vectored_at([vec![1, 1, 4], vec![5, 1, 4]], 50)
            .await
            .unwrap();

        assert_eq!(len, 6);
        assert_eq!(dst.len(), 100);
        assert_eq!(&dst[..50], [7; 50]);
        assert_eq!(&dst[50..56], [1, 1, 4, 5, 1, 4]);
        assert_eq!(&dst[56..], [7; 44]);
    })
}

#[test]
fn repeat_read_overwrites() {
    block_on(async {
        // The length should not be larger than the capacity.
        let mut src = compio_io::repeat(42);
        let (len, buf) = src.read(vec![0u8; 4]).await.unwrap();
        assert_eq!(len, buf.capacity());
        assert_eq!(buf, vec![42; len]);
    })
}

#[test]
fn repeat_read_vectored() {
    block_on(async {
        let mut src = compio_io::repeat(42);

        let (len, bufs) = src
            .read_vectored([Vec::with_capacity(3), Vec::with_capacity(2)])
            .await
            .unwrap();

        assert_eq!(len, 5);
        assert_eq!(bufs[0], [42, 42, 42]);
        assert_eq!(bufs[1], [42, 42]);
    })
}

struct RepeatOne(u8);

impl AsyncRead for RepeatOne {
    async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
        let slice = unsafe { buf.as_uninit() };
        if !slice.is_empty() {
            slice[0].write(self.0);
            unsafe { buf.advance_to(1) };
            BufResult(Ok(1), buf)
        } else {
            BufResult(Ok(0), buf)
        }
    }
}

impl AsyncReadAt for RepeatOne {
    async fn read_at<T: IoBufMut>(&self, mut buf: T, pos: u64) -> BufResult<usize, T> {
        let slice = unsafe { buf.as_uninit() };
        if !slice.is_empty() {
            if pos == 0 {
                slice[0].write(0);
            } else {
                slice[0].write(self.0);
            }
            unsafe { buf.advance_to(1) };
            BufResult(Ok(1), buf)
        } else {
            BufResult(Ok(0), buf)
        }
    }
}

#[test]
fn read_exact() {
    block_on(async {
        let mut src = RepeatOne(114);

        let ((), buf) = src.read_exact(vec![0; 5]).await.unwrap();
        assert_eq!(buf, [114; 5]);

        let ((), buf) = src.read_exact_at(Vec::with_capacity(5), 0).await.unwrap();
        assert_eq!(buf, [0, 114, 114, 114, 114]);

        let ((), bufs) = src
            .read_vectored_exact([vec![0; 2], vec![0; 3]])
            .await
            .unwrap();
        assert_eq!(bufs[0], [114; 2]);
        assert_eq!(bufs[1], [114; 3]);

        let ((), bufs) = src
            .read_vectored_exact_at([vec![0; 1], Vec::with_capacity(4)], 0)
            .await
            .unwrap();
        assert_eq!(bufs[0], [0]);
        assert_eq!(bufs[1], [114; 4]);
    })
}

struct WriteOne(Vec<u8>);

impl AsyncWrite for WriteOne {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        let slice = buf.as_init();
        if !slice.is_empty() {
            self.0.push(slice[0]);
            BufResult(Ok(1), buf)
        } else {
            BufResult(Ok(0), buf)
        }
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl AsyncWriteAt for WriteOne {
    async fn write_at<T: IoBuf>(&mut self, buf: T, pos: u64) -> BufResult<usize, T> {
        let pos = pos as usize;
        if pos > self.0.len() {
            BufResult(
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid position",
                )),
                buf,
            )
        } else {
            let slice = buf.as_init();
            if !slice.is_empty() {
                if pos == self.0.len() {
                    self.0.push(slice[0]);
                } else {
                    self.0[pos] = slice[0];
                }
                BufResult(Ok(1), buf)
            } else {
                BufResult(Ok(0), buf)
            }
        }
    }
}

#[test]
fn write_all() {
    block_on(async {
        let mut dst = WriteOne(vec![]);

        let ((), _) = dst.write_all([1, 1, 4, 5, 1, 4]).await.unwrap();
        assert_eq!(dst.0, [1, 1, 4, 5, 1, 4]);

        let ((), _) = dst.write_all_at([114, 114, 114], 2).await.unwrap();
        assert_eq!(dst.0, [1, 1, 114, 114, 114, 4]);

        let ((), _) = dst
            .write_vectored_all(([1u8, 9], ([8u8, 1, 0],)))
            .await
            .unwrap();
        assert_eq!(dst.0, [1, 1, 114, 114, 114, 4, 1, 9, 8, 1, 0]);

        let ((), _) = dst
            .write_vectored_all_at([[19, 19], [8, 10]], 5)
            .await
            .unwrap();
        assert_eq!(dst.0, [1, 1, 114, 114, 114, 19, 19, 8, 10, 1, 0]);
    })
}

struct ReadOne(Cursor<Vec<u8>>);

impl AsyncRead for ReadOne {
    async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
        let slice = unsafe { buf.as_uninit() };
        if !slice.is_empty() {
            let ob = [0];
            match self.0.read(ob).await {
                BufResult(Ok(res), ob) => {
                    if res == 0 {
                        BufResult(Ok(0), buf)
                    } else {
                        slice[0].write(ob[0]);
                        unsafe { buf.advance_to(1) };
                        BufResult(Ok(1), buf)
                    }
                }
                BufResult(Err(e), _) => BufResult(Err(e), buf),
            }
        } else {
            BufResult(Ok(0), buf)
        }
    }
}

#[test]
fn read_to_end() {
    block_on(async {
        let mut src = ReadOne(Cursor::new(vec![1, 1, 4, 5, 1, 4]));

        let (len, buf) = src.read_to_end(vec![]).await.unwrap();
        assert_eq!(len, 6);
        assert_eq!(buf, [1, 1, 4, 5, 1, 4]);
    })
}

#[test]
fn read_to_string() {
    block_on(async {
        let mut src = ReadOne(Cursor::new("test".to_string().into_bytes()));

        let (len, buf) = src.read_to_string(String::new()).await.unwrap();
        assert_eq!(len, 4);
        assert_eq!(buf, "test");
    })
}

struct ReadOneAt(Vec<u8>);

impl AsyncReadAt for ReadOneAt {
    async fn read_at<T: IoBufMut>(&self, mut buf: T, pos: u64) -> BufResult<usize, T> {
        let pos = pos as usize;
        if pos > self.0.len() {
            BufResult(
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid position",
                )),
                buf,
            )
        } else {
            let slice = unsafe { buf.as_uninit() };
            if !slice.is_empty() && pos < self.0.len() {
                slice[0].write(self.0[pos]);
                unsafe { buf.advance_to(1) };
                BufResult(Ok(1), buf)
            } else {
                BufResult(Ok(0), buf)
            }
        }
    }
}

#[test]
fn read_to_end_at() {
    block_on(async {
        let src = ReadOneAt(vec![1, 1, 4, 5, 1, 4]);

        let (len, buf) = src.read_to_end_at(vec![], 2).await.unwrap();
        assert_eq!(len, 4);
        assert_eq!(buf, [4, 5, 1, 4]);
    })
}

#[test]
fn read_to_string_at() {
    block_on(async {
        let mut src = vec![1, 1];
        src.extend_from_slice("test".as_bytes());
        let src = ReadOneAt(src);

        let (len, buf) = src.read_to_string_at(String::new(), 2).await.unwrap();
        assert_eq!(len, 4);
        assert_eq!(buf, "test");
    })
}

#[test]
fn split_unsplit() {
    block_on(async {
        let src = Cursor::new([1, 1, 4, 5, 1, 4]);
        let (mut read, mut write) = split(src);

        let (len, buf) = read.read([0, 0, 0]).await.unwrap();
        assert_eq!(len, 3);
        assert_eq!(buf, [1, 1, 4]);

        let (len, _) = write.write([2, 2, 2]).await.unwrap();
        assert_eq!(len, 3);

        let src = read.unsplit(write);
        assert_eq!(src.into_inner(), [1, 1, 4, 2, 2, 2]);
    })
}

#[derive(Debug)]
struct DuplexRecorder {
    read_data: Vec<u8>,
    read_pos: usize,
    written: Vec<u8>,
    read_calls: usize,
    read_vectored_calls: usize,
    write_calls: usize,
    write_vectored_calls: usize,
    flush_count: usize,
    shutdown_count: usize,
}

impl DuplexRecorder {
    fn new(read_data: impl Into<Vec<u8>>) -> Self {
        Self {
            read_data: read_data.into(),
            read_pos: 0,
            written: vec![],
            read_calls: 0,
            read_vectored_calls: 0,
            write_calls: 0,
            write_vectored_calls: 0,
            flush_count: 0,
            shutdown_count: 0,
        }
    }
}

impl AsyncRead for DuplexRecorder {
    async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
        self.read_calls += 1;
        let src = &self.read_data[self.read_pos..];
        let dst = unsafe { buf.as_uninit() };
        let copied = src.len().min(dst.len());
        for (dst, src) in dst.iter_mut().zip(src.iter()).take(copied) {
            dst.write(*src);
        }
        self.read_pos += copied;
        unsafe { buf.advance_to(copied) };
        BufResult(Ok(copied), buf)
    }

    async fn read_vectored<V: IoVectoredBufMut>(&mut self, mut buf: V) -> BufResult<usize, V> {
        self.read_vectored_calls += 1;
        let total = self.read_data[self.read_pos..].len();
        let mut this = &self.read_data[self.read_pos..];

        for slice in unsafe { buf.iter_uninit_slice() } {
            let copied = this.len().min(slice.len());
            for (dst, src) in slice.iter_mut().zip(this.iter()).take(copied) {
                dst.write(*src);
            }
            this = &this[copied..];
            if this.is_empty() {
                break;
            }
        }

        let copied = total - this.len();
        self.read_pos += copied;
        unsafe {
            buf.advance_vec_to(copied);
        }
        BufResult(Ok(copied), buf)
    }
}

impl AsyncBufRead for DuplexRecorder {
    async fn fill_buf(&mut self) -> std::io::Result<&'_ [u8]> {
        Ok(&self.read_data[self.read_pos..])
    }

    fn consume(&mut self, amount: usize) {
        self.read_pos = (self.read_pos + amount).min(self.read_data.len());
    }
}

impl AsyncWrite for DuplexRecorder {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        self.write_calls += 1;
        let slice = buf.as_init();
        self.written.extend_from_slice(slice);
        BufResult(Ok(slice.len()), buf)
    }

    async fn write_vectored<T: IoVectoredBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        self.write_vectored_calls += 1;
        let mut written = 0;
        for slice in buf.iter_slice() {
            written += slice.len();
            self.written.extend_from_slice(slice);
        }
        BufResult(Ok(written), buf)
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        self.flush_count += 1;
        Ok(())
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        self.shutdown_count += 1;
        Ok(())
    }
}

#[test]
fn buf_reader_async_write_forwards() {
    block_on(async {
        let mut reader = BufReader::new(DuplexRecorder::new([1u8, 2, 3]));

        let (len, _) = reader.write(vec![10, 11]).await.unwrap();
        assert_eq!(len, 2);

        let (len, _) = reader
            .write_vectored([vec![12], vec![13, 14, 15]])
            .await
            .unwrap();
        assert_eq!(len, 4);

        reader.flush().await.unwrap();
        reader.shutdown().await.unwrap();

        let inner = reader.into_inner();
        assert_eq!(inner.written, [10, 11, 12, 13, 14, 15]);
        assert_eq!(inner.write_calls, 1);
        assert_eq!(inner.write_vectored_calls, 1);
        assert_eq!(inner.flush_count, 1);
        assert_eq!(inner.shutdown_count, 1);
    })
}

#[test]
fn buf_reader_write_keeps_unread_buffer() {
    block_on(async {
        let mut reader = BufReader::with_capacity(8, DuplexRecorder::new([1u8, 2, 3, 4]));

        let (len, first) = reader.read(vec![0u8; 1]).await.unwrap();
        assert_eq!(len, 1);
        assert_eq!(first, [1]);

        let (len, _) = reader.write([9u8]).await.unwrap();
        assert_eq!(len, 1);

        let ((), rest) = reader.read_exact(vec![0u8; 3]).await.unwrap();
        assert_eq!(rest, [2, 3, 4]);

        let inner = reader.into_inner();
        assert_eq!(inner.written, [9]);
        assert_eq!(inner.read_calls, 1);
    })
}

#[test]
fn buf_writer_async_read_forwards() {
    block_on(async {
        let inner = BufReader::new(Cursor::new(vec![1u8, 2, 3]));
        let mut writer = BufWriter::new(inner);

        let (len, first) = writer.read(vec![0u8; 2]).await.unwrap();
        assert_eq!(len, 2);
        assert_eq!(first, [1, 2]);

        let (len, second) = writer.read(vec![0u8; 2]).await.unwrap();
        assert_eq!(len, 1);
        assert_eq!(&second[..1], [3]);

        let mut writer = BufWriter::with_capacity(16, DuplexRecorder::new([1u8, 2, 3, 4]));
        let (len, bufs) = writer
            .read_vectored([Vec::with_capacity(2), Vec::with_capacity(4)])
            .await
            .unwrap();
        assert_eq!(len, 4);
        assert_eq!(bufs[0], [1, 2]);
        assert_eq!(bufs[1], [3, 4]);

        let inner = writer.into_inner();
        assert_eq!(inner.read_calls, 0);
        assert_eq!(inner.read_vectored_calls, 1);
    })
}

#[test]
fn buf_writer_async_buf_read_forwards() {
    block_on(async {
        let inner = BufReader::new(Cursor::new(vec![1u8, 2, 3]));
        let mut writer = BufWriter::new(inner);

        let first = writer.fill_buf().await.unwrap().to_vec();
        assert_eq!(first, [1, 2, 3]);

        writer.consume(1);
        let second = writer.fill_buf().await.unwrap().to_vec();
        assert_eq!(second, [2, 3]);
    })
}

#[test]
fn buf_writer_read_does_not_implicitly_flush_buffer() {
    block_on(async {
        let mut writer = BufWriter::with_capacity(16, DuplexRecorder::new([7u8, 8]));

        let (len, _) = writer.write([1u8, 2, 3]).await.unwrap();
        assert_eq!(len, 3);

        let (len, buf) = writer.read([0u8; 1]).await.unwrap();
        assert_eq!(len, 1);
        assert_eq!(buf, [7]);

        let inner = writer.into_inner();
        assert!(inner.written.is_empty());
        assert_eq!(inner.write_calls, 0);
        assert_eq!(inner.flush_count, 0);
        assert_eq!(inner.read_calls, 1);
    })
}

#[test]
fn buf_writer_fill_buf_does_not_implicitly_flush_buffer() {
    block_on(async {
        let mut writer = BufWriter::with_capacity(16, DuplexRecorder::new([7u8, 8, 9]));

        let (len, _) = writer.write([1u8, 2, 3]).await.unwrap();
        assert_eq!(len, 3);

        let first = writer.fill_buf().await.unwrap().to_vec();
        assert_eq!(first, [7, 8, 9]);

        writer.consume(2);
        let second = writer.fill_buf().await.unwrap().to_vec();
        assert_eq!(second, [9]);

        let inner = writer.into_inner();
        assert!(inner.written.is_empty());
        assert_eq!(inner.write_calls, 0);
        assert_eq!(inner.flush_count, 0);
    })
}

/// Like the other writers, flushing also flushes the inner writer, but filling
/// the buffer doesn't.
#[test]
fn buf_writer_flushes_inner_writer() {
    block_on(async {
        let inner = BufWriter::with_capacity(64, DuplexRecorder::new([]));
        let mut writer = BufWriter::with_capacity(16, inner);

        writer.write_all([1u8; 40]).await.unwrap();
        writer.flush().await.unwrap();

        let inner = writer.into_inner().into_inner();
        assert_eq!(inner.written, [1u8; 40]);
        assert_eq!(inner.flush_count, 1);
    })
}

#[test]
fn buf_reader_large_read() {
    block_on(async {
        let data: Vec<u8> = (0..100).collect();
        let mut reader = BufReader::with_capacity(8, DuplexRecorder::new(data.clone()));

        // The buffered data comes first.
        let (_, buf) = reader.read_exact(Vec::with_capacity(3)).await.unwrap();
        assert_eq!(buf, data[..3]);
        let (len, buf) = reader.read(Vec::with_capacity(50)).await.unwrap();
        assert_eq!((len, &buf[..]), (5, &data[3..8]));

        // The buffer is empty now, so it is not used.
        let (len, buf) = reader.read(Vec::with_capacity(50)).await.unwrap();
        assert_eq!((len, &buf[..]), (50, &data[8..58]));
        let bufs = [Vec::new(), Vec::with_capacity(8)];
        let (len, bufs) = reader.read_vectored(bufs).await.unwrap();
        assert_eq!((len, bufs.concat()), (8, data[58..66].to_vec()));

        // Small reads are buffered again.
        for i in 66..74 {
            assert_eq!(reader.read_u8().await.unwrap(), i);
        }
        let inner = reader.into_inner();
        assert_eq!((inner.read_calls, inner.read_vectored_calls), (3, 1));
    })
}

#[test]
fn read_to_end_calls() {
    block_on(async {
        let data: Vec<u8> = (0..20_000u32).map(|i| i as u8).collect();

        // An exactly fitting buffer is not reallocated.
        let mut reader = DuplexRecorder::new(data.clone());
        let mut buf = Vec::new();
        buf.reserve_exact(data.len());
        let capacity = buf.capacity();
        let (len, buf) = reader.read_to_end(buf).await.unwrap();
        assert_eq!(len, data.len());
        assert!(buf == data);
        assert_eq!(buf.capacity(), capacity);
        assert_eq!(reader.read_calls, 2);

        // There is more data than expected.
        for capacity in [1, 100, data.len() - 1, data.len() - 32, data.len() - 33] {
            let mut reader = DuplexRecorder::new(data.clone());
            let buf = Vec::with_capacity(capacity);
            let (len, buf) = reader.read_to_end(buf).await.unwrap();
            assert_eq!(len, data.len());
            assert!(buf == data);

            let buf = Vec::with_capacity(capacity);
            let (len, buf) = data[..].read_to_end_at(buf, 0).await.unwrap();
            assert_eq!(len, data.len());
            assert!(buf == data);
        }

        let mut reader = DuplexRecorder::new(data.clone());
        let (_, buf) = reader.read_to_end(vec![]).await.unwrap();
        assert!(buf == data);
        assert!(reader.read_calls <= 4, "{}", reader.read_calls);
    })
}

/// Many small buffers are still merged, because some readers only fill the
/// first one.
#[test]
fn buf_reader_small_vectored() {
    block_on(async {
        let data: Vec<u8> = (0..40).collect();
        let mut reader = BufReader::with_capacity(8, DuplexRecorder::new(data.clone()));
        let bufs: Vec<Vec<u8>> = (0..20).map(|_| Vec::with_capacity(2)).collect();
        let (_, bufs) = reader.read_vectored_exact(bufs).await.unwrap();
        assert_eq!(bufs.concat(), data);
        let inner = reader.into_inner();
        assert_eq!((inner.read_calls, inner.read_vectored_calls), (5, 0));
    })
}

#[test]
fn read_vectored_past_end() {
    block_on(async {
        let mut cursor = Cursor::new(vec![1u8; 10]);
        cursor.set_position(11);
        let (len, _) = cursor.read_vectored([vec![0u8; 4]]).await.unwrap();
        assert_eq!(len, 0);
    })
}

/// The buffer of `copy` grows only if the reader fills it.
#[test]
fn copy_buffer_grows() {
    use compio_io::util::{copy, copy_with_size};

    struct Source {
        left: usize,
        max: usize,
        capacities: Vec<usize>,
    }

    impl AsyncRead for Source {
        async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
            let capacity = buf.buf_capacity();
            self.capacities.push(capacity);
            let len = self.left.min(self.max).min(capacity);
            self.left -= len;
            // SAFETY: Only initialized bytes are written.
            let slice = unsafe { buf.as_uninit() };
            for byte in &mut slice[..len] {
                byte.write(5);
            }
            unsafe { buf.set_len(len) };
            BufResult(Ok(len), buf)
        }
    }

    const LEN: usize = if cfg!(miri) { 1 << 17 } else { 1 << 20 };

    let run = |max, size| {
        let mut source = Source {
            left: LEN,
            max,
            capacities: vec![],
        };
        let mut out = vec![];
        let res = block_on(async {
            match size {
                Some(size) => copy_with_size(&mut source, &mut out, size).await,
                None => copy(&mut source, &mut out).await,
            }
        });
        assert_eq!(res.unwrap(), LEN as u64);
        assert!(out == [5; LEN]);
        source.capacities
    };

    let capacities = run(usize::MAX, None);
    assert_eq!(capacities[..4], [8192, 16384, 32768, 65536]);
    assert!(capacities[4..].iter().all(|c| *c == 65536));
    assert!(run(1000, None).iter().all(|c| *c == 8192));
    assert!(run(usize::MAX, Some(4096)).iter().all(|c| *c == 4096));
}

/// Data accepted by `BufWriter` is written exactly once, even if the writer
/// fails sometimes.
#[test]
fn buf_writer_retry() {
    #[derive(Default)]
    struct Unreliable {
        calls: usize,
        out: Vec<u8>,
        kind: Option<std::io::ErrorKind>,
    }

    impl AsyncWrite for Unreliable {
        async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            self.calls += 1;
            assert!(self.calls < 1000, "the data is written again and again");
            if let Some(kind) = self.kind
                && self.calls % 2 == 1
            {
                return BufResult(Err(kind.into()), buf);
            }
            // Short writes.
            let len = buf.buf_len().min(5);
            self.out.extend_from_slice(&buf.as_init()[..len]);
            BufResult(Ok(len), buf)
        }

        async fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        async fn shutdown(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    use std::io::ErrorKind;

    let data = (0..200u8).collect::<Vec<_>>();
    for kind in [ErrorKind::Interrupted, ErrorKind::StorageFull] {
        for vectored in [false, true] {
            let inner = Unreliable {
                kind: Some(kind),
                ..Default::default()
            };
            let mut writer = BufWriter::with_capacity(16, inner);
            let mut errors = 0;
            block_on(async {
                let mut pos = 0;
                while pos < data.len() {
                    let chunk = data[pos..(pos + 12).min(data.len())].to_vec();
                    let res = if vectored {
                        writer.write_vectored([chunk]).await.0
                    } else {
                        writer.write(chunk).await.0
                    };
                    match res {
                        Ok(n) => pos += n,
                        Err(e) => {
                            assert_eq!(e.kind(), kind);
                            errors += 1;
                        }
                    }
                }
                while let Err(e) = writer.flush().await {
                    assert_eq!(e.kind(), kind);
                    errors += 1;
                }
            });
            assert_eq!(writer.into_inner().out, data);
            // `Interrupted` is retried, and the others are reported.
            assert_eq!(errors > 0, kind == ErrorKind::StorageFull);
        }
    }
}

/// `copy_bidirectional` only stops the other direction if the connection is
/// lost.
#[test]
fn copy_bidirectional_read_error() {
    use std::io::ErrorKind;

    use compio_io::util::copy_bidirectional;

    #[cfg(windows)]
    const RESET: i32 = 10054;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const RESET: i32 = 104;
    #[cfg(any(target_os = "illumos", target_os = "solaris"))]
    const RESET: i32 = 131;
    #[cfg(not(any(
        windows,
        target_os = "linux",
        target_os = "android",
        target_os = "illumos",
        target_os = "solaris"
    )))]
    const RESET: i32 = 54;

    struct Fail(fn() -> std::io::Error);

    impl AsyncRead for Fail {
        async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
            BufResult(Err((self.0)()), buf)
        }
    }

    /// Yields before each read.
    struct Slow(Cursor<Vec<u8>>);

    impl AsyncRead for Slow {
        async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
            let mut yielded = false;
            std::future::poll_fn(|cx| {
                if std::mem::replace(&mut yielded, true) {
                    return std::task::Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            })
            .await;
            self.0.read(buf).await
        }
    }

    // The errors of the system, of a protocol like QUIC, and of TLS.
    let os: fn() -> _ = || std::io::Error::from_raw_os_error(RESET);
    let quic: fn() -> _ = || std::io::Error::new(ErrorKind::ConnectionReset, "stream");
    let tls: fn() -> _ = || ErrorKind::UnexpectedEof.into();
    assert_eq!(os().kind(), ErrorKind::ConnectionReset);
    for (error, stops) in [(os, true), (quic, false), (tls, false)] {
        let kind = error().kind();
        for first in [true, false] {
            let failed = (Fail(error), vec![]);
            let healthy = (Slow(Cursor::new(vec![3; 100])), vec![]);
            let (fail, other) = block_on(async {
                if first {
                    copy_bidirectional(failed, healthy).await
                } else {
                    let (a, b) = copy_bidirectional(healthy, failed).await;
                    (b, a)
                }
            });
            assert_eq!(fail.unwrap_err().kind(), kind);
            if stops {
                assert_eq!(other.unwrap_err().kind(), kind);
            } else {
                assert_eq!(other.unwrap(), 100);
            }
        }
    }
}
