use std::{
    cell::RefCell,
    io::{self, Cursor},
    rc::Rc,
};

use compio_buf::{
    BufResult, IoBuf, IoBufExt, IoBufMut, IoBufMutExt, arrayvec::ArrayVec, bytes::Bytes,
};
use compio_io::{
    AsyncRead, AsyncReadAt, AsyncWrite, AsyncWriteAt, BufReader, BufWriter,
    framed::{
        Framed,
        codec::{bytes::BytesCodec, serde_json::SerdeJsonCodec},
        frame::LengthDelimited,
    },
};
use futures_executor::block_on;
use futures_util::{SinkExt, StreamExt, lock::Mutex};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Test {
    foo: String,
    bar: usize,
}

struct InMemoryPipe(Cursor<Rc<Mutex<Vec<u8>>>>);

impl AsyncRead for InMemoryPipe {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let BufResult(res, buf) = self
            .0
            .get_ref()
            .lock()
            .await
            .read_at(buf, self.0.position())
            .await;
        match res {
            Ok(len) => {
                self.0.set_position(self.0.position() + len as u64);
                BufResult(Ok(len), buf)
            }
            Err(_) => BufResult(res, buf),
        }
    }
}

impl AsyncWrite for InMemoryPipe {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        let BufResult(res, buf) = self
            .0
            .get_ref()
            .lock()
            .await
            .write_at(buf, self.0.position())
            .await;
        match res {
            Ok(len) => {
                self.0.set_position(self.0.position() + len as u64);
                BufResult(Ok(len), buf)
            }
            Err(_) => BufResult(res, buf),
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        compio_io::AsyncWrite::flush(&mut *self.0.get_ref().lock().await).await
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.0.get_ref().lock().await.shutdown().await
    }
}

#[test]
fn test_framed() {
    block_on(async {
        let codec = SerdeJsonCodec::new();
        let framer = LengthDelimited::new();
        let buf = Rc::new(Mutex::new(vec![]));
        let ins = buf.clone();
        let r = InMemoryPipe(Cursor::new(buf.clone()));
        let w = InMemoryPipe(Cursor::new(buf));
        let mut framed = Framed::symmetric::<Test>(codec, framer)
            .with_reader(r)
            .with_writer(w);

        let origin = Test {
            foo: "hello, world!".to_owned(),
            bar: 114514111,
        };
        framed.send(origin.clone()).await.unwrap();
        framed.send(origin.clone()).await.unwrap();

        let b = ins.lock().await;
        let l = String::from_utf8_lossy(b.as_slice());
        println!("{}", l);
        drop(b);

        let des = framed.next().await.unwrap().unwrap();
        println!("{des:?}");

        assert_eq!(origin, des);
        let des = framed.next().await.unwrap().unwrap();
        println!("{des:?}");

        assert_eq!(origin, des);

        let res = framed.next().await;
        assert!(res.is_none());
    })
}

#[test]
fn test_bytes_framed() {
    block_on(async {
        let buf = b"Hello, world!".to_vec();
        let r = BufReader::with_capacity(5, Cursor::new(buf));

        let mut framed = Framed::new_bytes().with_reader(r);
        let mut s = String::new();
        while let Some(result) = framed.next().await {
            let bytes = result.unwrap();
            s.push_str(str::from_utf8(&bytes).unwrap());
        }
        assert_eq!(s, "Hello, world!");
        let res = framed.next().await;
        assert!(res.is_none());
    })
}

#[derive(Default)]
struct Log {
    max_capacity: usize,
    written: Vec<u8>,
    flushes: usize,
    shutdowns: usize,
}

#[derive(Default, Clone)]
struct Recorder(Rc<RefCell<Log>>);

impl AsyncWrite for Recorder {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        // Pending once, so that the sink has to wait for the write.
        yield_once().await;
        self.0.borrow_mut().written.extend_from_slice(buf.as_init());
        BufResult(Ok(buf.buf_len()), buf)
    }

    async fn flush(&mut self) -> io::Result<()> {
        yield_once().await;
        self.0.borrow_mut().flushes += 1;
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        yield_once().await;
        self.0.borrow_mut().shutdowns += 1;
        Ok(())
    }
}

async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return std::task::Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await
}

/// A stream which is never drained, so the reads end inside of the frames.
struct BusyReader {
    data: Vec<u8>,
    pos: usize,
    log: Recorder,
}

impl AsyncRead for BusyReader {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let BufResult(res, mut buf) = (&self.data[self.pos..]).read(buf).await;
        self.pos += *res.as_ref().unwrap();
        let mut log = self.log.0.borrow_mut();
        log.max_capacity = log.max_capacity.max(buf.buf_capacity());
        BufResult(res, buf)
    }
}

fn bytes_framed() -> Framed<(), (), BytesCodec, LengthDelimited, Bytes, Bytes, Vec<u8>> {
    Framed::symmetric(BytesCodec::new(), LengthDelimited::new())
}

#[test]
fn read_buffer_is_reused() {
    // Miri is too slow for that much data.
    let frames = if cfg!(miri) {
        [(1000, 64), (20_000, 4)]
    } else {
        [(1000, 16 * 1024), (100_000, 100)]
    };
    for (len, count) in frames {
        let log = Recorder::default();
        let mut data = vec![];
        for i in 0..count {
            data.extend_from_slice(&(len as u32).to_be_bytes());
            data.resize(data.len() + len, i as u8);
        }
        let mut framed = bytes_framed().with_reader(BusyReader {
            data,
            pos: 0,
            log: log.clone(),
        });
        block_on(async {
            for i in 0..count {
                let frame = framed.next().await.unwrap().unwrap();
                assert_eq!(frame.len(), len);
                assert!(frame.iter().all(|b| *b == i as u8));
            }
            assert!(framed.next().await.is_none());
        });
        // It is about 16 MiB without reusing the buffer.
        let max_capacity = log.0.borrow().max_capacity;
        assert!(max_capacity <= 512 * 1024, "{max_capacity}");
    }
}

#[test]
fn send_flushes_and_close_shuts_down() {
    let log = Recorder::default();
    let mut framed = bytes_framed().with_writer(log.clone());
    block_on(async {
        framed.send(Bytes::from_static(b"a")).await.unwrap();
        assert_eq!(log.0.borrow().flushes, 1);
        assert_eq!(log.0.borrow().shutdowns, 0);
        // The write is pending when it is closed.
        framed.feed(Bytes::from_static(b"b")).await.unwrap();
        framed.close().await.unwrap();
    });
    assert_eq!(log.0.borrow().written, b"\0\0\0\x01a\0\0\0\x01b");
    assert_eq!(log.0.borrow().shutdowns, 1);
}

#[test]
fn close_unused() {
    let log = Recorder::default();
    let mut framed = bytes_framed().with_writer(log.clone());
    block_on(framed.close()).unwrap();
    assert_eq!(log.0.borrow().shutdowns, 1);
}

#[test]
fn forward_shuts_down() {
    let log = Recorder::default();
    let framed = bytes_framed().with_writer(log.clone());
    let items = [Ok(Bytes::from_static(b"a")), Ok(Bytes::from_static(b"b"))];
    block_on(futures_util::stream::iter(items).forward(framed)).unwrap();
    assert_eq!(log.0.borrow().written.len(), 10);
    assert_eq!(log.0.borrow().shutdowns, 1);
}

#[test]
fn send_with_buf_writer() {
    let log = Recorder::default();
    let mut framed = bytes_framed().with_writer(BufWriter::new(log.clone()));
    block_on(framed.send(Bytes::from_static(b"hello"))).unwrap();
    assert_eq!(log.0.borrow().written, b"\0\0\0\x05hello");
}

/// A buffer which cannot grow is also reused.
#[test]
fn read_with_fixed_capacity() {
    let mut data = vec![];
    for i in 0..100 {
        data.extend_from_slice(&20u32.to_be_bytes());
        data.resize(data.len() + 20, i);
    }
    let mut framed = Framed::symmetric::<Bytes>(BytesCodec::new(), LengthDelimited::new())
        .with_reader(BusyReader {
            data,
            pos: 0,
            log: Recorder::default(),
        })
        .with_buffer(ArrayVec::<u8, 64>::new(), ArrayVec::new());
    block_on(async {
        for i in 0..100 {
            assert_eq!(framed.next().await.unwrap().unwrap(), [i; 20].as_slice());
        }
        assert!(framed.next().await.is_none());
    });
}

/// Each read fills the buffer if there is enough data. Counts the reads.
struct Source {
    data: Cursor<Vec<u8>>,
    reads: Rc<RefCell<Vec<usize>>>,
}

impl Source {
    fn new(data: Vec<u8>) -> (Self, Rc<RefCell<Vec<usize>>>) {
        let reads = Rc::new(RefCell::new(vec![]));
        let source = Self {
            data: Cursor::new(data),
            reads: reads.clone(),
        };
        (source, reads)
    }
}

impl AsyncRead for Source {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let BufResult(res, buf) = self.data.read(buf).await;
        self.reads.borrow_mut().push(*res.as_ref().unwrap());
        BufResult(res, buf)
    }
}

/// The buffer should grow, even if the frames end exactly at its end.
#[test]
fn framed_reads() {
    const COUNT: usize = if cfg!(miri) { 1000 } else { 20_000 };

    let mut frame = [1; 64];
    frame[..4].copy_from_slice(&60u32.to_be_bytes());

    // The default buffer, and a small one of the user.
    for (buf, max_reads) in [(None, 30), (Some(64), 40)] {
        let (source, reads) = Source::new(frame.repeat(COUNT));
        let mut framed = Framed::symmetric::<Bytes>(BytesCodec::new(), LengthDelimited::new());
        if let Some(buf) = buf {
            framed = framed.with_buffer(Vec::with_capacity(buf), vec![]);
        }
        let mut framed = framed.with_reader(source);
        block_on(async {
            for _ in 0..COUNT {
                assert_eq!(framed.next().await.unwrap().unwrap(), frame[4..]);
            }
            assert!(framed.next().await.is_none());
        });
        let reads = reads.borrow();
        assert!(reads.len() < max_reads, "{} reads", reads.len());
        assert!(reads.iter().all(|n| *n <= 65536), "{reads:?}");
    }
}

#[test]
fn bytes_framed_reads() {
    const LEN: usize = if cfg!(miri) { 1 << 17 } else { 1 << 20 };

    let data = (0..LEN).map(|i| (i / 7) as u8).collect::<Vec<_>>();
    let (source, reads) = Source::new(data.clone());
    let mut framed = Framed::new_bytes().with_reader(source);
    let mut out = vec![];
    block_on(async {
        while let Some(bytes) = framed.next().await {
            out.extend_from_slice(&bytes.unwrap());
        }
    });
    assert!(out == data);
    assert!(reads.borrow().len() < 30, "{:?}", reads.borrow());
}
