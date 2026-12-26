//! Receive in many different ways while the peer is sending, and check that no
//! wakeup is lost. Set `SEED` and `ROUNDS` to try more of them.

use std::{cell::Cell, future::poll_fn, pin::pin, task::Poll, time::Duration};

use compio_buf::BufResult;
use compio_io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio_net::{TcpListener, TcpStream};
use compio_runtime::time::{sleep, timeout};
use futures_util::{
    future::{Either, join, join_all, select},
    try_join,
};

const TASKS: usize = 16;

/// Xorshift, as the results should be reproducible.
struct Rng(Cell<u64>);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(Cell::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1))
    }

    fn below(&self, n: usize) -> usize {
        let mut x = self.0.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.set(x);
        (x >> 11) as usize % n
    }

    fn choose(&self, values: &[usize]) -> usize {
        values[self.below(values.len())]
    }
}

async fn yield_times(mut n: usize) {
    poll_fn(|cx| {
        if n == 0 {
            return Poll::Ready(());
        }
        n -= 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |s| s.parse().unwrap())
}

/// Some receives are cancelled before there is any data.
async fn cancel_some(rng: &Rng, mut stream: &TcpStream) {
    for _ in 0..rng.below(3) {
        let recv = pin!(stream.read(Vec::with_capacity(8)));
        let cancel = pin!(yield_times(rng.below(4)));
        if let Either::Left(_) = select(recv, cancel).await {
            panic!("there should be no data");
        }
    }
}

async fn send_all(rng: &Rng, mut stream: TcpStream, total: usize) -> TcpStream {
    let mut sent = 0;
    while sent < total {
        let max = rng.choose(&[4, 200, 9000]);
        let len = (1 + rng.below(max)).min(total - sent);
        let data: Vec<u8> = (sent..sent + len).map(|i| i as u8).collect();
        stream.write_all(data).await.0.unwrap();
        sent += len;
        match rng.below(6) {
            0 => sleep(Duration::from_micros(rng.below(300) as _)).await,
            1..=3 => yield_times(rng.below(6)).await,
            _ => {}
        }
    }
    stream.shutdown().await.unwrap();
    // Close it after everything is received.
    stream
}

async fn recv_once(rng: &Rng, mut stream: &TcpStream, capacity: usize) -> Vec<u8> {
    if rng.below(4) == 0 {
        let bufs = [Vec::with_capacity(capacity), Vec::with_capacity(capacity)];
        let BufResult(res, bufs) = stream.read_vectored(bufs).await;
        res.unwrap();
        bufs.concat()
    } else {
        let BufResult(res, buf) = stream.read(Vec::with_capacity(capacity)).await;
        res.unwrap();
        buf
    }
}

async fn recv_all(rng: &Rng, stream: &TcpStream, total: usize) {
    let mut received = 0;
    loop {
        let capacity = rng.choose(&[1, 3, 64, 200, 4096]).max(total / 200 + 1);
        if rng.below(5) == 0 {
            stream.peek(Vec::with_capacity(capacity)).await.0.unwrap();
        }
        if rng.below(8) == 0 {
            // The order of them is unknown.
            let (a, b) = join(
                recv_once(rng, stream, capacity),
                recv_once(rng, stream, capacity),
            )
            .await;
            received += a.len() + b.len();
            if a.is_empty() || b.is_empty() {
                break;
            }
        } else {
            let data = recv_once(rng, stream, capacity).await;
            if data.is_empty() {
                break;
            }
            for (i, byte) in data.iter().enumerate() {
                assert_eq!(*byte, (received + i) as u8);
            }
            received += data.len();
        }
        if rng.below(3) == 0 {
            // More data may come while nobody waits for it.
            yield_times(rng.below(5)).await;
        }
    }
    assert_eq!(received, total);
}

#[compio_macros::test]
async fn recv_interleaved() {
    let seed = env("SEED", 1);
    let rounds = env("ROUNDS", 10);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    for round in 0..rounds {
        let mut streams = vec![];
        for _ in 0..TASKS {
            let (a, (b, _)) = try_join!(TcpStream::connect(addr), listener.accept()).unwrap();
            a.set_nodelay(true).unwrap();
            b.set_nodelay(true).unwrap();
            streams.push((a, b));
        }
        let tasks = streams
            .into_iter()
            .enumerate()
            .map(|(i, (a, b))| async move {
                let rng = &Rng::new(seed * 1_000_003 + round * 1009 + i as u64);
                let max = rng.choose(&[8, 300, 20000]);
                let total = 1 + rng.below(max);
                cancel_some(rng, &a).await;
                join(send_all(rng, b, total), recv_all(rng, &a, total)).await;
            });
        timeout(Duration::from_secs(20), join_all(tasks))
            .await
            .unwrap_or_else(|_| panic!("stalled: SEED={seed}, round {round}"));
    }
}
