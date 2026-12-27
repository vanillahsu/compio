use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use compio_quic::Endpoint;
use compio_runtime::time::sleep;

mod common;
use common::{config_pair, subscribe};

/// The endpoint must not receive forever while datagrams keep arriving.
#[compio_macros::test]
async fn flood_does_not_block_timers() {
    let _guard = subscribe();

    const FLOOD_LIMIT: Duration = Duration::from_secs(5);

    let endpoint = Endpoint::server("127.0.0.1:0", config_pair(None).0)
        .await
        .unwrap();
    let addr = endpoint.local_addr().unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let senders = (0..3)
        .map(|_| {
            let stop = stop.clone();
            thread::spawn(move || {
                let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                let start = Instant::now();
                while !stop.load(Ordering::Relaxed) && start.elapsed() < FLOOD_LIMIT {
                    let _ = socket.send_to(&[0; 20], addr);
                }
            })
        })
        .collect::<Vec<_>>();

    for _ in 0..50 {
        sleep(Duration::from_millis(1)).await;
    }
    let flooding = senders.iter().all(|sender| !sender.is_finished());
    stop.store(true, Ordering::Relaxed);
    for sender in senders {
        sender.join().unwrap();
    }
    assert!(flooding, "the timers only ran after the flood");

    endpoint.shutdown().await.unwrap();
}
