//! `copy_bidirectional` between a QUIC stream and something else.

use std::time::Duration;

use compio_buf::{BufResult, IoBufMut};
use compio_io::{AsyncRead, AsyncWriteExt, util::copy_bidirectional};
use compio_quic::Endpoint;
use compio_runtime::{spawn, time::sleep};
use futures_util::join;

mod common;
use common::{config_pair, subscribe};

/// The upstream answers after a while.
struct Slow(&'static [u8]);

impl AsyncRead for Slow {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        sleep(Duration::from_millis(200)).await;
        self.0.read(buf).await
    }
}

/// The peer only resets its own direction, so it still gets the response.
#[compio_macros::test]
async fn peer_resets_one_direction() {
    let _guard = subscribe();

    let (server_config, client_config) = config_pair(None);
    let server = Endpoint::server("127.0.0.1:0", server_config)
        .await
        .unwrap();
    let client = Endpoint::client("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();

    let (server_conn, client_conn) = join!(
        async { server.wait_incoming().await.unwrap().await.unwrap() },
        async {
            client
                .connect(addr, "localhost", Some(client_config))
                .unwrap()
                .await
                .unwrap()
        }
    );
    let (mut send, mut recv) = client_conn.open_bi().unwrap();
    send.write_all(b"request").await.unwrap();
    let (server_send, server_recv) = server_conn.accept_bi().await.unwrap();
    let copy = spawn(copy_bidirectional(
        (server_recv, server_send),
        (Slow(b"response"), vec![]),
    ));
    sleep(Duration::from_millis(50)).await;
    send.reset(1u32.into()).unwrap();

    let (_, response) = recv.read_to_end(vec![]).await.unwrap();
    assert_eq!(response, b"response");
    let (request, response) = copy.await.unwrap();
    assert!(request.is_err());
    assert_eq!(response.unwrap(), 8);
}
