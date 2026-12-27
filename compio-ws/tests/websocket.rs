use compio_net::{TcpListener, TcpStream};
use compio_ws::{accept_async, client_async};
use futures_channel::oneshot;
use tungstenite::Message;

#[compio_macros::test]
async fn test_handshake() {
    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let _ws = accept_async(stream).await.expect("Server handshake failed");
    })
    .detach();

    let addr = rx.await.expect("Failed to wait for server");

    let tcp = TcpStream::connect(&addr).await.expect("Failed to connect");
    let (_ws, _response) = client_async(&format!("ws://{}", addr), tcp)
        .await
        .expect("Client handshake failed");
}

#[compio_macros::test]
async fn test_echo_message() {
    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let msg = ws.read().await.unwrap();
        ws.send(msg).await.unwrap();
    })
    .detach();

    let addr = rx.await.unwrap();

    let tcp = TcpStream::connect(&addr).await.unwrap();
    let (mut ws, _) = client_async(&format!("ws://{}", addr), tcp).await.unwrap();

    let test_msg = "Hello, WebSocket!";
    ws.send(Message::Text(test_msg.into())).await.unwrap();

    let response = ws.read().await.unwrap();
    assert_eq!(response, Message::Text(test_msg.into()));
}

#[compio_macros::test]
async fn test_binary_message() {
    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let msg = ws.read().await.unwrap();
        ws.send(msg).await.unwrap();
    })
    .detach();

    let addr = rx.await.unwrap();

    let tcp = TcpStream::connect(&addr).await.unwrap();
    let (mut ws, _) = client_async(&format!("ws://{}", addr), tcp).await.unwrap();

    let test_data = vec![1, 2, 3, 4, 5];
    ws.send(Message::Binary(test_data.clone().into()))
        .await
        .unwrap();

    let response = ws.read().await.unwrap();
    assert_eq!(response, Message::Binary(test_data.into()));
}

#[compio_macros::test]
async fn test_ping_pong() {
    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let msg = ws.read().await.unwrap();
        assert!(matches!(msg, Message::Ping(_)));
    })
    .detach();

    let addr = rx.await.unwrap();

    let tcp = TcpStream::connect(&addr).await.unwrap();
    let (mut ws, _) = client_async(&format!("ws://{}", addr), tcp).await.unwrap();

    let ping_data = vec![42];
    ws.send(Message::Ping(ping_data.clone().into()))
        .await
        .unwrap();

    let response = ws.read().await.unwrap();
    assert_eq!(response, Message::Pong(ping_data.into()));
}

#[compio_macros::test]
async fn test_close_handshake() {
    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let msg = ws.read().await.unwrap();
        assert!(msg.is_close());
    })
    .detach();

    let addr = rx.await.unwrap();

    let tcp = TcpStream::connect(&addr).await.unwrap();
    let (mut ws, _) = client_async(&format!("ws://{}", addr), tcp).await.unwrap();

    ws.close(None).await.unwrap();
    let msg = ws.read().await.unwrap();
    assert!(msg.is_close());
}

#[compio_macros::test]
async fn test_multiple_messages() {
    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        for _ in 0..3 {
            let msg = ws.read().await.unwrap();
            ws.send(msg).await.unwrap();
        }
    })
    .detach();

    let addr = rx.await.unwrap();

    let tcp = TcpStream::connect(&addr).await.unwrap();
    let (mut ws, _) = client_async(&format!("ws://{}", addr), tcp).await.unwrap();

    for i in 0..3 {
        let msg = format!("Message {}", i);
        ws.send(Message::Text(msg.clone().into())).await.unwrap();
        let response = ws.read().await.unwrap();
        assert_eq!(response, Message::Text(msg.into()));
    }
}

#[compio_macros::test]
async fn compat_ping_pong() {
    use futures_util::{SinkExt, StreamExt};

    let (tx, rx) = oneshot::channel();

    compio_runtime::spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tx.send(addr).unwrap();

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let msg = ws.next().await.unwrap().unwrap();
        assert!(matches!(msg, Message::Ping(_)));
        SinkExt::close(&mut ws).await.unwrap();
    })
    .detach();

    let addr = rx.await.unwrap();

    let tcp = TcpStream::connect(&addr).await.unwrap();
    let (mut ws, _) = client_async(&format!("ws://{}", addr), tcp).await.unwrap();

    let ping_data = vec![42];
    ws.send(Message::Ping(ping_data.clone().into()))
        .await
        .unwrap();

    let response = ws.next().await.unwrap().unwrap();
    assert_eq!(response, Message::Pong(ping_data.into()));

    let response = ws.next().await.unwrap().unwrap();
    assert!(response.is_close());
}

/// The received messages are not lost if the replies cannot be sent, and the
/// stream ends.
#[cfg(unix)]
#[compio_macros::test]
async fn read_after_flush_error() {
    use std::io::Write;

    use compio_net::UnixStream;
    use compio_ws::WebSocketStream;
    use futures_util::StreamExt;
    use tungstenite::protocol::Role;

    let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    // A ping and two texts. No one reads the pong.
    tx.write_all(b"\x89\x00\x81\x01a\x81\x01b").unwrap();
    drop(tx);

    let stream = UnixStream::from_std(rx).unwrap();
    let mut ws = WebSocketStream::from_raw_socket(stream, Role::Client, None)
        .await
        .unwrap();
    let mut messages = vec![];
    let mut errors = 0;
    loop {
        match ws.next().await {
            Some(Ok(message)) => messages.push(message),
            Some(Err(_)) => errors += 1,
            None => break,
        }
        assert!(errors < 10, "the stream doesn't end");
    }
    assert!(errors > 0);
    assert_eq!(
        messages,
        [
            Message::Ping(vec![].into()),
            Message::Text("a".into()),
            Message::Text("b".into()),
        ]
    );
}

/// Both halves wait until the peer reads, as the reader has to reply to a ping.
#[cfg(unix)]
#[compio_macros::test]
async fn split_both_wait_for_write() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };

    use compio_net::UnixStream;
    use compio_runtime::time::{sleep, timeout};
    use compio_ws::WebSocketStream;
    use futures_util::{SinkExt, StreamExt};
    use tungstenite::protocol::Role;

    const LEN: usize = 4 << 20;
    const TIMEOUT: Duration = Duration::from_secs(10);

    // The waker of the other half shouldn't be lost whichever waits last.
    for reader_last in [false, true] {
        let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
        let stream = UnixStream::from_std(rx).unwrap();
        let ws = WebSocketStream::from_raw_socket(stream, Role::Client, None)
            .await
            .unwrap();
        let (mut sink, mut stream) = ws.split();
        let send = compio_runtime::spawn(async move {
            sink.send(Message::Binary(vec![0; LEN].into()))
                .await
                .unwrap();
            sink
        });
        if reader_last {
            sleep(Duration::from_millis(50)).await;
            tx.write_all(b"\x89\x00").unwrap();
        }
        let read = compio_runtime::spawn(async move {
            let ping = stream.next().await.unwrap().unwrap();
            assert_eq!(ping, Message::Ping(vec![].into()));
            let text = stream.next().await.unwrap().unwrap();
            assert_eq!(text, Message::Text("a".into()));
            stream
        });
        if !reader_last {
            // The ping wakes both halves.
            sleep(Duration::from_millis(50)).await;
            tx.write_all(b"\x89\x00").unwrap();
        }
        sleep(Duration::from_millis(100)).await;
        assert!(!send.is_finished() && !read.is_finished());

        let mut peer = tx.try_clone().unwrap();
        let peer = std::thread::spawn(move || {
            let mut buf = vec![0; 1 << 16];
            while peer.read(&mut buf).unwrap() > 0 {}
        });
        let sink = timeout(TIMEOUT, send)
            .await
            .expect("the writer is not woken")
            .unwrap();
        tx.write_all(b"\x81\x01a").unwrap();
        let stream = timeout(TIMEOUT, read)
            .await
            .expect("the reader is not woken")
            .unwrap();
        drop((sink, stream));
        peer.join().unwrap();
    }
}
