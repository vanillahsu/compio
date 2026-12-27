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

/// Both halves wait until the peer reads, as the reader has to reply to a
/// close message.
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
    const TIMEOUT: Duration = Duration::from_secs(30);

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
            tx.write_all(b"\x88\x00").unwrap();
        }
        let read = compio_runtime::spawn(async move {
            let close = stream.next().await.unwrap().unwrap();
            assert_eq!(close, Message::Close(None));
            stream
        });
        if !reader_last {
            // The message wakes both halves.
            sleep(Duration::from_millis(50)).await;
            tx.write_all(b"\x88\x00").unwrap();
        }
        sleep(Duration::from_millis(100)).await;
        assert!(!send.is_finished() && !read.is_finished());

        let mut peer = tx.try_clone().unwrap();
        let peer = std::thread::spawn(move || {
            let mut buf = vec![0; 1 << 16];
            let mut len = 0;
            loop {
                match peer.read(&mut buf).unwrap() {
                    0 => break len,
                    n => len += n,
                }
            }
        });
        let sink = timeout(TIMEOUT, send)
            .await
            .expect("the writer is not woken")
            .unwrap();
        let stream = timeout(TIMEOUT, read)
            .await
            .expect("the reader is not woken")
            .unwrap();
        drop((sink, stream));
        // The headers with a mask are 14 and 6 bytes. The latter is the reply.
        assert_eq!(peer.join().unwrap(), 14 + LEN + 6);
    }
}

/// Both peers send more than the sockets can hold, and read at the same time.
#[cfg(unix)]
#[compio_macros::test]
async fn split_send_both_ways() {
    use std::time::Duration;

    use compio_net::UnixStream;
    use compio_runtime::time::timeout;
    use compio_ws::WebSocketStream;
    use futures_util::{SinkExt, StreamExt};
    use tungstenite::protocol::Role;

    const COUNT: usize = 200;

    // Some of the messages are received completely while the sockets are full.
    fn len(i: usize) -> usize {
        i * 7919 % 60000
    }

    let (client, server) = std::os::unix::net::UnixStream::pair().unwrap();
    let mut streams = vec![];
    for (stream, role) in [(client, Role::Client), (server, Role::Server)] {
        // The default sizes of some systems are too large to fill the sockets.
        let socket = socket2::SockRef::from(&stream);
        socket.set_send_buffer_size(8192).unwrap();
        socket.set_recv_buffer_size(8192).unwrap();
        let stream = UnixStream::from_std(stream).unwrap();
        let ws = WebSocketStream::from_raw_socket(stream, role, None).await;
        streams.push(ws.unwrap());
    }

    let mut senders = vec![];
    let mut readers = vec![];
    for ws in streams {
        let (mut sink, mut stream) = ws.split();
        senders.push(compio_runtime::spawn(async move {
            for i in 0..COUNT {
                sink.send(Message::Ping(vec![i as u8].into()))
                    .await
                    .unwrap();
                sink.send(Message::Binary(vec![i as u8; len(i)].into()))
                    .await
                    .unwrap();
            }
            sink.send(Message::Text("end".into())).await.unwrap();
        }));
        readers.push(compio_runtime::spawn(async move {
            let mut count = 0;
            while let Some(message) = stream.next().await {
                match message.unwrap() {
                    Message::Binary(data) => {
                        assert_eq!(data, vec![count as u8; len(count)]);
                        count += 1;
                    }
                    Message::Text(_) => break,
                    _ => {}
                }
            }
            assert_eq!(count, COUNT);
            stream
        }));
    }
    // Don't close the sockets before both peers finish, as they send pongs.
    let tasks = async {
        for sender in senders {
            sender.await.unwrap();
        }
        let mut streams = vec![];
        for reader in readers {
            streams.push(reader.await.unwrap());
        }
    };
    timeout(Duration::from_secs(30), tasks)
        .await
        .expect("both peers are waiting");
}

/// A message is returned even if the reply can't be sent, unless it's the last
/// one.
#[cfg(unix)]
#[compio_macros::test]
async fn read_with_blocked_reply() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };

    use compio_net::UnixStream;
    use compio_runtime::time::timeout;
    use compio_ws::WebSocketStream;
    use futures_util::StreamExt;
    use tungstenite::protocol::Role;

    const LEN: usize = 4 << 20;
    const WAIT: Duration = Duration::from_millis(100);
    const TIMEOUT: Duration = Duration::from_secs(30);

    let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let stream = UnixStream::from_std(rx).unwrap();
    let mut ws = WebSocketStream::from_raw_socket(stream, Role::Client, None)
        .await
        .unwrap();
    // Fill the socket.
    let send = ws.send(Message::Binary(vec![0; LEN].into()));
    assert!(timeout(WAIT, send).await.is_err());

    // A ping, a text and a close.
    tx.write_all(b"\x89\x00\x81\x01a\x88\x00").unwrap();
    for expected in [Message::Ping(vec![].into()), Message::Text("a".into())] {
        let message = timeout(TIMEOUT, ws.next()).await.expect("no message");
        assert_eq!(message.unwrap().unwrap(), expected);
    }
    assert!(timeout(WAIT, ws.next()).await.is_err());

    let peer = std::thread::spawn(move || {
        let mut data = vec![];
        tx.read_to_end(&mut data).unwrap();
        data
    });
    let message = timeout(TIMEOUT, ws.next()).await.expect("no message");
    assert_eq!(message.unwrap().unwrap(), Message::Close(None));
    drop(ws);

    // The replies are sent: the headers of the pong and the close frame.
    let data = peer.join().unwrap();
    let replies = &data[14 + LEN..];
    assert_eq!(replies.len(), 12);
    assert_eq!((replies[0], replies[6]), (0x8a, 0x88));
}

/// Create a client whose socket is full, and return the peer, too. The size of
/// the incomplete message is `14 + BLOCKED_LEN`.
#[cfg(unix)]
async fn blocked_client() -> (
    std::os::unix::net::UnixStream,
    compio_ws::WebSocketStream<impl std::os::fd::AsFd + std::fmt::Debug + 'static>,
) {
    use compio_net::UnixStream;
    use compio_ws::WebSocketStream;
    use tungstenite::protocol::Role;

    let (tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let stream = UnixStream::from_std(rx).unwrap();
    let mut ws = WebSocketStream::from_raw_socket(stream, Role::Client, None)
        .await
        .unwrap();
    let send = ws.send(Message::Binary(vec![0; BLOCKED_LEN].into()));
    let wait = std::time::Duration::from_millis(100);
    assert!(compio_runtime::time::timeout(wait, send).await.is_err());
    (tx, ws)
}

#[cfg(unix)]
const BLOCKED_LEN: usize = 4 << 20;

/// The reader goes on sending the reply after it returned the message.
#[cfg(unix)]
#[compio_macros::test]
async fn reader_sends_blocked_reply() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };

    use compio_runtime::time::timeout;
    use futures_util::StreamExt;

    const TIMEOUT: Duration = Duration::from_secs(30);

    let (mut tx, mut ws) = blocked_client().await;
    tx.write_all(b"\x89\x00").unwrap();
    let message = timeout(TIMEOUT, ws.next()).await.expect("no message");
    assert_eq!(message.unwrap().unwrap(), Message::Ping(vec![].into()));

    tx.set_read_timeout(Some(TIMEOUT)).unwrap();
    let peer = std::thread::spawn(move || {
        let mut data = vec![0; 14 + BLOCKED_LEN + 6];
        let res = tx.read_exact(&mut data);
        // Let the reader return.
        tx.write_all(b"\x81\x01a").unwrap();
        res.expect("the pong is not sent");
        assert_eq!(data[14 + BLOCKED_LEN], 0x8a);
    });
    let message = ws.next().await.unwrap().unwrap();
    assert_eq!(message, Message::Text("a".into()));
    peer.join().unwrap();
}

/// A blocked reply doesn't cause another error after the stream has ended.
#[cfg(unix)]
#[compio_macros::test]
async fn end_with_blocked_reply() {
    use std::{io::Write, net::Shutdown, time::Duration};

    use compio_runtime::time::{sleep, timeout};
    use futures_util::{StreamExt, stream::FusedStream};

    let (mut tx, mut ws) = blocked_client().await;
    tx.write_all(b"\x89\x00").unwrap();
    tx.shutdown(Shutdown::Write).unwrap();
    let ping = timeout(Duration::from_secs(30), ws.next()).await;
    assert!(ping.expect("no message").unwrap().unwrap().is_ping());
    assert!(ws.next().await.unwrap().is_err());
    // Now sending fails.
    drop(tx);
    for _ in 0..3 {
        sleep(Duration::from_millis(50)).await;
        assert!(ws.is_terminated());
        assert!(ws.next().await.is_none());
    }
}

/// The memory for the replies is limited if the peer doesn't read, and all of
/// them are sent after it does.
#[cfg(unix)]
#[compio_macros::test]
async fn limited_replies() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };

    use compio_net::UnixStream;
    use compio_runtime::time::timeout;
    use compio_ws::WebSocketStream;
    use futures_util::StreamExt;
    use tungstenite::protocol::Role;

    const COUNT: usize = 20000;

    let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let stream = UnixStream::from_std(rx).unwrap();
    let mut ws = WebSocketStream::from_raw_socket(stream, Role::Client, None)
        .await
        .unwrap();
    let mut peer = tx.try_clone().unwrap();
    let writer = std::thread::spawn(move || {
        let mut ping = [0; 127];
        ping[..2].copy_from_slice(b"\x89\x7d");
        for _ in 0..COUNT {
            tx.write_all(&ping).unwrap();
        }
    });

    let mut count = 0;
    while let Ok(message) = timeout(Duration::from_millis(300), ws.next()).await {
        assert!(message.unwrap().unwrap().is_ping());
        count += 1;
    }
    assert!(count < COUNT / 2, "read {count} pings");

    let reader = std::thread::spawn(move || {
        let mut data = vec![0; COUNT * 131];
        peer.read_exact(&mut data).unwrap();
        assert!(data.chunks(131).all(|pong| pong[..2] == *b"\x8a\xfd"));
    });
    let rest = async {
        for _ in count..COUNT {
            assert!(ws.next().await.unwrap().unwrap().is_ping());
        }
        ws.flush().await.unwrap();
    };
    timeout(Duration::from_secs(30), rest)
        .await
        .expect("the reader is not woken");
    writer.join().unwrap();
    reader.join().unwrap();
}

/// Pings are still returned while the socket is full, if the earlier pongs were
/// sent.
#[cfg(unix)]
#[compio_macros::test]
async fn blocked_replies_again() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };

    use compio_runtime::time::timeout;
    use futures_util::StreamExt;

    // Two rounds exceed the limit of 64 KiB.
    const COUNT: usize = 350;

    let (tx, mut ws) = blocked_client().await;
    for round in 0..2 {
        if round > 0 {
            let send = ws.send(Message::Binary(vec![0; BLOCKED_LEN].into()));
            assert!(timeout(Duration::from_millis(100), send).await.is_err());
        }
        let mut peer = tx.try_clone().unwrap();
        let writer = std::thread::spawn(move || {
            let mut ping = [0; 127];
            ping[..2].copy_from_slice(b"\x89\x7d");
            peer.write_all(&ping.repeat(COUNT)).unwrap();
        });
        let read = async {
            for _ in 0..COUNT {
                assert!(ws.next().await.unwrap().unwrap().is_ping());
            }
        };
        timeout(Duration::from_secs(30), read)
            .await
            .expect("the reader waits for the peer");
        writer.join().unwrap();

        let mut peer = tx.try_clone().unwrap();
        let reader = std::thread::spawn(move || {
            let mut data = vec![0; 14 + BLOCKED_LEN + COUNT * 131];
            peer.read_exact(&mut data).unwrap();
        });
        ws.flush().await.unwrap();
        reader.join().unwrap();
    }
}

/// The replies don't fill a small write buffer, so that it's still possible to
/// send or close, and to reply to a close message.
#[cfg(unix)]
#[compio_macros::test]
async fn blocked_replies_small_buffer() {
    use std::{
        io::{ErrorKind, Read, Write},
        time::Duration,
    };

    use compio_net::UnixStream;
    use compio_runtime::time::timeout;
    use compio_ws::WebSocketStream;
    use futures_util::{SinkExt, StreamExt};
    use tungstenite::protocol::{Role, WebSocketConfig};

    const WAIT: Duration = Duration::from_millis(100);
    const TIMEOUT: Duration = Duration::from_secs(30);

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Action {
        Send,
        Close,
        ReplyToClose,
    }

    async fn test(role: Role, action: Action) {
        let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
        let stream = UnixStream::from_std(rx).unwrap();
        let config = WebSocketConfig::default()
            .write_buffer_size(0)
            .max_write_buffer_size(1000);
        let mut ws = WebSocketStream::from_raw_socket(stream, role, config)
            .await
            .unwrap();
        // Only the frames from a client have a mask, which is zero here.
        let frame = |op: u8| match role {
            Role::Client => vec![op, 0],
            Role::Server => vec![op, 0x80, 0, 0, 0, 0],
        };

        // Fill the socket with pongs or messages.
        let ping = frame(0x89);
        if action == Action::Send {
            // Send pings until nothing can be sent or received.
            let mut sent = 0;
            tx.set_nonblocking(true).unwrap();
            loop {
                loop {
                    match tx.write(&ping[sent % ping.len()..]) {
                        Ok(len) => sent += len,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(e) => panic!("{e}"),
                    }
                }
                match timeout(WAIT, ws.next()).await {
                    Ok(message) => assert!(message.unwrap().unwrap().is_ping()),
                    Err(_) => break,
                }
            }
            tx.set_nonblocking(false).unwrap();
        } else {
            let filler = Message::Binary(vec![0; 100].into());
            while let Ok(res) = timeout(WAIT, ws.send(filler.clone())).await {
                res.unwrap();
            }
            // Their pongs don't fit into the write buffer.
            let mut data = ping.repeat(1000);
            if action == Action::ReplyToClose {
                data.extend(frame(0x88));
            }
            tx.write_all(&data).unwrap();
            while let Ok(message) = timeout(WAIT, ws.next()).await {
                assert!(message.unwrap().unwrap().is_ping());
            }
        }

        let mut peer = tx.try_clone().unwrap();
        let reader = std::thread::spawn(move || {
            std::thread::sleep(WAIT);
            let mut data = vec![];
            // The connection may be reset, as not all pings are received.
            let _ = peer.read_to_end(&mut data);
            data
        });
        let act = async {
            match action {
                Action::Send => {
                    let text = Message::Text("a".repeat(900).into());
                    ws.send(text).await.unwrap();
                }
                Action::Close => SinkExt::close(&mut ws).await.unwrap(),
                Action::ReplyToClose => while !ws.next().await.unwrap().unwrap().is_close() {},
            }
        };
        timeout(TIMEOUT, act).await.expect("not woken");
        drop(ws);

        let data = reader.join().unwrap();
        let mask = if role == Role::Client { 4 } else { 0 };
        let mut rest = &data[..];
        // Skip the pongs and the filler.
        while matches!(rest, [0x8a | 0x82, ..]) {
            rest = &rest[2 + mask + (rest[1] & 0x7f) as usize..];
        }
        let expected = if action == Action::Send { 0x81 } else { 0x88 };
        assert_eq!(rest.first(), Some(&expected), "{role:?} {action:?}");
    }

    for role in [Role::Client, Role::Server] {
        for action in [Action::Send, Action::Close, Action::ReplyToClose] {
            test(role, action).await;
        }
    }
}
