use compio_io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
    ancillary::{AncillaryBuf, AsyncReadAncillary, ReturnFlags},
};
use compio_net::{UnixListener, UnixStream};

#[compio_macros::test]
async fn accept_read_write() -> std::io::Result<()> {
    let dir = tempfile::Builder::new()
        .prefix("compio-uds-tests")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await?;

    let (mut client, (mut server, _)) =
        futures_util::try_join!(UnixStream::connect(&sock_path), listener.accept()).unwrap();

    client.write_all("hello").await.0?;
    drop(client);

    let buf = Vec::with_capacity(5);
    let ((), buf) = server.read_exact(buf).await.unwrap();
    assert_eq!(&buf[..], b"hello");
    let len = server.read(buf).await.0?;
    assert_eq!(len, 0);
    Ok(())
}

#[compio_macros::test]
async fn shutdown() -> std::io::Result<()> {
    let dir = tempfile::Builder::new()
        .prefix("compio-uds-tests")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await?;

    let (mut client, (mut server, _)) =
        futures_util::try_join!(UnixStream::connect(&sock_path), listener.accept()).unwrap();

    // Shut down the client
    client.shutdown().await?;
    // Read from the server should return 0 to indicate the channel has been
    // closed.
    let n = server.read(Vec::with_capacity(1)).await.0?;
    assert_eq!(n, 0);
    Ok(())
}

#[cfg_attr(windows, ignore)]
#[compio_macros::test]
async fn read_with_ancillary_flags() -> std::io::Result<()> {
    const MSG: &[u8] = b"hello";

    let dir = tempfile::Builder::new()
        .prefix("compio-uds-tests")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await?;

    let (mut client, (mut server, _)) =
        futures_util::try_join!(UnixStream::connect(&sock_path), listener.accept()).unwrap();

    client.write_all(MSG).await.0?;

    let ((n, control_len, flags), (buffer, _control)) = server
        .read_with_ancillary(Vec::with_capacity(8), AncillaryBuf::<64>::new())
        .await
        .unwrap();
    assert_eq!(buffer.as_slice(), MSG);
    assert_eq!(n, MSG.len());
    assert_eq!(control_len, 0);
    assert_eq!(flags, ReturnFlags::empty());

    Ok(())
}

/// The socket is filled many times, and no data should be lost or reordered.
#[compio_macros::test]
async fn large_transfer() -> std::io::Result<()> {
    const LEN: usize = 4 << 20;

    let dir = tempfile::Builder::new()
        .prefix("compio-uds-tests")
        .tempdir()
        .unwrap();
    let sock_path = dir.path().join("connect.sock");

    let listener = UnixListener::bind(&sock_path).await?;

    let (mut client, (mut server, _)) =
        futures_util::try_join!(UnixStream::connect(&sock_path), listener.accept()).unwrap();

    let data = (0..LEN).map(|i| (i / 7 % 251) as u8).collect::<Vec<_>>();
    let expected = data.clone();
    let send = async move {
        let ((), data) = client.write_all(data).await.unwrap();
        let half = data[LEN / 2..].to_vec();
        client.write_vectored_all([data, half]).await.unwrap();
    };
    let recv = async move {
        let ((), buf) = server
            .read_exact(Vec::with_capacity(LEN * 5 / 2))
            .await
            .unwrap();
        buf
    };
    let ((), buf) = futures_util::join!(send, recv);
    assert!(buf[..LEN] == expected);
    assert!(buf[LEN..LEN * 2] == expected);
    assert!(buf[LEN * 2..] == expected[LEN / 2..]);
    Ok(())
}

#[cfg(unix)]
fn pair() -> (UnixStream, UnixStream) {
    let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
    (
        UnixStream::from_std(a).unwrap(),
        UnixStream::from_std(b).unwrap(),
    )
}

#[cfg(unix)]
#[compio_macros::test]
async fn write_with_empty_ancillary() {
    use compio_io::ancillary::AsyncWriteAncillary;

    let (mut client, mut server) = pair();
    let (len, _) = client
        .write_with_ancillary("hello", AncillaryBuf::<64>::new())
        .await
        .unwrap();
    assert_eq!(len, 5);
    let (len, _) = client
        .write_vectored_with_ancillary(["wor", "ld"], Vec::new())
        .await
        .unwrap();
    assert_eq!(len, 5);
    let (_, buffer) = server.read_exact(Vec::with_capacity(10)).await.unwrap();
    assert_eq!(buffer, b"helloworld");
}

/// The received fds should not be inherited by child processes. Apple platforms
/// have no flag for that.
#[cfg(all(unix, not(target_vendor = "apple")))]
#[compio_macros::test]
async fn received_fd_is_close_on_exec() {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    use compio_io::ancillary::{AncillaryIter, AsyncWriteAncillary};
    use compio_runtime::io::ancillary::AsyncReadAncillaryManaged;

    fn check(control: &[u8], flags: ReturnFlags) {
        assert_eq!(flags, ReturnFlags::empty());
        let message = unsafe { AncillaryIter::new(control) }.next().unwrap();
        assert_eq!(message.level(), libc::SOL_SOCKET);
        assert_eq!(message.ty(), libc::SCM_RIGHTS);
        let fd = unsafe { OwnedFd::from_raw_fd(message.data::<i32>().unwrap()) };
        let fd_flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
        assert_eq!(fd_flags, libc::FD_CLOEXEC);
    }

    let (mut client, mut server) = pair();
    let file = std::fs::File::open("Cargo.toml").unwrap();
    for _ in 0..2 {
        let mut control = AncillaryBuf::<64>::new();
        control
            .builder()
            .push(libc::SOL_SOCKET, libc::SCM_RIGHTS, &file.as_raw_fd())
            .unwrap();
        client.write_with_ancillary("x", control).await.unwrap();
    }

    let ((_, control_len, flags), (_, control)) = server
        .read_with_ancillary(Vec::with_capacity(1), AncillaryBuf::<64>::new())
        .await
        .unwrap();
    check(&control[..control_len], flags);

    let (_, control, flags) = server
        .read_managed_with_ancillary(1, AncillaryBuf::<64>::new())
        .await
        .unwrap()
        .unwrap();
    check(&control, flags);
}
