//! A pending receive should not keep the runtime alive, or the task which owns
//! it is never dropped.

use std::rc::Rc;

use compio_net::UdpSocket;
use compio_runtime::Runtime;
use futures_util::StreamExt;

fn check<F: Future<Output = ()> + 'static>(f: impl FnOnce(UdpSocket) -> F) {
    let runtime = Runtime::new().unwrap();
    let guard = Rc::new(());
    let task_guard = guard.clone();
    runtime.block_on(async {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let recv = f(socket);
        compio_runtime::spawn(async move {
            let _guard = task_guard;
            recv.await;
            unreachable!("nothing is sent");
        })
        .detach();
        compio_runtime::time::sleep(std::time::Duration::from_millis(5)).await;
    });
    assert_eq!(Rc::strong_count(&guard), 2);
    drop(runtime);
    assert_eq!(Rc::strong_count(&guard), 1, "the task is leaked");
}

#[test]
fn recv_multi() {
    check(|socket| async move {
        _ = std::pin::pin!(socket.recv_multi(0)).next().await;
    });
}

#[test]
fn recv_from_multi() {
    check(|socket| async move {
        _ = std::pin::pin!(socket.recv_from_multi()).next().await;
    });
}

#[test]
fn recv_msg_multi() {
    check(|socket| async move {
        _ = std::pin::pin!(socket.recv_msg_multi(64)).next().await;
    });
}

#[cfg(unix)]
mod async_fd {
    use std::os::unix::net::UnixStream;

    use compio_runtime::{
        fd::AsyncFd,
        io::{AsyncReadManaged, AsyncReadMulti},
    };

    use super::*;

    fn pair() -> (UnixStream, AsyncFd<UnixStream>) {
        let (tx, rx) = UnixStream::pair().unwrap();
        rx.set_nonblocking(true).unwrap();
        (tx, AsyncFd::new(rx).unwrap())
    }

    #[test]
    fn read_managed() {
        check(|_| async move {
            let (_tx, mut rx) = pair();
            _ = rx.read_managed(0).await;
        });
    }

    #[test]
    fn read_multi() {
        check(|_| async move {
            let (_tx, mut rx) = pair();
            _ = std::pin::pin!(rx.read_multi(0)).next().await;
        });
    }
}
