use std::{
    fs::{File, OpenOptions},
    future::Future,
    io::{self, IsTerminal},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use compio_driver::SharedFd;
use compio_runtime::{
    Runtime,
    time::{Sleep, sleep},
};
use futures_core::Stream;
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    process::Signal,
    termios::{LocalModes, tcgetattr, tcgetwinsize},
};

use self::{
    input::{Input, ReadState},
    parse::Parser,
};
use crate::event::{Event, InternalEvent};

mod input;
mod parse;

const ESCAPE_TIMEOUT: Duration = Duration::from_millis(20);
#[derive(Clone, Copy)]
enum TermType {
    Tty,
    Stdin,
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
use std::{os::unix::fs::MetadataExt, path::PathBuf};

const TTY_PATH: &str = "/dev/tty";

fn open_terminal(path: impl AsRef<Path>) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32)
        .open(path)
}

/// Open the terminal of stdin.
///
/// `O_NONBLOCK` belongs to the open file description. The one of stdin is
/// usually shared with stdout, stderr and the parent process, so it should not
/// be changed.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn open_stdin() -> io::Result<(File, TermType)> {
    // It opens the terminal again.
    Ok((open_terminal("/dev/stdin")?, TermType::Stdin))
}

/// Open the terminal of stdin.
///
/// `O_NONBLOCK` belongs to the open file description. The one of stdin is
/// usually shared with stdout, stderr and the parent process, so it should not
/// be changed. Opening `/dev/stdin` only duplicates the fd here, so open the
/// terminal with its name.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn open_stdin() -> io::Result<(File, TermType)> {
    use std::os::fd::AsFd;

    use rustix::{process::getsid, termios::tcgetsid};

    let stdin = io::stdin();
    let is_master = is_pty_master();
    if !is_master
        && let Some(name) = stdin_name()
        && let Ok(file) = open_terminal(&name)
        // Opening the name of some devices creates a new one.
        && file.metadata()?.rdev() == rustix::fs::fstat(&stdin)?.st_rdev as u64
    {
        let term_type = if name == Path::new(TTY_PATH) {
            TermType::Tty
        } else {
            TermType::Stdin
        };
        return Ok((file, term_type));
    }

    // The terminal may be owned by another user, e.g., after `su`. The
    // controlling terminal is always accessible.
    if !is_master
        && let Ok(session) = tcgetsid(&stdin)
        && getsid(None) == Ok(session)
        && let Ok(file) = open_terminal(TTY_PATH)
    {
        return Ok((file, TermType::Tty));
    }

    // There's no other way. The flags are restored after that.
    let file = File::from(stdin.as_fd().try_clone_to_owned()?);
    Ok((file, TermType::Stdin))
}

/// The name of a master is the one of its slave on FreeBSD.
#[cfg(target_os = "freebsd")]
fn is_pty_master() -> bool {
    // SAFETY: the request doesn't have an argument.
    unsafe { libc::ioctl(libc::STDIN_FILENO, libc::TIOCPTMASTER) == 0 }
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "freebsd")))]
fn is_pty_master() -> bool {
    false
}

/// `rustix::termios::ttyname` never returns on macOS if there's no name.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn stdin_name() -> Option<PathBuf> {
    use std::{
        ffi::{CStr, OsStr},
        os::unix::ffi::OsStrExt,
    };

    let mut buf = [0u8; 1024];
    // SAFETY: the buffer is valid for its length.
    let res = unsafe { libc::ttyname_r(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len()) };
    if res != 0 {
        return None;
    }
    let name = CStr::from_bytes_until_nul(&buf).ok()?;
    Some(OsStr::from_bytes(name.to_bytes()).into())
}

type ResizeListener = Pin<Box<dyn Future<Output = io::Result<()>>>>;

pub(crate) struct EventSource {
    input: Input,
    terminal: SharedFd<File>,
    /// The original flags of the terminal.
    flags: OFlags,
    parser: Parser,
    escape_timer: Option<Sleep>,
    resize: ResizeListener,
    input_closed: bool,
}

impl EventSource {
    pub(crate) fn new() -> io::Result<Self> {
        let runtime = Runtime::try_current().ok_or_else(|| {
            io::Error::other("EventStream must be created inside a Compio runtime")
        })?;

        let (terminal, term_type) = if io::stdin().is_terminal() {
            open_stdin()?
        } else {
            (open_terminal(TTY_PATH)?, TermType::Tty)
        };
        let terminal = SharedFd::new(terminal);
        let termios = tcgetattr(&terminal)?;

        // liburing issue #1185 found that setting O_NONBLOCK at open time was
        // not sufficient for tty multishot reads. Repeat it with F_SETFL.
        let flags = fcntl_getfl(&terminal)?;
        fcntl_setfl(&terminal, flags | OFlags::NONBLOCK)?;

        let input = Input::new(terminal.clone(), runtime, term_type).inspect_err(|_| {
            let _ = fcntl_setfl(&terminal, flags);
        })?;

        Ok(Self {
            input,
            terminal,
            flags,
            parser: Parser::new(!termios.local_modes.contains(LocalModes::ICANON)),
            escape_timer: None,
            resize: resize_listener(),
            input_closed: false,
        })
    }

    fn update_escape_timer(&mut self, cx: &mut Context<'_>) {
        if !self.parser.has_ambiguous_escape() {
            self.escape_timer = None;
            return;
        }
        if self.escape_timer.is_none() {
            let mut timer = sleep(ESCAPE_TIMEOUT);
            let _ = Pin::new(&mut timer).poll(cx);
            self.escape_timer = Some(timer);
        }
    }

    fn poll_escape_timer(&mut self, cx: &mut Context<'_>) {
        let expired = self
            .escape_timer
            .as_mut()
            .is_some_and(|timer| Pin::new(timer).poll(cx).is_ready());
        if expired {
            self.escape_timer = None;
            self.parser.resolve_escape();
        }
    }

    fn poll_resize(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<InternalEvent>>> {
        let Poll::Ready(result) = self.resize.as_mut().poll(cx) else {
            return Poll::Pending;
        };

        self.resize = resize_listener();
        let _ = self.resize.as_mut().poll(cx);
        if let Err(error) = result {
            return Poll::Ready(Some(Err(error)));
        }
        let size = match tcgetwinsize(&self.terminal) {
            Ok(size) => size,
            Err(error) => return Poll::Ready(Some(Err(error.into()))),
        };
        Poll::Ready(Some(Ok(InternalEvent::Event(Event::Resize(
            size.ws_col,
            size.ws_row,
        )))))
    }
}

impl Drop for EventSource {
    fn drop(&mut self) {
        // The terminal may be shared with stdin if it cannot be opened.
        let _ = fcntl_setfl(&self.terminal, self.flags);
    }
}

impl Stream for EventSource {
    type Item = io::Result<InternalEvent>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let this = self.as_mut().get_mut();
            if let Some(event) = this.parser.next() {
                return Poll::Ready(Some(Ok(event)));
            }

            this.poll_escape_timer(cx);
            if let Some(event) = this.parser.next() {
                return Poll::Ready(Some(Ok(event)));
            }

            if !this.input_closed {
                match this.input.poll_read(cx, &mut this.parser) {
                    Poll::Ready(Ok(ReadState::Data)) => {
                        this.update_escape_timer(cx);
                        continue;
                    }
                    Poll::Ready(Ok(ReadState::Closed)) => {
                        this.input_closed = true;
                        this.parser.resolve_escape();
                        continue;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Some(Err(error))),
                    Poll::Pending => {}
                }
            }

            if let Poll::Ready(event) = this.poll_resize(cx) {
                return Poll::Ready(event);
            }
            if this.input_closed {
                return Poll::Ready(None);
            }

            this.update_escape_timer(cx);
            return Poll::Pending;
        }
    }
}

fn resize_listener() -> ResizeListener {
    Box::pin(compio_signal::unix::signal(Signal::WINCH.as_raw()))
}
