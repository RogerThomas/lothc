//! `io.rs` on Windows: the same non-blocking `recv`/`send` on a `SOCKET`, through socket2.
//!
//! Two things differ from POSIX, both for the async pool (`lothc/_native_windows.py`):
//!
//! - on asyncio's proactor, readiness to read comes from a zero-byte `sock_recv`, which reports
//!   nothing for a socket shut down locally, so the pool wakes a connection's tasks itself when
//!   it shuts one down (`cut_off`);
//! - nothing reports a socket writable again, so a send that would block is written behind: up
//!   to `BEHIND_LIMIT` of it is handed to Python's `sock_sendall` and counted as sent, and the
//!   stream takes nothing more until that send has finished (`on_writable`). Only what a full send
//!   buffer turns away is copied, the rest of a large upload.
//!
//! The sync pool waits with `WSAPoll` (`sync_pool/windows.rs`), which reports both.
use std::io;
use std::os::windows::io::{BorrowedSocket, RawSocket};
use std::pin::Pin;
use std::task::{Context, Poll};

use socket2::SockRef;

use super::{LoopReady, PlainSocket, PollReady, Readiness};
use crate::sync_pool::CloseWake;

/// A socket as the pools pass it around: a `SOCKET`.
pub(crate) type Fd = RawSocket;
/// No socket (`INVALID_SOCKET`): a connection's `fd` before it has one, and after.
pub(crate) const NO_FD: Fd = RawSocket::MAX;

/// How much of a blocked send is written behind at once.
const BEHIND_LIMIT: usize = 64 * 1024;

/// Run `call` on socket `fd`, which must not be `NO_FD`.
fn with_socket<T>(fd: Fd, call: impl FnOnce(SockRef<'_>) -> T) -> T {
    // SAFETY: `fd` is an open socket its owner (Python's socket, or the sync pool's `TcpStream`)
    // keeps open for the length of this call.
    let socket = unsafe { BorrowedSocket::borrow_raw(fd) };
    call(SockRef::from(&socket))
}

/// `send`, as on POSIX; Windows has no `SIGPIPE` to suppress.
fn send(fd: Fd, buf: &[u8]) -> io::Result<usize> {
    with_socket(fd, |socket| socket.send(buf))
}

/// Whether a socket has anything to read right now (bytes, the peer's close, or an error), as on
/// POSIX: a peek that doesn't wait, since the socket is non-blocking.
pub(crate) fn has_input(fd: Fd) -> bool {
    let mut byte = [std::mem::MaybeUninit::uninit()];
    with_socket(fd, |socket| socket.peek(&mut byte)).map_or_else(|error| error.kind() != io::ErrorKind::WouldBlock, |_| true)
}

/// Shut both directions of a socket down, as on POSIX. Nothing waiting on it hears of that here
/// (see the module's doc).
pub(crate) fn shutdown(fd: Fd) {
    if fd != NO_FD {
        // A socket already shut down or closed only returns an error, as on POSIX.
        let _ = with_socket(fd, |socket| socket.shutdown(std::net::Shutdown::Both));
    }
}

impl LoopReady {
    /// Whether a send written behind is still on its way out; `cx`'s waker is then kept for when
    /// it has gone.
    fn is_behind(&self, cx: &mut Context<'_>) -> bool {
        if !self.flags.writer_requested.get() {
            return false;
        }
        self.flags.write_waker.set(Some(cx.waker().clone()));
        true
    }

    /// A send would block: keep the start of `buf` for the pool to hand to Python's
    /// `sock_sendall` (`take_behind`), and return how much that is.
    fn send_behind(&self, buf: &[u8]) -> usize {
        let taken = &buf[..buf.len().min(BEHIND_LIMIT)];
        self.flags.behind.set(taken.to_vec());
        self.flags.writer_requested.set(true);
        let mut writers = self.writers.take();
        writers.push(self.conn);
        self.writers.set(writers);
        taken.len()
    }

    /// What `send_behind` kept, for the pool's `loop.add_writer`.
    pub(crate) fn take_behind(&self) -> Vec<u8> {
        self.flags.behind.take()
    }
}

impl PollReady {
    /// What wakes this socket's `WSAPoll` when its pool closes.
    pub(crate) fn close_wake(&self) -> &CloseWake {
        &self.0.close_wake
    }
}

impl<R: Readiness> hyper::rt::Read for PlainSocket<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.ready.poll_readable(cx) {
            return Poll::Pending;
        }
        // SAFETY: only the uninitialised tail is handed to `recv`, which writes into it and never
        // reads it; `advance(n)` below then marks exactly the `n` bytes it wrote.
        let dst = unsafe { buf.as_mut() };
        let capacity = dst.len();
        let n = match with_socket(self.fd, |socket| socket.recv(dst)) {
            Ok(n) => n,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                self.ready.wait_readable(cx);
                return Poll::Pending;
            }
            Err(error) => return Poll::Ready(Err(error)),
        };
        // A short read drained the socket, as on POSIX: data that arrives later completes the
        // zero-byte read armed for it, or `WSAPoll`.
        if n > 0 && n < capacity {
            self.ready.mark_drained();
        }
        // SAFETY: `recv` initialised exactly `n` bytes at the start of the region above.
        unsafe { buf.advance(n) };
        Poll::Ready(Ok(()))
    }
}

impl<R: Readiness> hyper::rt::Write for PlainSocket<R> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let behind = self.ready.write_behind();
        if behind.is_some_and(|ready| ready.is_behind(cx)) {
            return Poll::Pending;
        }
        match send(self.fd, buf) {
            Ok(n) => Poll::Ready(Ok(n)),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => match behind {
                Some(ready) => Poll::Ready(Ok(ready.send_behind(buf))),
                None => {
                    self.ready.wait_writable(cx);
                    Poll::Pending
                }
            },
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    /// Not before a send written behind has gone: until then it could still fail.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.ready.write_behind().is_some_and(|ready| ready.is_behind(cx)) {
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
