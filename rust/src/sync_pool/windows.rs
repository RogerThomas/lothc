//! `sync_pool.rs`'s waits on Windows: `WSAPoll` in place of poll(2).
//!
//! `WSAPoll` watches only sockets, and one thread shutting a socket down doesn't wake another
//! thread's `WSAPoll` on it. So what wakes a waiting thread is a loopback socket pair
//! (`WakePipe`, as Python's own `socket.socketpair()` is made on Windows): one per request
//! handed a connection mid proxy handshake, as on POSIX, and one per pool for `close()`
//! (`CloseWake`), which every connection's waits watch too.
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::windows::io::AsRawSocket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use windows_sys::Win32::Networking::WinSock::{WSAPoll, POLLERR, POLLHUP, POLLNVAL, POLLRDNORM, POLLWRNORM, SOCKET, SOCKET_ERROR, WSAPOLLFD};

use super::{lock, poll_timeout, InFlight, Woke};
use crate::error::{error_chain, Failure};
use crate::io::{Fd, PollReady};

/// `std::os::fd::AsRawFd` for a Windows socket, so `sync_pool.rs` reads the same on both.
pub(super) trait AsRawFd {
    fn as_raw_fd(&self) -> Fd;
}

impl AsRawFd for TcpStream {
    fn as_raw_fd(&self) -> Fd {
        self.as_raw_socket()
    }
}

/// A connected loopback socket pair a thread waiting in `WSAPoll` watches too, so another thread
/// can wake it: POSIX's pipe, which `WSAPoll` can't watch.
pub(super) struct WakePipe {
    read: TcpStream,
    write: TcpStream,
}

impl WakePipe {
    pub(super) fn new() -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let write = TcpStream::connect(listener.local_addr()?)?;
        let (read, peer) = listener.accept()?;
        // Whatever else connected to the port first isn't the other end.
        if peer != write.local_addr()? {
            return Err(io::Error::other("a wake socket pair's ends don't match"));
        }
        read.set_nonblocking(true)?;
        write.set_nonblocking(true)?;
        write.set_nodelay(true)?;
        Ok(Self { read, write })
    }

    pub(super) fn wake(&self) {
        // A full send buffer is already awake.
        let _ = (&self.write).write(&[1]);
    }

    fn drain(&self) {
        let mut buf = [0u8; 16];
        while (&self.read).read(&mut buf).is_ok_and(|n| n > 0) {}
    }

    fn pollfd(&self) -> WSAPOLLFD {
        WSAPOLLFD { fd: self.read.as_raw_socket() as SOCKET, events: POLLRDNORM, revents: 0 }
    }
}

/// What wakes one connection's waits when its pool closes: the pool's wake socket pair, which
/// `close()` writes to once and nothing drains. A wait that sees it stops watching it, so a
/// stream's body, which outlives the client, is woken for it once and then waits as before.
#[derive(Default)]
pub(crate) struct CloseWake {
    wake: OnceLock<Arc<WakePipe>>,
    seen: AtomicBool,
}

impl CloseWake {
    /// Watch `in_flight`'s wake socket pair, made for its first connection. If none can be
    /// opened, a wait hears of `close()` only at its deadline.
    pub(super) fn attach(&self, in_flight: &Mutex<InFlight>) {
        let mut in_flight = lock(in_flight);
        if in_flight.wake.is_none() {
            in_flight.wake = WakePipe::new().ok().map(Arc::new);
        }
        if let Some(wake) = &in_flight.wake {
            let _ = self.wake.set(wake.clone());
        }
    }

    fn watched(&self) -> Option<&WakePipe> {
        if self.seen.load(Ordering::Relaxed) {
            return None;
        }
        self.wake.get().map(|wake| &**wake)
    }
}

/// What one `WSAPoll` saw: whether the socket is readable, and whether `wake` fired.
struct Polled {
    readable: bool,
    woken: bool,
}

/// One `WSAPoll` of `fd` (readable, or writable too if a send is blocked), its pool's `CloseWake`
/// and `wake`, until `deadline`: `None` if that passed first. The pool closing reads as the
/// socket failing, which is what `close()`'s shutdown makes of its next `recv` or `send`.
fn poll(fd: Fd, ready: &PollReady, wake: Option<&WakePipe>, deadline: Option<Instant>) -> Result<Option<Polled>, Failure> {
    let Some(timeout) = poll_timeout(deadline) else { return Ok(None) };
    let events = if ready.wants_writable() { POLLRDNORM | POLLWRNORM } else { POLLRDNORM };
    let closing = ready.close_wake().watched();
    let mut pfds = [WSAPOLLFD { fd: fd as SOCKET, events, revents: 0 }; 3];
    let mut count = 1;
    for other in [closing, wake].into_iter().flatten() {
        pfds[count] = other.pollfd();
        count += 1;
    }
    // SAFETY: `pfds` holds `count` valid, writable `WSAPOLLFD`s for the whole call.
    match unsafe { WSAPoll(pfds.as_mut_ptr(), count as u32, timeout) } {
        0 => Ok(None),
        SOCKET_ERROR => Err(Failure::Transport(error_chain(&io::Error::last_os_error()))),
        _ => {
            // `closing` comes second when there is one, and `wake` last.
            let closed = closing.is_some() && pfds[1].revents != 0;
            let woken = wake.is_some() && pfds[count - 1].revents != 0;
            let revents = pfds[0].revents;
            let failed = closed || revents & (POLLHUP | POLLERR | POLLNVAL) != 0;
            let readable = failed || revents & POLLRDNORM != 0;
            if readable {
                ready.set_readable();
            }
            if failed || revents & POLLWRNORM != 0 {
                ready.set_writable();
            }
            if closed {
                ready.close_wake().seen.store(true, Ordering::Relaxed);
            }
            if let Some(wake) = wake.filter(|_| woken) {
                wake.drain();
            }
            Ok(Some(Polled { readable, woken }))
        }
    }
}

/// Wait for `fd` to be readable (or writable, if a send is blocked) until `deadline`: `None` if
/// it passed first, else whether it is readable.
pub(super) fn wait(fd: Fd, ready: &PollReady, deadline: Option<Instant>) -> Result<Option<bool>, Failure> {
    Ok(poll(fd, ready, None, deadline)?.map(|polled| polled.readable))
}

/// `wait`, also watching `wake`, which wins over the socket when both are ready, as on POSIX.
pub(super) fn wait_or_woken(fd: Fd, ready: &PollReady, wake: Option<&WakePipe>, deadline: Option<Instant>) -> Result<Woke, Failure> {
    Ok(match poll(fd, ready, wake, deadline)? {
        None => Woke::TimedOut,
        Some(polled) if polled.woken => Woke::Pipe,
        Some(_) => Woke::Socket,
    })
}
