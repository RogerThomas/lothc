//! `connect.rs` on Windows. Keepalive is set as hyper-util sets it there: the idle time and the
//! interval, but no probe count (`ka_with_retries` is a no-op on Windows).
use std::io;
use std::os::windows::io::{AsRawSocket, BorrowedSocket};
use std::time::{Duration, Instant};

use socket2::{SockAddr, SockRef, Socket};
use windows_sys::Win32::Networking::WinSock::{select, FD_SET, SOCKET, SOCKET_ERROR, TIMEVAL};

use super::ConnectSettings;
use crate::io::Fd;

impl ConnectSettings {
    /// Set TCP keepalive on socket `fd` as hyper-util does, ignoring a failure as it does.
    pub(crate) fn keepalive(&self, fd: Fd) {
        // SAFETY: `fd` is an open socket its owner keeps open for the length of this call.
        let socket = unsafe { BorrowedSocket::borrow_raw(fd) };
        let _ = SockRef::from(&socket).set_tcp_keepalive(&self.keepalive);
    }
}

/// `Socket::connect_timeout`, waiting with `select` as std's `TcpStream::connect_timeout` does.
/// socket2 waits with `WSAPoll`, which before Windows 10 2004 (Server 2019 included) never reports
/// a failed connect, so a refused one would wait out its timeout.
pub(super) fn connect_timeout(socket: &Socket, address: &SockAddr, timeout: Duration) -> io::Result<()> {
    socket.set_nonblocking(true)?;
    let connected = socket.connect(address);
    socket.set_nonblocking(false)?;
    match connected {
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => wait_connected(socket, timeout),
        connected => connected,
    }
}

/// Wait up to `timeout` for a non-blocking connect on `socket` to succeed or fail.
fn wait_connected(socket: &Socket, timeout: Duration) -> io::Result<()> {
    let mut sockets = FD_SET { fd_count: 1, fd_array: [0; 64] };
    sockets.fd_array[0] = socket.as_raw_socket() as SOCKET;
    let (mut writable, mut failed) = (sockets, sockets);
    // A zero `TIMEVAL` would poll rather than wait.
    let micros = timeout.subsec_micros().max(u32::from(timeout.as_secs() == 0));
    let timeout = TIMEVAL { tv_sec: i32::try_from(timeout.as_secs()).unwrap_or(i32::MAX), tv_usec: micros.cast_signed() };
    // SAFETY: both sets and `timeout` are live for the whole call, and each set holds the one
    // socket its `fd_count` says; Winsock ignores `nfds`.
    match unsafe { select(1, std::ptr::null_mut(), &raw mut writable, &raw mut failed, &raw const timeout) } {
        SOCKET_ERROR => Err(io::Error::last_os_error()),
        0 => Err(io::ErrorKind::TimedOut.into()),
        _ if writable.fd_count == 1 => Ok(()),
        _ => Err(socket.take_error()?.unwrap_or_else(|| io::Error::other("tcp connect error"))),
    }
}

/// Wait until `wake_at` for any of `sockets`' connects to end, with `select` as
/// `connect_timeout` waits (at most 64 sockets): whether each has.
pub(super) fn wait_connecting(sockets: &[&Socket], wake_at: Option<Instant>) -> io::Result<Vec<bool>> {
    let mut watched = FD_SET { fd_count: 0, fd_array: [0; 64] };
    for (slot, socket) in watched.fd_array.iter_mut().zip(sockets) {
        *slot = socket.as_raw_socket() as SOCKET;
        watched.fd_count += 1;
    }
    let (mut writable, mut failed) = (watched, watched);
    let timeout = wake_at.map(|wake_at| {
        let left = wake_at.saturating_duration_since(Instant::now());
        TIMEVAL { tv_sec: i32::try_from(left.as_secs()).unwrap_or(i32::MAX), tv_usec: left.subsec_micros().cast_signed() }
    });
    let timeout = timeout.as_ref().map_or(std::ptr::null(), std::ptr::from_ref);
    // SAFETY: both sets are live for the whole call, each holding the `fd_count` sockets it says,
    // and `timeout` is null (wait for ever) or points at a live `TIMEVAL`; Winsock ignores `nfds`.
    if unsafe { select(1, std::ptr::null_mut(), &raw mut writable, &raw mut failed, timeout) } == SOCKET_ERROR {
        return Err(io::Error::last_os_error());
    }
    let ended = |socket: &&Socket| {
        let raw = socket.as_raw_socket() as SOCKET;
        [&writable, &failed].iter().any(|set| set.fd_array[..set.fd_count as usize].contains(&raw))
    };
    Ok(sockets.iter().map(ended).collect())
}
