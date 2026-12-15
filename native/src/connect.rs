//! How both pools set up a connection's socket, as reqwest 0.13's connector does through
//! hyper-util 0.1.21's `HttpConnector` (`client/legacy/connect/http.rs`), and the two timeouts
//! that bound connecting and reading:
//!
//! - `resolve=` (reqwest's `DnsResolverWithOverrides`): a host named there, lowercased, takes its
//!   addresses instead of the system resolver's, whatever the connection connects to (the origin,
//!   or the proxy) and for a `socks4://` or `socks5://` proxy's target, which reqwest resolves
//!   with the same resolver. An IP address is never looked up, and the port is always the URL's (or the
//!   scheme's), since lothc gives each override port 0. The URL keeps its host, so `Host`, SNI and
//!   the certificate check still use the name;
//! - `local_address=`: each socket is bound to it, port 0, before connecting, but only for an
//!   address of its family, and the others are never tried (`split_by_preference`). A bind that
//!   fails ends the connect at once, without trying the next address;
//! - TCP keepalive on every socket, reqwest's defaults: 15s idle (or `tcp_keepalive=`), probes
//!   every 15s, 3 of them (socket2's `set_tcp_keepalive`, whose failure is only ever ignored);
//! - `connect_timeout=`, reqwest's connector timeout: one deadline for the whole connect, DNS,
//!   TCP, a proxy's handshake and TLS's, plus hyper-util's own on each TCP attempt, the timeout
//!   divided by how many addresses of that family there are. Either is a timeout error;
//! - happy eyeballs (hyper-util's `ConnectingTcp`, whose 300ms `happy_eyeballs_timeout` reqwest
//!   keeps): the addresses split into the first address's family (preferred) and the other
//!   (fallback), each family's tried in turn. With no fallback addresses (one family, an IP
//!   address, or `local_address=` set) that is the whole connect. Otherwise the fallback starts
//!   300ms after the preferred, or as soon as the preferred has failed, and the two race: the
//!   first to connect wins, and the other's socket is closed. If both fail, the error is that of
//!   the family that failed last, the fallback's on a tie; within a family it is its first
//!   address's, unless a socket can't be set up (open or bind), which ends that family at once;
//! - `read_timeout=` (reqwest's `PendingRequest` and `ReadTimeoutBody`): until a response's head
//!   arrives, a fixed deadline from the request's start (connect and every redirect hop
//!   included), then a limit on each gap in the body, from the head or the last read.
//!
//! The async pool connects its sockets in Python (`lothc/_native_loop.py`, which mirrors the
//! address rules), the sync pool here (`connect_blocking`). Windows' twins are in
//! `connect/windows.rs`.
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use socket2::{Domain, Protocol, SockAddr, Socket, TcpKeepalive, Type};

#[cfg(windows)]
use self::windows::wait_connecting;
use crate::error::{error_chain, Failure};

/// reqwest's `ClientBuilder` defaults: `tcp_keepalive` 15s, `tcp_keepalive_interval` 15s,
/// `tcp_keepalive_retries` 3.
const KEEPALIVE: Duration = Duration::from_secs(15);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
#[cfg(unix)]
const KEEPALIVE_RETRIES: u32 = 3;

/// The connection settings both pools share, built once per client.
pub(crate) struct ConnectSettings {
    overrides: HashMap<String, Vec<IpAddr>>,
    local_address: Option<IpAddr>,
    keepalive: TcpKeepalive,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Option<Duration>,
}

/// pyreqwest's `IpAddr::from_str` with its `ValueError`.
fn parse_ip(text: &str) -> PyResult<IpAddr> {
    text.parse().map_err(|e: std::net::AddrParseError| PyValueError::new_err(e.to_string()))
}

impl ConnectSettings {
    /// The address overrides for `host` (a connection's host, an IPv6 address unbracketed): its
    /// own address if it is one, else its `resolve=` override, else `None` (resolve it).
    pub(crate) fn addresses(&self, host: &str) -> Option<Vec<IpAddr>> {
        match host.parse::<IpAddr>() {
            Ok(ip) => Some(vec![ip]),
            Err(_) => self.override_for(host).cloned(),
        }
    }

    /// `host`'s `resolve=` override, if it has one: never an IP address's, which isn't looked up.
    pub(crate) fn override_for(&self, host: &str) -> Option<&Vec<IpAddr>> {
        if host.parse::<IpAddr>().is_ok() {
            return None;
        }
        self.overrides.get(host)
    }

    /// The `resolve=` override for a `socks4://` or `socks5://` proxy's target (as the URL writes
    /// its host).
    pub(crate) fn socks_override(&self, host: &str) -> Option<IpAddr> {
        self.overrides.get(host).and_then(|addresses| addresses.first().copied())
    }

    /// The local address to bind a socket to `address` from, if any.
    fn local_for(&self, address: &SocketAddr) -> Option<SocketAddr> {
        self.local_address.filter(|local| local.is_ipv4() == address.is_ipv4()).map(|local| SocketAddr::new(local, 0))
    }

    /// The addresses to try, each with its own connect timeout, as hyper-util's `ConnectingTcp`
    /// splits them (`split_by_preference`): the preferred family (the first address's, or
    /// `local_address`'s, whose other family is dropped) and the fallback (the rest), each in
    /// order, each family dividing `connect_timeout` among its addresses.
    pub(crate) fn attempts(&self, addresses: Vec<SocketAddr>) -> (Attempts, Attempts) {
        let (preferred, fallback): (Vec<SocketAddr>, Vec<SocketAddr>) = match self.local_address {
            Some(local) => (addresses.into_iter().filter(|a| a.is_ipv4() == local.is_ipv4()).collect(), Vec::new()),
            None => {
                let v6 = addresses.first().is_some_and(SocketAddr::is_ipv6);
                addresses.into_iter().partition(|a| a.is_ipv6() == v6)
            }
        };
        let share = |count: usize| self.connect_timeout.and_then(|t| t.checked_div(u32::try_from(count).unwrap_or(u32::MAX)));
        let (first, rest) = (share(preferred.len()), share(fallback.len()));
        (preferred.into_iter().map(|a| (a, first)).collect(), fallback.into_iter().map(|a| (a, rest)).collect())
    }

    /// Set TCP keepalive on socket `fd` as hyper-util does, ignoring a failure as it does.
    #[cfg(unix)]
    pub(crate) fn keepalive(&self, fd: crate::io::Fd) {
        // SAFETY: `fd` is an open socket its owner keeps open for the length of this call.
        let fd = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
        let _ = socket2::SockRef::from(&fd).set_tcp_keepalive(&self.keepalive);
    }

    /// Where a `socks4://` or `socks5://` proxy's target `host` resolves, first address only: its
    /// override, or the system resolver's.
    pub(crate) fn resolve_first(&self, host: &str) -> Result<Option<IpAddr>, Failure> {
        if let Some(ip) = self.socks_override(host) {
            return Ok(Some(ip));
        }
        let mut addresses = (host, 0).to_socket_addrs().map_err(|e| Failure::Transport(format!("error resolving for socks proxy: {e}")))?;
        Ok(addresses.next().map(|address| address.ip()))
    }

    /// Happy eyeballs, as described above: `preferred` and, from 300ms on or once `preferred` has
    /// failed, `fallback`, their attempts waited on together, until one connects, both fail or
    /// `deadline` passes.
    fn race(&self, preferred: Attempts, fallback: Attempts, deadline: Option<Instant>) -> Result<TcpStream, Failure> {
        let fallback_at = Instant::now() + Duration::from_millis(300);
        let mut families = [Family::new(preferred), Family::new(fallback)];
        let mut fallback_started = false;
        let mut last_error = None;
        if let Some(socket) = connected(families[0].advance(self), &mut last_error) {
            return blocking(socket);
        }
        loop {
            if !fallback_started && (families[0].connecting.is_none() || Instant::now() >= fallback_at) {
                fallback_started = true;
                if let Some(socket) = connected(families[1].advance(self), &mut last_error) {
                    return blocking(socket);
                }
            }
            if fallback_started && families.iter().all(|family| family.connecting.is_none()) {
                return Err(last_error.unwrap_or_else(network_unreachable));
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(Failure::Timeout);
            }
            let wake_at = families
                .iter()
                .filter_map(|family| family.connecting.as_ref().and_then(|(_, until)| *until))
                .chain(deadline)
                .chain((!fallback_started).then_some(fallback_at))
                .min();
            let sockets: Vec<&Socket> = families.iter().filter_map(|family| family.connecting.as_ref().map(|(socket, _)| socket)).collect();
            let mut ready = wait_connecting(&sockets, wake_at).map_err(|e| Failure::Transport(error_chain(&e)))?.into_iter();
            // In order, the preferred first, so on a tie the fallback's error is the one kept.
            for family in &mut families {
                let Some((socket, until)) = &family.connecting else { continue };
                let outcome = if ready.next().unwrap_or(false) {
                    match socket.take_error() {
                        Ok(None) => Ok(()),
                        Ok(Some(error)) | Err(error) => Err(error),
                    }
                } else if until.is_some_and(|until| Instant::now() >= until) {
                    Err(io::ErrorKind::TimedOut.into())
                } else {
                    continue;
                };
                if let Some(socket) = connected(family.settle(self, outcome), &mut last_error) {
                    return blocking(socket);
                }
            }
        }
    }

    /// A blocking, connected socket to `host:port`, resolved and set up as above, each attempt
    /// also bounded by `deadline`.
    pub(crate) fn connect_blocking(&self, host: &str, port: u16, deadline: Option<Instant>) -> Result<TcpStream, Failure> {
        let addresses: Vec<SocketAddr> = match self.addresses(host) {
            Some(ips) => ips.into_iter().map(|ip| SocketAddr::new(ip, port)).collect(),
            None => (host, port).to_socket_addrs().map_err(|e| connect_error(&e))?.collect(),
        };
        let (preferred, fallback) = self.attempts(addresses);
        if !fallback.is_empty() {
            return self.race(preferred, fallback, deadline);
        }
        let mut first_error = None;
        for (address, timeout) in preferred {
            let socket = self.socket_for(&address)?;
            let left = match deadline {
                None => None,
                Some(deadline) => match deadline.checked_duration_since(Instant::now()).filter(|left| !left.is_zero()) {
                    Some(left) => Some(left.max(Duration::from_millis(1))),
                    None => return Err(Failure::Timeout),
                },
            };
            let attempt = match [timeout, left].into_iter().flatten().min() {
                #[cfg(unix)]
                Some(limit) => socket.connect_timeout(&SockAddr::from(address), limit),
                #[cfg(windows)]
                Some(limit) => windows::connect_timeout(&socket, &SockAddr::from(address), limit),
                None => socket.connect(&SockAddr::from(address)),
            };
            match attempt {
                Ok(()) => return Ok(socket.into()),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        Err(match first_error {
            Some(error) => connect_error(&error),
            None => network_unreachable(),
        })
    }

    /// A new socket for `address`: keepalive set, and bound to `local_address` if it applies.
    fn socket_for(&self, address: &SocketAddr) -> Result<Socket, Failure> {
        let socket = Socket::new(Domain::for_address(*address), Type::STREAM, Some(Protocol::TCP))
            .map_err(|e| Failure::Transport(format!("tcp open error: {}", error_chain(&e))))?;
        let _ = socket.set_tcp_keepalive(&self.keepalive);
        if let Some(local) = self.local_for(address) {
            socket.bind(&SockAddr::from(local)).map_err(|e| Failure::Transport(format!("tcp bind local error: {}", error_chain(&e))))?;
        }
        Ok(socket)
    }
}

type Attempts = Vec<(SocketAddr, Option<Duration>)>;

/// One family's addresses, tried in turn, as hyper-util's `ConnectingTcpRemote`.
struct Family {
    attempts: std::vec::IntoIter<(SocketAddr, Option<Duration>)>,
    /// The attempt in flight, and when its share of `connect_timeout` runs out.
    connecting: Option<(Socket, Option<Instant>)>,
    /// The first attempt's error, the family's own once every attempt has failed.
    first_error: Option<io::Error>,
}

impl Family {
    fn new(attempts: Attempts) -> Self {
        Self { attempts: attempts.into_iter(), connecting: None, first_error: None }
    }

    /// Start the next attempt: its socket if it connected at once, `None` while it is in flight,
    /// and an error once every address has failed or a socket can't be set up.
    fn advance(&mut self, settings: &ConnectSettings) -> Result<Option<Socket>, Failure> {
        for (address, share) in self.attempts.by_ref() {
            let socket = settings.socket_for(&address)?;
            match start_connect(&socket, &SockAddr::from(address)) {
                Ok(true) => return Ok(Some(socket)),
                Ok(false) => {
                    self.connecting = Some((socket, share.map(|share| Instant::now() + share)));
                    return Ok(None);
                }
                Err(error) => {
                    self.first_error.get_or_insert(error);
                }
            }
        }
        Err(self.first_error.take().map_or_else(network_unreachable, |error| connect_error(&error)))
    }

    /// The attempt in flight ended with `outcome`: its socket if it connected, else `advance`.
    fn settle(&mut self, settings: &ConnectSettings, outcome: io::Result<()>) -> Result<Option<Socket>, Failure> {
        let connecting = self.connecting.take();
        match outcome {
            Ok(()) => Ok(connecting.map(|(socket, _)| socket)),
            Err(error) => {
                self.first_error.get_or_insert(error);
                self.advance(settings)
            }
        }
    }
}

/// A family's step as `race` keeps it: its socket if it connected, else `None`, its error kept
/// in `last_error` if it failed.
fn connected(step: Result<Option<Socket>, Failure>, last_error: &mut Option<Failure>) -> Option<Socket> {
    match step {
        Ok(socket) => socket,
        Err(error) => {
            *last_error = Some(error);
            None
        }
    }
}

/// `socket`, connected, made blocking again for the sync pool.
fn blocking(socket: Socket) -> Result<TcpStream, Failure> {
    socket.set_nonblocking(false).map_err(|e| Failure::Transport(error_chain(&e)))?;
    Ok(socket.into())
}

/// Start a non-blocking connect of `socket` to `address`: whether it connected at once.
fn start_connect(socket: &Socket, address: &SockAddr) -> io::Result<bool> {
    socket.set_nonblocking(true)?;
    match socket.connect(address) {
        Ok(()) => Ok(true),
        #[cfg(unix)]
        Err(error) if error.raw_os_error() == Some(libc::EINPROGRESS) => Ok(false),
        #[cfg(windows)]
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(error) => Err(error),
    }
}

/// Wait until `wake_at` for any of `sockets`' connects to end, as poll(2) sees it: whether each
/// has.
#[cfg(unix)]
fn wait_connecting(sockets: &[&Socket], wake_at: Option<Instant>) -> io::Result<Vec<bool>> {
    use std::os::fd::AsRawFd;
    let mut pfds: Vec<libc::pollfd> = sockets.iter().map(|socket| libc::pollfd { fd: socket.as_raw_fd(), events: libc::POLLOUT, revents: 0 }).collect();
    let timeout = wake_at.map_or(-1, |wake_at| {
        let left = wake_at.saturating_duration_since(Instant::now());
        i32::try_from(left.as_micros().div_ceil(1000)).unwrap_or(i32::MAX)
    });
    // SAFETY: `pfds` is valid and writable for the whole call, and `nfds` is its length.
    let polled = unsafe { libc::poll(pfds.as_mut_ptr(), libc::nfds_t::try_from(pfds.len()).unwrap_or(0), timeout) };
    if polled < 0 {
        let error = io::Error::last_os_error();
        // Interrupted: nothing ended, and the caller waits again.
        return if error.kind() == io::ErrorKind::Interrupted { Ok(vec![false; pfds.len()]) } else { Err(error) };
    }
    Ok(pfds.iter().map(|pfd| pfd.revents & (libc::POLLOUT | libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0).collect())
}

/// The error when there was no address to try (`local_address=`'s family had none), hyper-util's.
fn network_unreachable() -> Failure {
    Failure::Transport("tcp connect error: Network unreachable".to_owned())
}

/// A connect error: a timeout (hyper-util's own, or the system's) is one, as reqwest's
/// `is_timeout` sees an `io::ErrorKind::TimedOut`.
pub(crate) fn connect_error(error: &io::Error) -> Failure {
    if error.kind() == io::ErrorKind::TimedOut {
        Failure::Timeout
    } else {
        Failure::Transport(error_chain(error))
    }
}

/// A client's connection settings as Python hands them over, validated as pyreqwest's builder
/// validates them: an address that isn't one is a `ValueError` with Rust's message, and each
/// duration is converted from a `timedelta` as pyreqwest's are (a negative one is a
/// `ValueError`).
#[pyclass(frozen, module = "lothc._native")]
pub(crate) struct ConnectOptions {
    pub(crate) settings: Arc<ConnectSettings>,
}

#[pymethods]
impl ConnectOptions {
    #[new]
    #[pyo3(signature = (resolve, local_address, tcp_keepalive, connect_timeout, read_timeout))]
    fn new(
        resolve: Vec<(String, String)>,
        local_address: Option<&str>,
        tcp_keepalive: Option<Duration>,
        connect_timeout: Option<Duration>,
        read_timeout: Option<Duration>,
    ) -> PyResult<Self> {
        let mut overrides = HashMap::new();
        for (host, ip) in resolve {
            overrides.insert(host.to_ascii_lowercase(), vec![parse_ip(&ip)?]);
        }
        let local_address = local_address.map(parse_ip).transpose()?;
        let keepalive = TcpKeepalive::new()
            .with_time(tcp_keepalive.unwrap_or(KEEPALIVE))
            .with_interval(KEEPALIVE_INTERVAL);
        #[cfg(unix)]
        let keepalive = keepalive.with_retries(KEEPALIVE_RETRIES);
        let settings = ConnectSettings { overrides, local_address, keepalive, connect_timeout, read_timeout };
        Ok(Self { settings: Arc::new(settings) })
    }

    /// `local_address`, as Rust writes it, for the async pool's Python side.
    #[getter]
    fn local_address(&self) -> Option<String> {
        self.settings.local_address.map(|ip| ip.to_string())
    }

    /// `connect_timeout` in seconds, for the async pool's Python side.
    #[getter]
    fn connect_timeout(&self) -> Option<f64> {
        self.settings.connect_timeout.map(|t| t.as_secs_f64())
    }

    fn __repr__(&self) -> &'static str {
        "<lothc._native.ConnectOptions>"
    }
}

#[cfg(windows)]
mod windows;
