//! The async pool: hyper's HTTP/1.1 client on the asyncio loop's thread, no tokio, no I/O thread.
//!
//! Python owns the sockets: it connects them (`loop.sock_connect`, asked for through
//! `spawn_connect`) and registers each with `loop.add_reader`, whose callback is `on_readable`.
//! That marks the socket readable and runs a single-thread executor (futures' `LocalPool`) polling
//! hyper under the GIL. A send that would block asks for `loop.add_writer` (one-shot: `on_writable`
//! removes it again). Finished requests are resolved in one pass, building exactly what lothc's
//! verbs return (see `response.rs`), through asyncio futures created on the loop.
//!
//! Timeouts share ONE `loop.call_later` timer, armed for the earliest deadline in a heap (a
//! per-request `call_later` + `cancel()` measured ~1.3us of ~11us). A request that expires in
//! flight has its connection's socket shut down, which fails hyper's I/O; that failure is reported
//! as the timeout. In-flight state lives in a generation-tagged slab (O(1), no hashing), and heap
//! entries for finished requests are dropped lazily.
//!
//! `connect_timeout` and `read_timeout` (`connect.rs`) ride the same timer: a connection's connect
//! deadline covers Python's connect, a proxy's handshake and TLS's (driven by its first request),
//! and a request's read deadline is fixed until its head arrives, then re-armed lazily from the
//! last time its socket was read (`Conn::last_read`) when it fires. A streamed body read ahead
//! into a full channel isn't read, so a consumer slower than `read_timeout` times out, as
//! pyreqwest's does once its body reader's buffer fills.
//!
//! Connections are pooled per origin (scheme, host, port), opened on demand when requests queue
//! up, and replaced when one dies. A free connection is looked at (`has_input`) before it takes
//! another request, since the loop may report a server's close only after the next request was
//! sent on it. A request hyper still reports as never sent (a stale keep-alive
//! connection) is re-queued, as reqwest's pool does; anything else fails. Idle connections expire
//! as reqwest's do (`idle.rs`); the reaper that closes them with no request arriving rides the
//! same shared timer as the request deadlines (`reap_at`), so pooling a connection arms nothing.
//!
//! A connection through a proxy connects its socket to the proxy, then runs the proxy's handshake
//! (`proxy.rs`, TLS to an `https://` proxy included when it carries a tunnel) on the executor over
//! the same loop readiness, before TLS and hyper. It counts as connecting until then, so the
//! requests waiting for it (and their deadlines) cover the proxy hop. For a `socks4://` or
//! `socks5://` proxy, Python resolves the target first (`loop.getaddrinfo`).
//!
//! A redirect to follow (`redirect.rs`) keeps the request's slot, its Future and its deadline, so
//! one total timeout covers every hop, as reqwest's does: the redirect's connection goes back to
//! the pool (hyper drains the unread response or closes it), then the hop's request is queued on
//! its own origin like any other, so a hop to the same origin finds that connection first.
//!
//! A streamed request (`stream`, a `Stream`) is a request whose slot stays until Python
//! closes it: its head resolves the open Future, then a pump task reads the body a few chunks
//! ahead of the reads (`stream.rs`), each read a Future of its own. Its connection is busy until
//! the body ends, so it is never idle (or reaped) mid-stream, and its deadline, if any, covers the
//! whole body. A body read to its end returns the connection to the pool; closing a stream early
//! shuts its socket down and retires it, so the server sees the hang-up.
//!
//! With `max_connections` (`limit.rs`), a request first takes one of the client's slots, or waits
//! for one outside any origin's queue (so no connection is opened for it), until its
//! `pool_timeout` (`Permits`, armed on the shared timer) or its own deadline. A slot comes back
//! when the request's slab slot is released, or a stream's body ends; whatever gives one back
//! leaves `run` to grant it to the next request waiting.
//!
//! `close()` fails every request still pending with the `RuntimeError` a request after it raises,
//! as pyreqwest's does, except a stream whose head has arrived: its body outlives the client, as
//! on pyreqwest, under its deadline, and its connection is closed (never pooled) once the body
//! ends or the stream is closed.
//!
//! With `http2=True`, a connection over TLS runs its handshake to the end before taking a request,
//! and one whose ALPN chose `h2` becomes its origin's one shared HTTP/2 connection (`h2conn.rs`):
//! every request waiting on the origin starts on it at once, and so does each new one while it is
//! open. Its requests are tasks of their own, so a timeout, a cancel or a stream closed early
//! aborts just that task (resetting its stream) instead of shutting the socket down, and a failed
//! request leaves the connection be. It is pooled as hyper-util pools one: each request it starts
//! counts as its last use, and once it expires, or the pool keeps no more, the pool lets go of it,
//! so it closes after its last request ends. Its socket is closed only once hyper has dropped it.
//! On Windows the loop's part is `lothc/_native_windows.py`'s (`io/windows.rs`).
use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::net::IpAddr;
use std::mem::ManuallyDrop;
use std::rc::Rc;
use std::sync::Arc;
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_executor::{LocalPool, LocalSpawner};
use futures_util::future::{AbortHandle, Abortable};
use futures_util::task::LocalSpawnExt;
use futures_util::FutureExt;
use http::Request;
use http::{HeaderMap, Version};
use hyper::client::conn::http1;
use pyo3::exceptions::PyRuntimeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyString, PyTuple};
use rustls::pki_types::ServerName;
use rustls::ClientConnection;

use crate::body::RequestBody;
use crate::connect::{ConnectOptions, ConnectSettings};
use crate::cookie::Cookies;
use crate::error::{error_chain, Failure};
use crate::h2conn::{self, H2Sender, Io, LocalExec, Stamped};
use crate::idle::IdlePolicy;
use crate::io::{has_input, shutdown, Carrier, Fd, LoopReady, PlainSocket, Stream, NO_FD};
use crate::limit::{checked_max_connections, Permits};
use crate::mock::{self, Call, Core, Settings};
use crate::proxy::{Proxies, Route};
use crate::redirect::{Hop, Redirect};
use crate::request::{as_h1, as_h2, connect_address, ClientConfig, DeadlineClock, OriginKey, Prepared, VerbHeaders};
use crate::response::{fetch, fetch_h2, send, Exchange, Fetched, Glue, Head, Sender};
use crate::stream::{BodyStream, Channel};
use crate::tls::{tunnel_config, TlsSettings};

/// A value usable only on the thread that created it, which is what lets `Pool` hold the
/// executor's `Rc`s and still be an ordinary (`Send + Sync`) pyclass: another thread's access is
/// a `RuntimeError`, not pyo3's panic for an `unsendable` class.
struct ThreadBound<T> {
    owner: ThreadId,
    value: ManuallyDrop<T>,
}

// SAFETY: `value` is reachable only through `get_mut`, which refuses every thread but `owner`, and
// it is dropped only on `owner` (leaked otherwise, see `Drop`), so it is never touched, moved or
// dropped by any other thread. pyo3's borrow checking of the `Pool` pyclass keeps `&mut` unique.
unsafe impl<T> Send for ThreadBound<T> {}
// SAFETY: as for `Send`: no `&T` is ever handed to a thread other than `owner`.
unsafe impl<T> Sync for ThreadBound<T> {}

impl<T> ThreadBound<T> {
    fn new(value: T) -> Self {
        Self { owner: thread::current().id(), value: ManuallyDrop::new(value) }
    }

    fn get_mut(&mut self) -> PyResult<&mut T> {
        if thread::current().id() == self.owner {
            Ok(&mut self.value)
        } else {
            Err(PyRuntimeError::new_err(
                "an async lothc client's native transport can only be used from the thread (and event \
                 loop) it was opened on",
            ))
        }
    }
}

impl<T> Drop for ThreadBound<T> {
    fn drop(&mut self) {
        if thread::current().id() == self.owner {
            // SAFETY: dropped exactly once, here, on the owning thread; `value` is never used again.
            unsafe { ManuallyDrop::drop(&mut self.value) };
        }
        // On any other thread the value is leaked: its `Rc`s must not be released elsewhere.
    }
}

/// One request's state, in the slab while it waits or runs.
struct Meta {
    /// Taken by `start`; put back if hyper hands it back unsent.
    request: Option<Request<RequestBody>>,
    /// What a redirect is followed from (`None` if they aren't): taken by `start` with the
    /// request, and put back with it, or with the hop's request.
    redirect: Option<Box<Redirect>>,
    /// Where the current request's response's cookies go, with `cookie_store=True` (the hop's,
    /// once it has one).
    cookies: Option<Cookies>,
    exchange: Exchange,
    /// What the request resolves: its `Response`, or a stream's head.
    fut: Py<PyAny>,
    origin: usize,
    timed_out: bool,
    /// The caller gave up on it: cancelled, or its stream closed.
    cancelled: bool,
    /// It holds one of `max_connections`' slots.
    permit: bool,
    /// `Some` for a streamed request; boxed, so a buffered one stays small.
    stream: Option<Box<StreamMeta>>,
    /// With `read_timeout`: when the final response's head arrived (set by its `fetch`, or for a
    /// stream by the pool), and over HTTP/2, when its body was last read (`Stamped`).
    head_at: Option<Rc<Cell<Option<Instant>>>>,
    /// How often the server refused it over HTTP/2 and it was sent again (`h2conn::resend_copy`),
    /// since it was made or last redirected.
    resent: u8,
}

impl Meta {
    /// A stream whose head has arrived, not given up on: as on pyreqwest, its body outlives the
    /// client.
    fn reads_on(&self) -> bool {
        !self.cancelled && self.stream.as_ref().is_some_and(|stream| stream.head)
    }
}

/// A streamed request's state, from `stream` until Python closes it.
struct StreamMeta {
    /// The body's chunks read ahead, shared with its pump task.
    channel: Rc<Channel>,
    /// The read waiting for the next chunk, if any.
    read: Option<Py<PyAny>>,
    /// How the body ended, until a read reports it.
    end: Option<Result<(), Failure>>,
    /// The body has ended (its end reported or not).
    done: bool,
    opened: bool,
    /// Its head has arrived, resolving the open Future.
    head: bool,
    /// The total timeout, from `open`.
    timeout: Option<Duration>,
}

/// What a streamed request's task reports, in order: its head, each chunk read ahead, its end.
/// `sender` is its HTTP/1 connection's, free again; `None` over HTTP/2.
enum StreamEvent {
    Head { slot: usize, status: u16, version: Version, headers: HeaderMap },
    /// A redirect to follow before any head: its connection is free again.
    Hop { conn: usize, slot: usize, sender: Option<Sender>, redirect: Box<Redirect>, hop: Hop },
    Arrived(usize),
    End { conn: usize, slot: usize, sender: Option<Sender>, result: Result<(), Failure> },
}

/// What became of a streamed request once its response's head arrived (`stream_response`).
enum Streamed {
    Hop(Box<Redirect>, Hop),
    /// Before its head was reported: a redirect that can't be followed.
    Failed(Failure),
    /// Its body ended, read to its end or not.
    Ended(Result<(), Failure>),
}

/// What a read is resolved with.
enum ReadOutcome {
    Chunk(Bytes),
    End,
    Failed(Failure),
}

struct Slot {
    generation: u32,
    meta: Option<Meta>,
}

/// What a deadline in the shared heap is for. Each is checked when it fires, and dropped if
/// what it was for has moved on (a slot or connection with another generation).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    /// A request's total timeout: (slot, generation).
    Total(usize, u32),
    /// A request's `read_timeout`: (slot, generation).
    Read(usize, u32),
    /// A connection's `connect_timeout`: (conn, generation).
    Connect(usize, u32),
}

/// What a request's `read_timeout` says when its deadline fires.
enum ReadCheck {
    Expired,
    /// The body was read since: not before then.
    Until(Instant),
    /// Nothing left for it to time out (a stream whose body has ended).
    Done,
}

struct Completion {
    conn: usize,
    slot: usize,
    /// Its HTTP/1 connection's, free again; `None` over HTTP/2.
    sender: Option<Sender>,
    result: Result<Fetched, Failure>,
    /// The request's redirect state, as `fetch` left it (the hop's, for a `Fetched::Hop`).
    redirect: Option<Box<Redirect>>,
}

#[derive(PartialEq)]
enum State {
    Connecting,
    /// Connected to a proxy, running its handshake.
    Handshaking,
    Ready,
    Dead,
}

struct Conn {
    origin: usize,
    fd: Fd,
    /// Bumped whenever the slot is retired, so a stale "driver finished" event is ignored.
    generation: u32,
    state: State,
    sender: Option<Sender>,
    ready: Option<LoopReady>,
    /// The slab slot of the request it is running.
    current: Option<usize>,
    /// With `read_timeout`: when its socket was last readable while hyper was waiting to read.
    last_read: Option<Instant>,
    /// `Some` once it is an HTTP/2 connection, which leaves `sender` and `current` be.
    h2: Option<Box<H2Conn>>,
}

/// An HTTP/2 connection's requests, and its sender while the pool keeps it.
struct H2Conn {
    /// Cloned for each request it starts; `None` once the pool has let go of it (expired, one more
    /// than it keeps, or closed by the server), which leaves its requests to finish, then hyper to
    /// close it.
    sender: Option<H2Sender>,
    /// (slot, what aborts its task) for each request running on it.
    streams: Vec<(usize, AbortHandle)>,
    /// When it last started a request: hyper-util's `idle_at` for a shared connection.
    idle_at: Instant,
}

struct Origin {
    key: OriginKey,
    /// Where its connections connect: the origin, or its proxy.
    host: String,
    port: u16,
    /// Direct, or through which proxy; fixed for the client's life, as the matcher is.
    route: Route,
    /// The target host a `socks4://` or `socks5://` proxy wants resolved first.
    resolve: Option<String>,
    /// `resolve=`'s addresses for `host`, which Python then doesn't look up.
    addresses: Option<Vec<String>>,
    /// `resolve=`'s address for that proxy's target, which then isn't looked up.
    socks_address: Option<IpAddr>,
    /// `Some` when requests go over TLS (`Route::tls_name`): what the certificate is checked
    /// against, or why it can't be.
    server_name: Option<Result<ServerName<'static>, String>>,
    /// (conn, when it went idle), oldest first; checkout takes from the end.
    idle: Vec<(usize, Instant)>,
    /// Slab slots waiting for a connection.
    waiting: VecDeque<usize>,
    connecting: usize,
    /// Its shared HTTP/2 connection, while the pool keeps one.
    h2: Option<usize>,
}

/// The asyncio loop's methods and Python's connection callbacks.
struct LoopGlue {
    create_future: Py<PyAny>,
    call_later: Py<PyAny>,
    add_reader: Py<PyAny>,
    remove_reader: Py<PyAny>,
    add_writer: Py<PyAny>,
    remove_writer: Py<PyAny>,
    spawn_connect: Py<PyAny>,
    close_conn: Py<PyAny>,
    /// The pool's own bound `on_deadline`/`on_writable`/`on_readable`, handed back once by
    /// `set_callbacks`.
    on_deadline: Option<Py<PyAny>>,
    on_writable: Option<Py<PyAny>>,
    on_readable: Option<Py<PyAny>>,
}

struct PoolState {
    exec: LocalPool,
    spawner: LocalSpawner,
    config: ClientConfig,
    connect: Arc<ConnectSettings>,
    tls: TlsSettings,
    tls_config: Option<Arc<rustls::ClientConfig>>,
    /// `tls_config` for the TLS to an `https://` proxy that carries a tunnel (`tunnel_config`).
    tunnel_tls_config: Option<Arc<rustls::ClientConfig>>,
    idle_policy: IdlePolicy,
    /// When the idle reaper next runs; `None` while it isn't running (no idle connections).
    reap_at: Option<Instant>,
    /// `max_connections`' slots, and the requests waiting for one; `None` without it.
    permits: Option<Permits>,
    origins: Vec<Origin>,
    conns: Vec<Conn>,
    slots: Vec<Slot>,
    free: Vec<usize>,
    /// Every deadline; stale entries are skipped when they surface.
    deadlines: BinaryHeap<Reverse<(Instant, Timer)>>,
    /// The one armed timer: when it fires, and its handle.
    armed: Option<(Instant, Py<PyAny>)>,
    done: Rc<Cell<Vec<Completion>>>,
    /// Connections whose hyper driver finished: (conn, generation).
    closed: Rc<Cell<Vec<(usize, u32)>>>,
    /// Connections whose proxy handshake finished.
    handshaken: Rc<Cell<Vec<Handshaken>>>,
    /// Connections whose send is blocked and want `loop.add_writer`.
    writers: Rc<Cell<Vec<usize>>>,
    /// Paused connections a read is waiting on again, which want `loop.add_reader` back.
    readers: Rc<Cell<Vec<usize>>>,
    /// What streamed requests' tasks reported.
    stream_events: Rc<Cell<Vec<StreamEvent>>>,
    event_loop: LoopGlue,
    glue: Glue,
    clock: DeadlineClock,
    /// Set by `close`: nothing new is sent, and only streams that read on (`Meta::reads_on`)
    /// still have a connection, closed once their body ends.
    is_closed: bool,
}

/// A finished handshake: (conn, generation, what hyper talks through next or the connection
/// error's message).
type Handshaken = (usize, u32, Result<Handshake, String>);

enum Handshake {
    /// A proxy's: the socket, or the TLS session to an `https://` proxy carrying a tunnel.
    Proxy(Carrier<LoopReady>),
    /// TLS's, for an `http2=True` client, whose ALPN says which protocol the stream speaks.
    Tls(Stream<LoopReady>),
}

fn push<T>(cell: &Cell<Vec<T>>, item: T) {
    let mut items = cell.take();
    items.push(item);
    cell.set(items);
}

fn stream_misused(what: &str) -> PyErr {
    PyRuntimeError::new_err(format!("internal error: {what}"))
}

/// A streamed request's response, its head in `parts`: its cookies stored, then a redirect to
/// follow, else its head reported and its body read into `channel` as it arrives.
async fn stream_response<B: hyper::body::Body<Data = Bytes, Error = hyper::Error> + Unpin>(
    parts: &mut http::response::Parts,
    body: B,
    redirect: Option<Box<Redirect>>,
    cookies: Option<Cookies>,
    channel: &Channel,
    events: &Rc<Cell<Vec<StreamEvent>>>,
    slot: usize,
) -> Streamed {
    if let Some(cookies) = &cookies {
        cookies.store(&parts.headers);
    }
    if let Some(mut state) = redirect {
        match state.next(parts.status.as_u16(), &parts.headers) {
            Ok(None) => {}
            Ok(Some(hop)) => return Streamed::Hop(state, hop),
            Err(failure) => return Streamed::Failed(failure),
        }
    }
    let mut body = BodyStream::new(&mut parts.headers, body);
    let headers = std::mem::take(&mut parts.headers);
    push(events, StreamEvent::Head { slot, status: parts.status.as_u16(), version: parts.version, headers });
    let result = channel.pump(&mut body, || push(events, StreamEvent::Arrived(slot))).await;
    Streamed::Ended(result)
}

/// Whether `timer` still has something to time out: its slot or connection is the same one.
fn timer_live(slots: &[Slot], conns: &[Conn], timer: Timer) -> bool {
    match timer {
        Timer::Total(slot, generation) | Timer::Read(slot, generation) => {
            slots.get(slot).is_some_and(|entry| entry.generation == generation && entry.meta.is_some())
        }
        Timer::Connect(conn, generation) => conns.get(conn).is_some_and(|c| c.generation == generation && c.state != State::Dead),
    }
}

impl PoolState {
    fn alloc(&mut self, meta: Meta) -> (usize, u32) {
        let slot = match self.free.pop() {
            Some(slot) => slot,
            None => {
                self.slots.push(Slot { generation: 0, meta: None });
                self.slots.len() - 1
            }
        };
        let entry = &mut self.slots[slot];
        entry.meta = Some(meta);
        (slot, entry.generation)
    }

    /// Free `slot`, giving back the request's `max_connections` slot if it holds one (`run`
    /// grants it to the next request waiting).
    fn release(&mut self, slot: usize) -> Option<Meta> {
        let entry = self.slots.get_mut(slot)?;
        let meta = entry.meta.take()?;
        entry.generation = entry.generation.wrapping_add(1);
        self.free.push(slot);
        if meta.permit {
            self.give_back_permit();
        }
        Some(meta)
    }

    fn give_back_permit(&mut self) {
        if let Some(permits) = self.permits.as_mut() {
            permits.give_back();
        }
    }

    /// Arm a request's read deadline, `read_timeout` from `now`, when it starts: a wait for a
    /// `max_connections` slot isn't reading.
    fn arm_read(&mut self, py: Python<'_>, slot: usize, generation: u32, now: Instant) -> PyResult<()> {
        if let Some(head_by) = self.connect.read_timeout.and_then(|timeout| self.clock.deadline(now, timeout)) {
            self.deadlines.push(Reverse((head_by, Timer::Read(slot, generation))));
            self.arm(py, head_by)?;
        }
        Ok(())
    }

    /// Start the requests waiting for a `max_connections` slot, oldest first, while slots are
    /// free: whether any was.
    fn grant_permits(&mut self, py: Python<'_>) -> PyResult<bool> {
        if self.is_closed {
            return Ok(false);
        }
        let mut granted = false;
        while let Some((slot, generation)) = self.permits.as_mut().and_then(Permits::grant) {
            let Some(meta) = self.slots.get_mut(slot).filter(|entry| entry.generation == generation).and_then(|entry| entry.meta.as_mut()) else {
                // Not waiting any more (it can't happen: whatever ends a waiting request takes
                // it out of the queue); the slot goes back.
                self.give_back_permit();
                continue;
            };
            meta.permit = true;
            let origin = meta.origin;
            let now = Instant::now();
            self.arm_read(py, slot, generation, now)?;
            self.place(py, slot, origin, now)?;
            granted = true;
        }
        Ok(granted)
    }

    /// After a request that may have held a `max_connections` slot was given up outside `run`:
    /// `run`, which grants the slot to the next request waiting.
    fn regrant(&mut self, py: Python<'_>) -> PyResult<()> {
        if self.permits.is_some() {
            self.run(py)
        } else {
            Ok(())
        }
    }

    fn is_live(&self, slot: usize, generation: u32) -> bool {
        self.slots.get(slot).is_some_and(|entry| entry.generation == generation && entry.meta.is_some())
    }

    fn meta(&mut self, slot: usize) -> Option<&mut Meta> {
        self.slots.get_mut(slot)?.meta.as_mut()
    }

    /// `url`'s origin, created with `route` the first time. An origin's route never changes (the
    /// matcher is fixed), so its pool only ever holds connections made the same way.
    fn origin_for(&mut self, url: &url::Url, route: Route) -> usize {
        if let Some(index) = self.origins.iter().position(|origin| origin.key.matches(url)) {
            return index;
        }
        let key = OriginKey::of(url);
        let (host, port) = route.connect_address(connect_address(url));
        let server_name = route.tls_name(url);
        let addresses = self.connect.override_for(&host).map(|ips| ips.iter().map(ToString::to_string).collect());
        let resolve = route.resolve_locally(&key.host);
        let socks_address = resolve.as_deref().and_then(|target| self.connect.socks_override(target));
        let resolve = resolve.filter(|_| socks_address.is_none());
        self.origins.push(Origin {
            key,
            host,
            port,
            route,
            resolve,
            addresses,
            socks_address,
            server_name,
            idle: Vec::new(),
            waiting: VecDeque::new(),
            connecting: 0,
            h2: None,
        });
        self.origins.len() - 1
    }

    /// Run `slot`'s request on idle connection `conn`.
    fn start(&mut self, conn: usize, slot: usize) -> PyResult<()> {
        let Some(mut sender) = self.conns[conn].sender.take() else {
            return Err(PyRuntimeError::new_err("internal error: an idle connection had no sender"));
        };
        let http2 = self.config.http2;
        let Some(meta) = self.meta(slot) else {
            return Err(PyRuntimeError::new_err("internal error: a queued request was already started"));
        };
        let Some(mut request) = meta.request.take() else {
            return Err(PyRuntimeError::new_err("internal error: a queued request was already started"));
        };
        if http2 {
            as_h1(&mut request);
        }
        let mut redirect = meta.redirect.take();
        let cookies = meta.cookies.clone();
        let channel = meta.stream.as_ref().map(|stream| stream.channel.clone());
        let head = meta.head_at.clone();
        self.conns[conn].current = Some(slot);
        let done = self.done.clone();
        let Some(channel) = channel else {
            return self
                .spawner
                .spawn_local(async move {
                    let result = fetch(&mut sender, request, redirect.as_deref_mut(), cookies.as_ref(), head.as_deref()).await;
                    push(&done, Completion { conn, slot, sender: Some(sender), result, redirect });
                })
                .map_err(|e| PyRuntimeError::new_err(e.to_string()));
        };
        let events = self.stream_events.clone();
        self.spawner
            .spawn_local(async move {
                let response = match send(&mut sender, request).await {
                    Ok(response) => response,
                    // Before the head: a failure like any request's (re-queued if unsent).
                    Err(failure) => return push(&done, Completion { conn, slot, sender: Some(sender), result: Err(failure), redirect }),
                };
                let (mut parts, incoming) = response.into_parts();
                let streamed = stream_response(&mut parts, incoming, redirect, cookies, &channel, &events, slot).await;
                let sender = Some(sender);
                match streamed {
                    Streamed::Hop(redirect, hop) => push(&events, StreamEvent::Hop { conn, slot, sender, redirect, hop }),
                    Streamed::Failed(failure) => push(&done, Completion { conn, slot, sender, result: Err(failure), redirect: None }),
                    Streamed::Ended(result) => push(&events, StreamEvent::End { conn, slot, sender, result }),
                }
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    /// Run `slot`'s request on HTTP/2 connection `conn`, as a task the pool can abort.
    fn start_h2(&mut self, conn: usize, slot: usize) -> PyResult<()> {
        let Some(sender) = self.conns[conn].h2.as_ref().and_then(|h2| h2.sender.clone()) else {
            return Err(PyRuntimeError::new_err("internal error: an HTTP/2 connection had no sender"));
        };
        let Some(meta) = self.meta(slot) else {
            return Err(PyRuntimeError::new_err("internal error: a queued request was already started"));
        };
        let Some(mut request) = meta.request.take() else {
            return Err(PyRuntimeError::new_err("internal error: a queued request was already started"));
        };
        as_h2(&mut request);
        let resend = h2conn::resend_copy(&request, meta.resent);
        let mut redirect = meta.redirect.take();
        let cookies = meta.cookies.clone();
        let channel = meta.stream.as_ref().map(|stream| stream.channel.clone());
        let head = meta.head_at.clone();
        let done = self.done.clone();
        let (abort, registration) = AbortHandle::new_pair();
        let spawned = match channel {
            None => self.spawner.spawn_local(
                Abortable::new(
                    async move {
                        let result = fetch_h2(sender, request, resend, redirect.as_deref_mut(), cookies.as_ref(), head).await;
                        push(&done, Completion { conn, slot, sender: None, result, redirect });
                    },
                    registration,
                )
                .map(drop),
            ),
            Some(channel) => {
                let events = self.stream_events.clone();
                self.spawner.spawn_local(
                    Abortable::new(
                        async move {
                            let response = match h2conn::send(sender, request, resend).await {
                                Ok(response) => response,
                                Err(failure) => return push(&done, Completion { conn, slot, sender: None, result: Err(failure), redirect }),
                            };
                            let (mut parts, body) = response.into_parts();
                            let body = Stamped { body, at: head };
                            match stream_response(&mut parts, body, redirect, cookies, &channel, &events, slot).await {
                                Streamed::Hop(redirect, hop) => push(&events, StreamEvent::Hop { conn, slot, sender: None, redirect, hop }),
                                Streamed::Failed(failure) => push(&done, Completion { conn, slot, sender: None, result: Err(failure), redirect: None }),
                                Streamed::Ended(result) => push(&events, StreamEvent::End { conn, slot, sender: None, result }),
                            }
                        },
                        registration,
                    )
                    .map(drop),
                )
            }
        };
        spawned.map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        if let Some(h2) = self.conns[conn].h2.as_mut() {
            h2.streams.push((slot, abort));
        }
        Ok(())
    }

    /// Whether HTTP/2 connection `conn` can take another request at `now`, which then counts as
    /// its last use; one that can't is let go (hyper-util's checkout of a shared connection).
    fn h2_checkout(&mut self, conn: usize, now: Instant) -> bool {
        let policy = &self.idle_policy;
        let open = self.conns[conn].h2.as_mut().filter(|h2| h2.sender.as_ref().is_some_and(|sender| !sender.is_closed()) && !policy.expired(h2.idle_at, now));
        match open {
            Some(h2) => {
                h2.idle_at = now;
                true
            }
            None => {
                self.h2_close(conn);
                false
            }
        }
    }

    /// Let go of HTTP/2 connection `conn`: no new request starts on it, and once its last one
    /// ends hyper closes it (GOAWAY), then drops its socket, which `closed` reports.
    fn h2_close(&mut self, conn: usize) {
        let c = &mut self.conns[conn];
        if let Some(h2) = c.h2.as_mut() {
            h2.sender = None;
        }
        let origin = &mut self.origins[c.origin];
        if origin.h2 == Some(conn) {
            origin.h2 = None;
        }
    }

    /// `slot`'s request on HTTP/2 connection `conn` is over: it leaves the connection's list.
    fn h2_forget(&mut self, conn: usize, slot: usize) -> Option<AbortHandle> {
        let streams = &mut self.conns.get_mut(conn)?.h2.as_mut()?.streams;
        let at = streams.iter().position(|(running, _)| *running == slot)?;
        Some(streams.swap_remove(at).1)
    }

    /// Abort `slot`'s request's task on HTTP/2 connection `conn`, which resets its stream once the
    /// executor next runs; the task reports nothing more.
    fn h2_abort(&mut self, conn: usize, slot: usize) {
        if let Some(abort) = self.h2_forget(conn, slot) {
            abort.abort();
        }
    }

    /// Start `slot`'s request on an idle connection to `origin` (`true`), or queue it for one.
    fn place(&mut self, py: Python<'_>, slot: usize, origin: usize, now: Instant) -> PyResult<bool> {
        if let Some(conn) = self.origins[origin].h2 {
            if self.h2_checkout(conn, now) {
                self.start_h2(conn, slot)?;
                return Ok(true);
            }
        }
        match self.checkout(py, origin, now)? {
            Some(conn) => {
                self.start(conn, slot)?;
                Ok(true)
            }
            None => {
                self.origins[origin].waiting.push_back(slot);
                self.ensure_connections(py, origin)?;
                Ok(false)
            }
        }
    }

    /// `place` a new request, once it has a `max_connections` slot (it waits for one otherwise);
    /// with a `deadline`, the shared timer covers it, waiting included, and its read deadline
    /// (`read_timeout` from when it has its slot) too.
    fn enqueue(&mut self, py: Python<'_>, slot: usize, generation: u32, origin: usize, now: Instant, deadline: Option<Instant>) -> PyResult<()> {
        if let Some(deadline) = deadline {
            self.deadlines.push(Reverse((deadline, Timer::Total(slot, generation))));
            self.arm(py, deadline)?;
        }
        let clock = self.clock;
        if let Some(permits) = self.permits.as_mut() {
            if let Err(until) = permits.take(slot, generation, now, clock) {
                return match until {
                    Some(until) => self.arm(py, until),
                    None => Ok(()),
                };
            }
            if let Some(meta) = self.meta(slot) {
                meta.permit = true;
            }
        }
        self.arm_read(py, slot, generation, now)?;
        if self.place(py, slot, origin, now)? {
            self.run(py)
        } else {
            Ok(())
        }
    }

    /// Open connections until every request waiting on `origin` has one coming.
    fn ensure_connections(&mut self, py: Python<'_>, origin: usize) -> PyResult<()> {
        while self.origins[origin].waiting.len() > self.origins[origin].connecting {
            let conn = match self.conns.iter().position(|c| c.state == State::Dead) {
                Some(conn) => conn,
                None => {
                    self.conns.push(Conn {
                        origin,
                        fd: NO_FD,
                        generation: 0,
                        state: State::Dead,
                        sender: None,
                        ready: None,
                        current: None,
                        last_read: None,
                        h2: None,
                    });
                    self.conns.len() - 1
                }
            };
            let c = &mut self.conns[conn];
            c.origin = origin;
            c.state = State::Connecting;
            c.last_read = None;
            let generation = c.generation;
            let o = &mut self.origins[origin];
            o.connecting += 1;
            let addresses = o.addresses.clone();
            self.event_loop.spawn_connect.call1(py, (conn, o.host.as_str(), o.port, o.resolve.as_deref(), addresses))?;
            if let Some(at) = self.connect.connect_timeout.and_then(|timeout| self.clock.deadline(Instant::now(), timeout)) {
                self.deadlines.push(Reverse((at, Timer::Connect(conn, generation))));
                self.arm(py, at)?;
            }
        }
        Ok(())
    }

    /// Take a connection out of service; Python unregisters and closes its socket.
    fn drop_connection(&mut self, py: Python<'_>, conn: usize) -> PyResult<usize> {
        let c = &mut self.conns[conn];
        let origin = c.origin;
        c.state = State::Dead;
        c.sender = None;
        c.ready = None;
        c.current = None;
        c.h2 = None;
        c.fd = NO_FD;
        c.generation = c.generation.wrapping_add(1);
        let o = &mut self.origins[origin];
        o.idle.retain(|(i, _)| *i != conn);
        if o.h2 == Some(conn) {
            o.h2 = None;
        }
        self.event_loop.close_conn.call1(py, (conn,))?;
        Ok(origin)
    }

    /// `drop_connection`, then replace it if requests are waiting for one.
    fn retire(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        let origin = self.drop_connection(py, conn)?;
        self.ensure_connections(py, origin)
    }

    /// Close a healthy connection on purpose (expired, or one more than the pool keeps). Its
    /// sender goes first and hyper's driver runs to its end while the socket is still open, so it
    /// shuts the connection down (TLS's close_notify included) as reqwest's would; only then is
    /// the descriptor closed, so the driver can't touch a number a new socket has reused.
    fn expire(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        if self.conns[conn].h2.is_some() {
            self.h2_close(conn);
            return Ok(());
        }
        self.conns[conn].sender = None;
        self.exec.run_until_stalled();
        self.retire(py, conn)
    }

    /// Start the idle reaper, if it isn't running, from `now`.
    fn start_reaper(&mut self, py: Python<'_>, now: Instant) -> PyResult<()> {
        if self.reap_at.is_none() {
            if let Some(at) = self.idle_policy.next_reap(now) {
                self.reap_at = Some(at);
                self.arm(py, at)?;
            }
        }
        Ok(())
    }

    /// Pool a free connection, or close it if its origin already holds as many idle ones as
    /// allowed (the ones already idle stay, as in hyper-util). Pooling starts the reaper if it
    /// isn't running.
    fn park(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        let origin = self.conns[conn].origin;
        if !self.idle_policy.has_room(self.origins[origin].idle.len()) {
            return self.expire(py, conn);
        }
        let now = Instant::now();
        self.origins[origin].idle.push((conn, now));
        self.start_reaper(py, now)
    }

    /// A free connection: give it the next request waiting on its origin, else pool it.
    fn dispatch(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        let origin = self.conns[conn].origin;
        match self.origins[origin].waiting.pop_front() {
            Some(next) => self.start(conn, next),
            None => self.park(py, conn),
        }
    }

    /// Whether free connection `conn` can take another request. The loop reports a server's
    /// close only once it next polls, which may be after the coroutine reusing the connection
    /// has sent on it (always, for a stream whose end was read ahead), so look first, as the
    /// sync pool does: anything to read goes to hyper's driver, which ends on EOF.
    fn still_open(&mut self, conn: usize) -> bool {
        let c = &self.conns[conn];
        if has_input(c.fd) {
            if let Some(waker) = c.ready.as_ref().and_then(LoopReady::set_readable) {
                waker.wake();
            }
            self.exec.run_until_stalled();
        }
        self.conns[conn].sender.as_ref().is_some_and(|sender| !sender.is_closed())
    }

    /// The most recently idled connection to `origin` still fresh at `now` and open, closing the
    /// expired and closed ones it passes (hyper-util's checkout).
    fn checkout(&mut self, py: Python<'_>, origin: usize, now: Instant) -> PyResult<Option<usize>> {
        while let Some((conn, idle_at)) = self.origins[origin].idle.pop() {
            if self.idle_policy.expired(idle_at, now) {
                self.expire(py, conn)?;
            } else if self.still_open(conn) {
                return Ok(Some(conn));
            } else {
                self.retire(py, conn)?;
            }
        }
        Ok(None)
    }

    /// The reaper's turn: close every expired idle connection, then run again an interval from
    /// now while any are left idle.
    fn reap(&mut self, py: Python<'_>, now: Instant) -> PyResult<()> {
        let policy = &self.idle_policy;
        let expired: Vec<usize> = self
            .origins
            .iter()
            .flat_map(|o| o.idle.iter().filter(|(_, idle_at)| policy.expired(*idle_at, now)).map(|(conn, _)| *conn))
            .collect();
        for conn in expired {
            self.expire(py, conn)?;
        }
        let conns = &self.conns;
        let expired_h2: Vec<usize> = self
            .origins
            .iter()
            .filter_map(|o| o.h2)
            .filter(|&conn| conns[conn].h2.as_ref().is_some_and(|h2| self.idle_policy.expired(h2.idle_at, now)))
            .collect();
        for conn in expired_h2 {
            self.h2_close(conn);
        }
        let any_idle = self.origins.iter().any(|o| !o.idle.is_empty() || o.h2.is_some());
        self.reap_at = if any_idle { self.idle_policy.next_reap(now) } else { None };
        Ok(())
    }

    /// Make sure the one timer fires no later than `deadline`.
    fn arm(&mut self, py: Python<'_>, deadline: Instant) -> PyResult<()> {
        if let Some((at, handle)) = &self.armed {
            if *at <= deadline {
                return Ok(());
            }
            handle.bind(py).call_method0(intern!(py, "cancel"))?;
        }
        let Some(callback) = &self.event_loop.on_deadline else { return Ok(()) };
        let delay = deadline.saturating_duration_since(Instant::now()).as_secs_f64();
        let handle = self.event_loop.call_later.call1(py, (delay, callback.clone_ref(py)))?;
        self.armed = Some((deadline, handle));
        Ok(())
    }

    /// Drop heap entries for requests that already finished (keeps the heap near live size).
    fn prune_deadlines(&mut self) {
        while let Some(Reverse((_, timer))) = self.deadlines.peek() {
            if timer_live(&self.slots, &self.conns, *timer) {
                break;
            }
            self.deadlines.pop();
        }
        let live = self.slots.len() - self.free.len();
        if self.deadlines.len() > 4 * live + 64 {
            let (slots, conns) = (&self.slots, &self.conns);
            self.deadlines.retain(|Reverse((_, timer))| timer_live(slots, conns, *timer));
        }
    }

    fn deliver(&self, py: Python<'_>, meta: &Meta, result: Result<Head, Failure>) -> PyResult<()> {
        let outcome = if meta.cancelled {
            Ok(py.None().into_bound(py))
        } else {
            self.glue.outcome(py, &meta.exchange, result)
        };
        Glue::settle(py, &meta.fut, outcome)
    }

    /// Fail the oldest request waiting on `origin`, if a connection it was counting on failed
    /// (reqwest fails the request whose connect failed).
    fn fail_waiting(&mut self, py: Python<'_>, origin: usize, failure: Failure) -> PyResult<()> {
        let o = &mut self.origins[origin];
        let slot = if o.waiting.len() > o.connecting { o.waiting.pop_front() } else { None };
        if let Some(meta) = slot.and_then(|slot| self.release(slot)) {
            Glue::settle(py, &meta.fut, Err(self.glue.failure(py, failure)))?;
        }
        Ok(())
    }

    /// Ask the loop to watch every socket whose send is blocked.
    fn register_writers(&mut self, py: Python<'_>) -> PyResult<()> {
        let writers = self.writers.take();
        if writers.is_empty() {
            return Ok(());
        }
        let Some(callback) = &self.event_loop.on_writable else { return Ok(()) };
        for conn in writers {
            if let Some(c) = self.conns.get(conn).filter(|c| matches!(c.state, State::Ready | State::Handshaking)) {
                #[cfg(unix)]
                let args = (c.fd, callback.clone_ref(py), conn);
                // What its blocked send wrote behind, for `sock_sendall` (`io/windows.rs`).
                #[cfg(windows)]
                let behind = c.ready.as_ref().map(LoopReady::take_behind).unwrap_or_default();
                #[cfg(windows)]
                let args = (c.fd, callback.clone_ref(py), conn, PyBytes::new(py, &behind));
                self.event_loop.add_writer.call1(py, args)?;
            }
        }
        Ok(())
    }

    /// Watch again every paused socket a read is now waiting on (see `LoopReady`).
    fn register_readers(&mut self, py: Python<'_>) -> PyResult<()> {
        let readers = self.readers.take();
        if readers.is_empty() {
            return Ok(());
        }
        let Some(callback) = &self.event_loop.on_readable else { return Ok(()) };
        for conn in readers {
            if let Some(c) = self.conns.get(conn).filter(|c| matches!(c.state, State::Ready | State::Handshaking)) {
                self.event_loop.add_reader.call1(py, (c.fd, callback.clone_ref(py), conn))?;
            }
        }
        Ok(())
    }

    /// Settle `slot`'s waiting read, if there is one and something to give it: the next chunk,
    /// else the end of the body.
    fn stream_progress(&mut self, py: Python<'_>, slot: usize) -> PyResult<()> {
        let Some(meta) = self.meta(slot) else { return Ok(()) };
        let timed_out = meta.timed_out;
        let Some(stream) = meta.stream.as_mut() else { return Ok(()) };
        if stream.read.is_none() {
            return Ok(());
        }
        let outcome = match stream.channel.pop() {
            Some(chunk) => ReadOutcome::Chunk(chunk),
            None => match stream.end.take() {
                // A deadline ends the body by shutting its socket down, which reads as a clean
                // end for a body delimited by the connection closing.
                Some(_) if timed_out => ReadOutcome::Failed(Failure::Timeout),
                Some(Ok(())) => ReadOutcome::End,
                Some(Err(failure)) => ReadOutcome::Failed(failure),
                None if stream.done => ReadOutcome::End,
                None => return Ok(()),
            },
        };
        let Some(read) = stream.read.take() else { return Ok(()) };
        let outcome = match outcome {
            ReadOutcome::Chunk(chunk) => Ok(PyBytes::new(py, &chunk).into_any()),
            ReadOutcome::End => Ok(py.None().into_bound(py)),
            ReadOutcome::Failed(failure) => Err(self.glue.failure(py, failure)),
        };
        Glue::settle(py, &read, outcome)
    }

    /// A streamed request's head arrived: resolve its open Future.
    fn stream_head(&mut self, py: Python<'_>, slot: usize, status: u16, version: Version, headers: HeaderMap) -> PyResult<()> {
        let Some(meta) = self.meta(slot).filter(|meta| !meta.cancelled) else { return Ok(()) };
        if let Some(stream) = meta.stream.as_mut() {
            stream.head = true;
        }
        if let Some(head) = &meta.head_at {
            head.set(Some(Instant::now()));
        }
        let fut = meta.fut.clone_ref(py);
        let outcome = self.glue.stream_head(py, status, version, headers).map(Bound::into_any);
        Glue::settle(py, &fut, outcome)
    }

    /// Hand a free connection on: to the next request waiting on its origin, else the pool (or
    /// close it, when the pool keeps none or has closed).
    fn release_connection(&mut self, py: Python<'_>, conn: usize, sender: Sender) -> PyResult<()> {
        self.conns[conn].sender = Some(sender);
        if !self.idle_policy.pools() || self.is_closed {
            return self.expire(py, conn);
        }
        // A request waiting takes it right away, so it is looked at now, as checkout looks at
        // an idle one.
        let waiting = !self.origins[self.conns[conn].origin].waiting.is_empty();
        if waiting && !self.still_open(conn) {
            return self.retire(py, conn);
        }
        self.dispatch(py, conn)
    }

    /// hyper handed `slot`'s request back unsent (`conn` was already closing): it goes to the
    /// front of its origin's queue again, unless it timed out or was given up on meanwhile.
    fn requeue(&mut self, py: Python<'_>, conn: usize, slot: usize, sender: Sender, request: Request<RequestBody>, redirect: Option<Box<Redirect>>) -> PyResult<()> {
        let origin = self.conns[conn].origin;
        match self.meta(slot) {
            Some(meta) if !meta.timed_out && !meta.cancelled => {
                meta.request = Some(request);
                meta.redirect = redirect;
                self.origins[origin].waiting.push_front(slot);
            }
            _ => {
                if let Some(meta) = self.release(slot) {
                    let result = if meta.timed_out { Err(Failure::Timeout) } else { Err(Failure::Unsent(Box::new(request))) };
                    self.deliver(py, &meta, result)?;
                }
            }
        }
        drop(sender);
        self.retire(py, conn)
    }

    /// Whether `slot`'s request timed out or was given up on while its redirect came back: it
    /// ends there, instead of following it.
    fn abandoned(&mut self, py: Python<'_>, slot: usize) -> PyResult<bool> {
        if !self.meta(slot).is_none_or(|meta| meta.timed_out || meta.cancelled) {
            return Ok(false);
        }
        if let Some(meta) = self.release(slot) {
            self.deliver(py, &meta, Err(Failure::Timeout))?;
        }
        Ok(true)
    }

    /// `slot`'s request got a redirect to follow on `conn`: the connection is free again, and the
    /// hop's request queues on its own origin, keeping the slot, its Future and its deadline. A
    /// request that timed out or was given up on meanwhile ends there instead.
    fn hop(&mut self, py: Python<'_>, conn: usize, slot: usize, sender: Sender, redirect: Box<Redirect>, hop: Hop) -> PyResult<()> {
        if self.abandoned(py, slot)? {
            drop(sender);
            return self.retire(py, conn);
        }
        self.release_connection(py, conn, sender)?;
        self.follow(py, slot, redirect, hop)
    }

    /// The hop's request queues on its own origin (see `hop`).
    fn follow(&mut self, py: Python<'_>, slot: usize, redirect: Box<Redirect>, hop: Hop) -> PyResult<()> {
        let prepared = match self.config.hop(py, &self.glue, &redirect, hop) {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(meta) = self.release(slot) {
                    Glue::settle(py, &meta.fut, Err(error))?;
                }
                return Ok(());
            }
        };
        let origin = self.origin_for(&prepared.url, prepared.route);
        let Some(meta) = self.meta(slot) else { return Ok(()) };
        meta.request = Some(prepared.request);
        meta.redirect = Some(redirect);
        meta.cookies = prepared.cookies;
        meta.origin = origin;
        meta.resent = 0;
        self.place(py, slot, origin, Instant::now()).map(drop)
    }

    /// `slot`'s request is to go out again (`request`): hyper handed it back unsent from an HTTP/2
    /// connection, or the server refused it (`refused`, which counts towards the two resends
    /// reqwest allows). Placed afresh, unless it timed out or was given up on meanwhile.
    fn resend(&mut self, py: Python<'_>, slot: usize, request: Request<RequestBody>, redirect: Option<Box<Redirect>>, refused: bool) -> PyResult<()> {
        match self.meta(slot) {
            Some(meta) if !meta.timed_out && !meta.cancelled => {
                meta.request = Some(request);
                meta.redirect = redirect;
                meta.resent += u8::from(refused);
                let origin = meta.origin;
                self.place(py, slot, origin, Instant::now()).map(drop)
            }
            _ => {
                if let Some(meta) = self.release(slot) {
                    let result = if meta.timed_out { Err(Failure::Timeout) } else { Err(Failure::Unsent(Box::new(request))) };
                    self.deliver(py, &meta, result)?;
                }
                Ok(())
            }
        }
    }

    /// `slot`'s request on HTTP/2 connection `conn` finished: its response or failure goes to its
    /// caller, or it follows a redirect or goes out again. The connection stays, whatever failed.
    fn h2_finished(&mut self, py: Python<'_>, conn: usize, slot: usize, result: Result<Fetched, Failure>, redirect: Option<Box<Redirect>>) -> PyResult<()> {
        self.h2_forget(conn, slot);
        let result = match (result, redirect) {
            (Ok(Fetched::Hop(hop)), Some(redirect)) => {
                if self.abandoned(py, slot)? {
                    return Ok(());
                }
                return self.follow(py, slot, redirect, hop);
            }
            (Err(Failure::Unsent(request)), redirect) => {
                // Its connection has stopped taking requests.
                self.h2_close(conn);
                return self.resend(py, slot, *request, redirect, false);
            }
            (Err(Failure::Refused { request, goaway }), redirect) => {
                if goaway {
                    self.h2_close(conn);
                }
                return self.resend(py, slot, *request, redirect, true);
            }
            (Ok(Fetched::Head(head)), _) => Ok(head),
            (Ok(Fetched::Hop(_)), None) => Err(Failure::Transport("internal error: a redirect lost its state".to_owned())),
            (Err(failure), _) => Err(failure),
        };
        let Some(meta) = self.release(slot) else { return Ok(()) };
        let result = if meta.timed_out { Err(Failure::Timeout) } else { result };
        self.deliver(py, &meta, result)
    }

    /// A streamed request's body ended: its connection goes back to the pool if it's still good
    /// (an HTTP/2 one, `sender` `None`, just stays), and the slot goes once Python has closed the
    /// stream.
    fn stream_end(&mut self, py: Python<'_>, conn: usize, slot: usize, sender: Option<Sender>, result: Result<(), Failure>) -> PyResult<()> {
        let Some(c) = self.conns.get_mut(conn) else { return Ok(()) };
        if sender.is_some() {
            c.current = None;
        } else {
            self.h2_forget(conn, slot);
        }
        let (healthy, closed, permit) = match self.meta(slot) {
            Some(meta) => {
                let healthy = result.is_ok() && !meta.timed_out && !meta.cancelled;
                let closed = meta.cancelled;
                if let Some(stream) = meta.stream.as_mut() {
                    stream.end = Some(result);
                    stream.done = true;
                }
                // Its body has been read: the request is done with its `max_connections` slot,
                // though Python has yet to close the stream.
                (healthy, closed, std::mem::take(&mut meta.permit))
            }
            None => (false, false, false),
        };
        if permit {
            self.give_back_permit();
        }
        if closed {
            self.release(slot);
        } else {
            self.stream_progress(py, slot)?;
        }
        let Some(sender) = sender else { return Ok(()) };
        if !healthy {
            drop(sender);
            return self.retire(py, conn);
        }
        self.release_connection(py, conn, sender)
    }

    /// Poll until stalled, resolve what finished, hand freed connections to waiters; repeat.
    fn run(&mut self, py: Python<'_>) -> PyResult<()> {
        loop {
            self.exec.run_until_stalled();
            self.register_writers(py)?;
            self.register_readers(py)?;
            let closed = self.closed.take();
            let finished = self.done.take();
            let handshaken = self.handshaken.take();
            let stream_events = self.stream_events.take();
            if closed.is_empty() && finished.is_empty() && handshaken.is_empty() && stream_events.is_empty() {
                // Slots given back by what ran start the requests waiting for them, which may
                // have more to run.
                if self.grant_permits(py)? {
                    continue;
                }
                return Ok(());
            }
            for (conn, generation, result) in handshaken {
                self.handshake_finished(py, conn, generation, result)?;
            }
            for (conn, generation) in closed {
                // An idle keep-alive connection the server closed. A busy one fails its own
                // request, which retires it below.
                let idle = |c: &Conn| c.generation == generation && c.state == State::Ready && c.current.is_none();
                if self.conns.get(conn).is_some_and(idle) {
                    self.retire(py, conn)?;
                }
            }
            for event in stream_events {
                match event {
                    StreamEvent::Head { slot, status, version, headers } => self.stream_head(py, slot, status, version, headers)?,
                    StreamEvent::Hop { conn, slot, sender: Some(sender), redirect, hop } => {
                        if let Some(c) = self.conns.get_mut(conn) {
                            c.current = None;
                            self.hop(py, conn, slot, sender, redirect, hop)?;
                        }
                    }
                    StreamEvent::Hop { conn, slot, sender: None, redirect, hop } => {
                        self.h2_finished(py, conn, slot, Ok(Fetched::Hop(hop)), Some(redirect))?;
                    }
                    StreamEvent::Arrived(slot) => self.stream_progress(py, slot)?,
                    StreamEvent::End { conn, slot, sender, result } => self.stream_end(py, conn, slot, sender, result)?,
                }
            }
            for Completion { conn, slot, sender, result, redirect } in finished {
                let Some(sender) = sender else {
                    self.h2_finished(py, conn, slot, result, redirect)?;
                    continue;
                };
                let Some(c) = self.conns.get_mut(conn) else { continue };
                c.current = None;
                let result = match (result, redirect) {
                    (Ok(Fetched::Hop(hop)), Some(redirect)) => {
                        self.hop(py, conn, slot, sender, redirect, hop)?;
                        continue;
                    }
                    (Err(Failure::Unsent(request)), redirect) => {
                        self.requeue(py, conn, slot, sender, *request, redirect)?;
                        continue;
                    }
                    (Ok(Fetched::Head(head)), _) => Ok(head),
                    (Ok(Fetched::Hop(_)), None) => Err(Failure::Transport("internal error: a redirect lost its state".to_owned())),
                    (Err(failure), _) => Err(failure),
                };
                let Some(meta) = self.release(slot) else { continue };
                // A failed, timed-out or cancelled exchange leaves the connection unusable; a
                // redirect that wasn't followed only dropped its response.
                let healthy = result.as_ref().map_or_else(Failure::keeps_connection, |_| true) && !meta.timed_out && !meta.cancelled;
                let result = if meta.timed_out { Err(Failure::Timeout) } else { result };
                self.deliver(py, &meta, result)?;
                if healthy {
                    self.release_connection(py, conn, sender)?;
                } else {
                    drop(sender);
                    self.retire(py, conn)?;
                }
            }
            self.prune_deadlines();
        }
    }

    fn tls_config(&mut self) -> Result<Arc<rustls::ClientConfig>, String> {
        if let Some(config) = &self.tls_config {
            return Ok(config.clone());
        }
        let config = self.tls.client_config(self.config.http2)?;
        self.tls_config = Some(config.clone());
        Ok(config)
    }

    fn tunnel_tls_config(&mut self) -> Result<Arc<rustls::ClientConfig>, String> {
        if let Some(config) = &self.tunnel_tls_config {
            return Ok(config.clone());
        }
        let config = tunnel_config(&*self.tls_config()?);
        self.tunnel_tls_config = Some(config.clone());
        Ok(config)
    }

    /// The stream a new connection becomes over `carrier` (its socket, or its tunnel's TLS to a
    /// proxy): as is, or with TLS inside it when its requests go over TLS.
    fn stream(&mut self, conn: usize, carrier: Carrier<LoopReady>) -> Result<Stream<LoopReady>, String> {
        let origin = self.conns[conn].origin;
        let name = match &self.origins[origin].server_name {
            None => return Ok(carrier.into_stream(None)),
            Some(name) => name.clone()?,
        };
        let config = self.tls_config()?;
        let tls = ClientConnection::new(config, name).map_err(|e| error_chain(&e))?;
        Ok(carrier.into_stream(Some(tls)))
    }

    /// A connection that won't be made after all (its connect or proxy handshake failed, or its
    /// `connect_timeout` passed): it stops counting as connecting, and the oldest request
    /// counting on it fails.
    fn abandon(&mut self, py: Python<'_>, conn: usize, failure: Failure) -> PyResult<()> {
        let origin = self.conns[conn].origin;
        self.origins[origin].connecting = self.origins[origin].connecting.saturating_sub(1);
        // Not `retire`: replacing it would only fail the same way, again and again.
        self.drop_connection(py, conn)?;
        self.fail_waiting(py, origin, failure)
    }

    /// Socket `fd` is connected to the origin, directly or through a finished proxy handshake
    /// (`carrier`, over it): set up TLS (when requests go over TLS) and hyper's connection over
    /// it, and give it a request. An `http2=True` client's TLS handshake runs to its end first
    /// (`Handshake::Tls`), so ALPN can say which protocol hyper speaks, and the connection counts
    /// as connecting until then.
    fn establish(&mut self, py: Python<'_>, conn: usize, fd: Fd, ready: LoopReady, carrier: Carrier<LoopReady>) -> PyResult<()> {
        let stream = match self.stream(conn, carrier) {
            Ok(stream) => stream,
            Err(message) => return self.abandon(py, conn, Failure::Transport(message)),
        };
        if !self.config.http2 || matches!(stream, Stream::Plain(_)) {
            return self.serve(py, conn, fd, ready, stream);
        }
        let generation = self.conns[conn].generation;
        let c = &mut self.conns[conn];
        c.fd = fd;
        c.ready = Some(ready);
        c.state = State::Handshaking;
        let handshaken = self.handshaken.clone();
        self.spawner
            .spawn_local(async move {
                let mut stream = stream;
                let result = stream.handshake().await.map(|()| Handshake::Tls(stream)).map_err(|e| error_chain(&e));
                push(&handshaken, (conn, generation, result));
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    /// hyper's connection over `stream` (`conn`'s, connected, its TLS handshake under way or
    /// over): HTTP/2 if ALPN chose it, else HTTP/1.1, then give it a request.
    fn serve(&mut self, py: Python<'_>, conn: usize, fd: Fd, ready: LoopReady, stream: Stream<LoopReady>) -> PyResult<()> {
        let origin = self.conns[conn].origin;
        let generation = self.conns[conn].generation;
        self.origins[origin].connecting = self.origins[origin].connecting.saturating_sub(1);
        if stream.negotiated_h2() {
            return self.serve_h2(py, conn, fd, ready, stream);
        }
        // http1's handshake does no I/O: it is ready on the first poll. The TLS handshake
        // happens lazily, driven by the first request's write and reads.
        let handshake = futures_executor::block_on(http1::Builder::new().title_case_headers(true).handshake(stream)).map_err(|e| error_chain(&e));
        let (sender, driver) = match handshake {
            Ok(pair) => pair,
            Err(message) => {
                // Not `retire`: replacing it would only fail the same way, again and again.
                self.drop_connection(py, conn)?;
                return self.fail_waiting(py, origin, Failure::Transport(message));
            }
        };
        let closed = self.closed.clone();
        self.spawner
            .spawn_local(async move {
                let _ = driver.await;
                push(&closed, (conn, generation));
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let c = &mut self.conns[conn];
        c.fd = fd;
        c.ready = Some(ready);
        c.sender = Some(sender);
        c.state = State::Ready;
        self.dispatch(py, conn)
    }

    /// `conn` negotiated HTTP/2: every request waiting on its origin starts on it (or on the
    /// origin's shared connection, if another got there first, and this one is closed unused),
    /// then the pool keeps it as the origin's shared connection, if it keeps one.
    fn serve_h2(&mut self, py: Python<'_>, conn: usize, fd: Fd, ready: LoopReady, stream: Stream<LoopReady>) -> PyResult<()> {
        let origin = self.conns[conn].origin;
        let generation = self.conns[conn].generation;
        let io = Io { stream, closed: self.closed.clone(), conn, generation };
        let (sender, connection) = match h2conn::handshake(LocalExec(self.spawner.clone()), io) {
            Ok(pair) => pair,
            Err(message) => {
                self.drop_connection(py, conn)?;
                return self.fail_waiting(py, origin, Failure::Transport(message));
            }
        };
        self.spawner.spawn_local(connection).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let now = Instant::now();
        let c = &mut self.conns[conn];
        c.fd = fd;
        c.ready = Some(ready);
        c.state = State::Ready;
        c.h2 = Some(Box::new(H2Conn { sender: Some(sender), streams: Vec::new(), idle_at: now }));
        let existing = self.origins[origin].h2;
        let shared = existing.filter(|&other| self.h2_checkout(other, now));
        let target = shared.unwrap_or(conn);
        while let Some(slot) = self.origins[origin].waiting.pop_front() {
            self.start_h2(target, slot)?;
        }
        if shared.is_some() || self.is_closed || !self.idle_policy.pools() || !self.idle_policy.has_room(self.origins[origin].idle.len()) {
            self.h2_close(conn);
            return Ok(());
        }
        self.origins[origin].h2 = Some(conn);
        self.start_reaper(py, now)
    }

    /// Python connected `conn`'s socket `fd` (to the origin, or its proxy); `resolved` is the
    /// first address of the host `spawn_connect` asked it to resolve, if any.
    fn connected(&mut self, py: Python<'_>, conn: usize, fd: Fd, resolved: Option<&str>) -> PyResult<()> {
        let Some(c) = self.conns.get(conn).filter(|c| c.state == State::Connecting) else {
            return self.event_loop.close_conn.call1(py, (conn,)).map(drop);
        };
        let (origin, generation) = (c.origin, c.generation);
        self.connect.keepalive(fd);
        let ready = LoopReady::new(conn, self.writers.clone(), self.readers.clone());
        let tunnel_config = match self.origins[origin].route.tunnels_in_tls().then(|| self.tunnel_tls_config()).transpose() {
            Ok(config) => config,
            Err(message) => {
                self.abandon(py, conn, Failure::Transport(message))?;
                return self.regrant(py);
            }
        };
        let origin = &self.origins[origin];
        // A scope id (`fe80::1%en0`) isn't part of a SOCKS address.
        let resolved = resolved.and_then(|address| address.split('%').next()?.parse().ok()).or(origin.socks_address);
        let handshake = match origin.route.handshake(&origin.key.host, origin.key.port, self.config.user_agent(), resolved, tunnel_config) {
            Ok(Some(handshake)) => handshake,
            Ok(None) => {
                self.establish(py, conn, fd, ready.clone(), Carrier::Plain(PlainSocket::new(fd, ready)))?;
                return self.run(py);
            }
            Err(message) => {
                self.abandon(py, conn, Failure::Transport(message))?;
                return self.regrant(py);
            }
        };
        let c = &mut self.conns[conn];
        c.fd = fd;
        c.ready = Some(ready.clone());
        c.state = State::Handshaking;
        let handshaken = self.handshaken.clone();
        self.spawner
            .spawn_local(async move {
                let result = handshake.run(PlainSocket::new(fd, ready)).await.map(Handshake::Proxy);
                push(&handshaken, (conn, generation, result));
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        self.run(py)
    }

    /// `conn`'s proxy handshake finished (on to TLS and hyper), or its TLS handshake (on to
    /// hyper), or the connection is given up.
    fn handshake_finished(&mut self, py: Python<'_>, conn: usize, generation: u32, result: Result<Handshake, String>) -> PyResult<()> {
        let Some(c) = self.conns.get(conn).filter(|c| c.generation == generation && c.state == State::Handshaking) else {
            return Ok(());
        };
        let (fd, ready) = (c.fd, c.ready.clone());
        match (result, ready) {
            (Ok(Handshake::Proxy(carrier)), Some(ready)) => self.establish(py, conn, fd, ready, carrier),
            (Ok(Handshake::Tls(stream)), Some(ready)) => self.serve(py, conn, fd, ready, stream),
            (Err(message), _) => self.abandon(py, conn, Failure::Transport(message)),
            (Ok(_), None) => self.abandon(py, conn, Failure::Transport("internal error: a proxied connection lost its socket".to_owned())),
        }
    }

    /// Python's connect for `conn` failed (`timed_out`: a connect attempt's timeout, or the
    /// system's, which reqwest also reports as a timeout).
    fn connect_failed(&mut self, py: Python<'_>, conn: usize, message: String, timed_out: bool) -> PyResult<()> {
        let Some(c) = self.conns.get_mut(conn).filter(|c| c.state == State::Connecting) else { return Ok(()) };
        let origin = c.origin;
        c.state = State::Dead;
        c.generation = c.generation.wrapping_add(1);
        self.origins[origin].connecting = self.origins[origin].connecting.saturating_sub(1);
        self.fail_waiting(py, origin, if timed_out { Failure::Timeout } else { Failure::Transport(message) })?;
        self.regrant(py)
    }

    /// `conn`'s `connect_timeout` passed: if it is still connecting (Python's connect, a proxy's
    /// handshake, or TLS's, which its first request drives), it is given up, timing out the
    /// request counting on it. Only `on_deadline` calls it, whose `run` regrants any
    /// `max_connections` slot that gives back.
    fn connect_expired(&mut self, py: Python<'_>, conn: usize, generation: u32) -> PyResult<()> {
        let Some(c) = self.conns.get(conn).filter(|c| c.generation == generation) else { return Ok(()) };
        match c.state {
            State::Connecting | State::Handshaking => self.abandon(py, conn, Failure::Timeout),
            State::Ready if c.ready.as_ref().is_some_and(LoopReady::handshaking) => match c.current {
                Some(slot) => {
                    if let Some(meta) = self.meta(slot) {
                        meta.timed_out = true;
                    }
                    self.shut_down(conn);
                    Ok(())
                }
                None => self.retire(py, conn),
            },
            State::Ready | State::Dead => Ok(()),
        }
    }

    /// Time a request out on HTTP/2 connection `conn`: its task is aborted, and it ends as the
    /// task would have reported it (a stream whose head has arrived ends its body).
    fn h2_time_out(&mut self, py: Python<'_>, conn: usize, slot: usize) -> PyResult<()> {
        self.h2_abort(conn, slot);
        if self.meta(slot).and_then(|meta| meta.stream.as_ref()).is_some_and(|stream| stream.head) {
            return self.stream_end(py, conn, slot, None, Err(Failure::Timeout));
        }
        if let Some(meta) = self.release(slot) {
            self.deliver(py, &meta, Err(Failure::Timeout))?;
        }
        Ok(())
    }

    /// Time a request out: one in flight has its socket shut down, which fails hyper's I/O and
    /// is reported as the timeout (over HTTP/2, `h2_time_out`); one still waiting for a
    /// connection, or for a `max_connections` slot before that, fails here.
    fn time_out(&mut self, py: Python<'_>, slot: usize) -> PyResult<()> {
        if let Some(conn) = self.running(slot) {
            if let Some(meta) = self.meta(slot) {
                meta.timed_out = true;
            }
            if self.conns[conn].h2.is_some() {
                return self.h2_time_out(py, conn, slot);
            }
            self.shut_down(conn);
        } else if let Some(origin) = self.meta(slot).map(|meta| meta.origin) {
            let waiting = match self.origins[origin].waiting.iter().position(|s| *s == slot) {
                Some(pos) => self.origins[origin].waiting.remove(pos).is_some(),
                None => self.permits.as_mut().and_then(|permits| permits.remove_where(|s| s == slot)).is_some(),
            };
            if waiting {
                if let Some(meta) = self.release(slot) {
                    self.deliver(py, &meta, Err(Failure::Timeout))?;
                }
            }
        }
        Ok(())
    }

    /// Where `slot`'s `read_timeout` stands: before its head, its deadline from the start has
    /// passed; after, the body's gap runs from the head or the last read of its socket (over
    /// HTTP/2, of its own stream, which `head_at` then holds).
    fn read_check(&self, slot: usize, now: Instant) -> ReadCheck {
        let (Some(timeout), Some(meta)) = (self.connect.read_timeout, self.slots.get(slot).and_then(|entry| entry.meta.as_ref())) else {
            return ReadCheck::Done;
        };
        let Some(head) = meta.head_at.as_ref().and_then(|head| head.get()) else { return ReadCheck::Expired };
        if meta.stream.as_ref().is_some_and(|stream| stream.done) {
            return ReadCheck::Done;
        }
        let Some(conn) = self.running(slot) else { return ReadCheck::Done };
        let c = &self.conns[conn];
        let from = if c.h2.is_some() { head } else { c.last_read.map_or(head, |read| read.max(head)) };
        match self.clock.deadline(from, timeout) {
            Some(due) if due > now => ReadCheck::Until(due),
            Some(_) => ReadCheck::Expired,
            None => ReadCheck::Done,
        }
    }

    fn on_readable(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        let tracks_reads = self.connect.read_timeout.is_some();
        if let Some(c) = self.conns.get_mut(conn) {
            if let Some(ready) = c.ready.as_ref() {
                match ready.set_readable() {
                    Some(waker) => {
                        if tracks_reads {
                            c.last_read = Some(Instant::now());
                        }
                        waker.wake();
                    }
                    // Nothing waits to read it (a streamed body's consumer is behind): stop
                    // watching until a read would wait, rather than be called again at once.
                    None => {
                        ready.pause();
                        self.event_loop.remove_reader.call1(py, (c.fd,))?;
                    }
                }
            }
        }
        self.run(py)
    }

    fn on_writable(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        let Some(c) = self.conns.get(conn).filter(|c| matches!(c.state, State::Ready | State::Handshaking)) else { return Ok(()) };
        self.event_loop.remove_writer.call1(py, (c.fd,))?;
        if let Some(waker) = c.ready.as_ref().and_then(LoopReady::set_writable) {
            waker.wake();
        }
        self.run(py)
    }

    /// The connection `slot`'s request runs on, if it has started.
    fn running(&self, slot: usize) -> Option<usize> {
        self.conns.iter().position(|c| c.current == Some(slot) || c.h2.as_ref().is_some_and(|h2| h2.streams.iter().any(|(running, _)| *running == slot)))
    }

    fn cancel(&mut self, py: Python<'_>, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        let is_fut = |slots: &[Slot], slot: usize| slots[slot].meta.as_ref().is_some_and(|m| m.fut.is(fut));
        // Waiting for a `max_connections` slot: it leaves the queue, holding none.
        let slots = &self.slots;
        if let Some(permits) = self.permits.as_mut() {
            if let Some(slot) = permits.remove_where(|slot| is_fut(slots, slot)) {
                self.release(slot);
                return Ok(());
            }
        }
        for origin in 0..self.origins.len() {
            if let Some(pos) = self.origins[origin].waiting.iter().position(|s| is_fut(&self.slots, *s)) {
                if let Some(slot) = self.origins[origin].waiting.remove(pos) {
                    self.release(slot);
                }
                return self.regrant(py);
            }
        }
        let slots = &self.slots;
        let found = self.conns.iter().find_map(|c| {
            let h2 = c.h2.as_ref().map(|h2| h2.streams.iter().map(|(slot, _)| *slot)).into_iter().flatten();
            c.current.into_iter().chain(h2).find(|slot| is_fut(slots, *slot))
        });
        if let Some(slot) = found {
            if let Some(meta) = self.meta(slot) {
                meta.cancelled = true;
            }
            if let Some(conn) = self.running(slot) {
                if self.conns[conn].h2.is_some() {
                    // Nothing more comes of it: its slot goes now.
                    self.h2_abort(conn, slot);
                    self.release(slot);
                } else {
                    self.shut_down(conn);
                }
            }
        }
        self.run(py)
    }

    fn on_deadline(&mut self, py: Python<'_>) -> PyResult<()> {
        self.armed = None;
        let now = Instant::now();
        let mut next = None;
        while let Some(Reverse((deadline, timer))) = self.deadlines.peek().copied() {
            if deadline > now {
                next = Some(deadline);
                break;
            }
            self.deadlines.pop();
            match timer {
                Timer::Total(slot, generation) if self.is_live(slot, generation) => self.time_out(py, slot)?,
                Timer::Read(slot, generation) if self.is_live(slot, generation) => match self.read_check(slot, now) {
                    ReadCheck::Expired => self.time_out(py, slot)?,
                    // Read since: due again later, which the loop's next look at the heap sees.
                    ReadCheck::Until(due) => self.deadlines.push(Reverse((due, timer))),
                    ReadCheck::Done => {}
                },
                Timer::Connect(conn, generation) => self.connect_expired(py, conn, generation)?,
                Timer::Total(..) | Timer::Read(..) => {}
            }
        }
        // Requests whose `pool_timeout` ran out waiting for a `max_connections` slot.
        while let Some((slot, generation)) = self.permits.as_mut().and_then(|permits| permits.expired(now)) {
            if self.is_live(slot, generation) {
                if let Some(meta) = self.release(slot) {
                    self.deliver(py, &meta, Err(Failure::Timeout))?;
                }
            }
        }
        if self.reap_at.is_some_and(|at| at <= now) {
            self.reap(py, now)?;
        }
        // One timer for whichever comes first: the next request deadline, the next `pool_timeout`
        // or the reaper's turn.
        let pool_timeout = self.permits.as_ref().and_then(Permits::next_deadline);
        if let Some(at) = next.into_iter().chain(self.reap_at).chain(pool_timeout).min() {
            self.arm(py, at)?;
        }
        self.run(py)
    }

    #[allow(clippy::too_many_arguments)]
    fn request(
        &mut self,
        py: Python<'_>,
        method: Bound<'_, PyString>,
        path: &str,
        query: Option<&Bound<'_, PyAny>>,
        headers: Option<&Bound<'_, PyAny>>,
        auth: Option<&str>,
        body: Option<&Bound<'_, PyAny>>,
        body_kind: u8,
        decode: Option<Py<PyAny>>,
        timeout: Option<Duration>,
        raises: Option<Py<PyAny>>,
        typed_headers: Option<Py<PyAny>>,
        headers_only: bool,
        defer_error: bool,
        verb_headers: VerbHeaders,
    ) -> PyResult<Py<PyAny>> {
        if self.is_closed {
            return Err(Glue::closed_error());
        }
        let prepared = self.config.prepare(
            py,
            &self.glue,
            method.to_str()?,
            path,
            query,
            headers,
            auth,
            body,
            body_kind,
            verb_headers,
        )?;
        let settings = Settings { decode, timeout, raises, defer_error, typed_headers, headers_only };
        self.submit(py, method.unbind(), prepared, settings)
    }

    /// Queue a prepared request: the Future it resolves.
    fn submit(&mut self, py: Python<'_>, method: Py<PyString>, prepared: Prepared, settings: Settings) -> PyResult<Py<PyAny>> {
        let Settings { decode, timeout, raises, defer_error, typed_headers, headers_only } = settings;
        let origin = self.origin_for(&prepared.url, prepared.route);
        let fut = self.event_loop.create_future.call0(py)?;
        let started = Instant::now();
        let deadline = timeout.and_then(|timeout| self.clock.deadline(started, timeout));
        let meta = Meta {
            request: Some(prepared.request),
            redirect: prepared.redirect,
            cookies: prepared.cookies,
            exchange: Exchange {
                method,
                url: prepared.url,
                decode,
                raises,
                defer_error,
                typed_headers,
                headers_only,
                started,
            },
            fut: fut.clone_ref(py),
            origin,
            timed_out: false,
            cancelled: false,
            permit: false,
            stream: None,
            head_at: self.connect.read_timeout.map(|_| Rc::default()),
            resent: 0,
        };
        let (slot, generation) = self.alloc(meta);
        self.enqueue(py, slot, generation, origin, started, deadline)?;
        Ok(fut)
    }

    /// Prepare a streamed request, sending nothing yet: its slot, generation and `RequestInfo`.
    #[allow(clippy::too_many_arguments)]
    fn prepare_stream(
        &mut self,
        py: Python<'_>,
        method: Bound<'_, PyString>,
        path: &str,
        query: Option<&Bound<'_, PyAny>>,
        headers: Option<&Bound<'_, PyAny>>,
        auth: Option<&str>,
        body: Option<&Bound<'_, PyAny>>,
        body_kind: u8,
        timeout: Option<Duration>,
        verb_headers: VerbHeaders,
    ) -> PyResult<(usize, u32, Py<PyAny>)> {
        if self.is_closed {
            return Err(Glue::closed_error());
        }
        let prepared =
            self.config.prepare(py, &self.glue, method.to_str()?, path, query, headers, auth, body, body_kind, verb_headers)?;
        self.add_stream(py, method, prepared, timeout)
    }

    /// Give a prepared stream its slot, sending nothing yet (`prepare_stream`).
    fn add_stream(&mut self, py: Python<'_>, method: Bound<'_, PyString>, prepared: Prepared, timeout: Option<Duration>) -> PyResult<(usize, u32, Py<PyAny>)> {
        let request_info = self.glue.request_info_of(py, &method, &prepared.url)?.unbind();
        let origin = self.origin_for(&prepared.url, prepared.route);
        let fut = self.event_loop.create_future.call0(py)?;
        let meta = Meta {
            request: Some(prepared.request),
            redirect: prepared.redirect,
            cookies: prepared.cookies,
            exchange: Exchange {
                method: method.unbind(),
                url: prepared.url,
                decode: None,
                raises: None,
                defer_error: false,
                typed_headers: None,
                headers_only: false,
                started: Instant::now(),
            },
            fut,
            origin,
            timed_out: false,
            cancelled: false,
            permit: false,
            stream: Some(Box::new(StreamMeta {
                channel: Rc::default(),
                read: None,
                end: None,
                done: false,
                opened: false,
                head: false,
                timeout,
            })),
            head_at: self.connect.read_timeout.map(|_| Rc::default()),
            resent: 0,
        };
        let (slot, generation) = self.alloc(meta);
        Ok((slot, generation, request_info))
    }

    /// Send a prepared stream: the Future its head resolves, as `(status, RawHeaders, version)`.
    fn stream_open(&mut self, py: Python<'_>, slot: usize, generation: u32) -> PyResult<Py<PyAny>> {
        if self.is_closed {
            return Err(Glue::closed_error());
        }
        if !self.is_live(slot, generation) {
            return Err(stream_misused("a stream was opened after it closed"));
        }
        let (started, clock) = (Instant::now(), self.clock);
        let Some(meta) = self.meta(slot) else { return Err(stream_misused("a stream lost its state")) };
        let Some(stream) = meta.stream.as_mut().filter(|stream| !stream.opened) else {
            return Err(stream_misused("a stream was opened twice"));
        };
        stream.opened = true;
        let deadline = stream.timeout.and_then(|timeout| clock.deadline(started, timeout));
        meta.exchange.started = started;
        let (origin, fut) = (meta.origin, meta.fut.clone_ref(py));
        self.enqueue(py, slot, generation, origin, started, deadline)?;
        Ok(fut)
    }

    /// The Future of an open stream's next chunk (`bytes`), or `None` at the end of its body. A
    /// stream that reads on (`Meta::reads_on`) still reads once the pool has closed.
    fn stream_read(&mut self, py: Python<'_>, slot: usize, generation: u32) -> PyResult<Py<PyAny>> {
        if !self.is_live(slot, generation) {
            return Err(if self.is_closed { Glue::closed_error() } else { stream_misused("a stream was read after it closed") });
        }
        let fut = self.event_loop.create_future.call0(py)?;
        let Some(stream) = self.meta(slot).and_then(|meta| meta.stream.as_mut()) else {
            return Err(stream_misused("a stream lost its state"));
        };
        if stream.read.is_some() {
            return Err(stream_misused("a stream was read while a read was already waiting"));
        }
        stream.read = Some(fut.clone_ref(py));
        self.stream_progress(py, slot)?;
        // A chunk taken makes room: the pump reads on.
        self.run(py)?;
        Ok(fut)
    }

    /// Python is done with a stream. One still being read is cut off: its socket is shut down
    /// and the connection retired once its task has seen that, so the server sees the hang-up.
    fn stream_close(&mut self, py: Python<'_>, slot: usize, generation: u32) -> PyResult<()> {
        if !self.is_live(slot, generation) {
            return Ok(());
        }
        let Some(origin) = self.meta(slot).map(|meta| meta.origin) else { return Ok(()) };
        if self.permits.as_mut().and_then(|permits| permits.remove_where(|s| s == slot)).is_some() {
            // Still waiting for a `max_connections` slot: it holds none.
            self.release(slot);
            return Ok(());
        }
        if let Some(pos) = self.origins[origin].waiting.iter().position(|s| *s == slot) {
            self.origins[origin].waiting.remove(pos);
            self.release(slot);
            return self.regrant(py);
        }
        let Some(conn) = self.running(slot) else {
            // Never opened, or its body is done.
            self.release(slot);
            return self.regrant(py);
        };
        if self.conns[conn].h2.is_some() {
            // Its task is aborted, which resets its stream; the connection stays.
            self.h2_abort(conn, slot);
            self.release(slot);
            return self.run(py);
        }
        if let Some(meta) = self.meta(slot) {
            meta.cancelled = true;
            if let Some(stream) = &meta.stream {
                stream.channel.close();
            }
        }
        if self.is_closed {
            // Its connection is retired right here: after the pool's close, the loop may not run
            // again to report the socket.
            self.cut_off(conn);
        } else {
            self.shut_down(conn);
        }
        self.run(py)
    }

    /// Shut `conn`'s socket down and wake whatever waits on it, so its tasks see the hang-up on
    /// their next poll, not once the loop reports the socket.
    fn cut_off(&self, conn: usize) {
        let c = &self.conns[conn];
        shutdown(c.fd);
        if let Some(ready) = &c.ready {
            for waker in [ready.set_readable(), ready.set_writable()].into_iter().flatten() {
                waker.wake();
            }
        }
    }

    /// Shut `conn`'s socket down, failing whatever hyper waits on over it. On Windows nothing
    /// reports that (`io/windows.rs`), so its tasks are woken too.
    fn shut_down(&self, conn: usize) {
        #[cfg(unix)]
        shutdown(self.conns[conn].fd);
        #[cfg(windows)]
        self.cut_off(conn);
    }

    /// Fail everything still pending and drop every connection and the timer, except what the
    /// streams that read on (`Meta::reads_on`) still need: as on pyreqwest, each one's body
    /// outlives the client, its deadline included, and its connection is closed, never pooled,
    /// once the body ends or the stream is closed.
    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        self.is_closed = true;
        self.reap_at = None;
        if let Some((_, handle)) = self.armed.take() {
            handle.bind(py).call_method0(intern!(py, "cancel"))?;
        }
        for slot in 0..self.slots.len() {
            if self.slots[slot].meta.as_ref().is_some_and(Meta::reads_on) {
                continue;
            }
            if let Some(meta) = self.release(slot) {
                Glue::settle(py, &meta.fut, Err(Glue::closed_error()))?;
                if let Some(read) = meta.stream.and_then(|stream| stream.read) {
                    Glue::settle(py, &read, Err(Glue::closed_error()))?;
                }
            }
        }
        // Every other connection is cut off and its tasks run to their end before its socket is
        // closed, so none can touch the descriptor's number once a new socket reuses it. An
        // HTTP/2 connection a stream reads on is let go, its other requests' tasks aborted.
        let slots = &self.slots;
        let live = |slot: usize| slots[slot].meta.is_some();
        let reading_on = |c: &Conn| c.current.is_some_and(live) || c.h2.as_ref().is_some_and(|h2| h2.streams.iter().any(|(slot, _)| live(*slot)));
        let (cut, kept): (Vec<usize>, Vec<usize>) =
            (0..self.conns.len()).filter(|&conn| self.conns[conn].state != State::Dead).partition(|&conn| !reading_on(&self.conns[conn]));
        for &conn in &cut {
            self.cut_off(conn);
        }
        for conn in kept {
            let given_up: Vec<usize> = self.conns[conn].h2.iter().flat_map(|h2| h2.streams.iter().map(|(slot, _)| *slot)).filter(|&slot| self.slots[slot].meta.is_none()).collect();
            for slot in given_up {
                self.h2_abort(conn, slot);
            }
            self.h2_close(conn);
        }
        self.exec.run_until_stalled();
        for &conn in &cut {
            self.drop_connection(py, conn)?;
        }
        for origin in &mut self.origins {
            origin.waiting.clear();
            origin.connecting = 0;
        }
        if let Some(permits) = self.permits.as_mut() {
            permits.clear();
        }
        // What their tasks reported goes with them; the streams that read on keep theirs.
        drop((self.done.take(), self.handshaken.take()));
        let events = self.stream_events.take();
        let slots = &self.slots;
        let live = |slot: usize| slots[slot].meta.is_some();
        let kept: Vec<StreamEvent> = events
            .into_iter()
            .filter(|event| match event {
                StreamEvent::Arrived(slot) | StreamEvent::End { slot, .. } => live(*slot),
                StreamEvent::Head { .. } | StreamEvent::Hop { .. } => false,
            })
            .collect();
        self.stream_events.set(kept);
        if self.slots.iter().all(|slot| slot.meta.is_none()) {
            // Nothing reads on: dropping the executor drops anything still in it.
            self.exec = LocalPool::new();
            self.spawner = self.exec.spawner();
            drop((self.closed.take(), self.writers.take(), self.readers.take(), self.stream_events.take()));
            self.conns.clear();
            self.origins.clear();
            self.deadlines.clear();
            return Ok(());
        }
        let (slots, conns) = (&self.slots, &self.conns);
        self.deadlines.retain(|Reverse((_, timer))| matches!(timer, Timer::Total(..) | Timer::Read(..)) && timer_live(slots, conns, *timer));
        if let Some(Reverse((deadline, _))) = self.deadlines.peek().copied() {
            self.arm(py, deadline)?;
        }
        self.run(py)
    }
}

#[pyclass(module = "lothc._native")]
pub(crate) struct Pool {
    state: ThreadBound<PoolState>,
}

#[pymethods]
impl Pool {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (base_url, default_headers, user_agent, https_only, cookie_store, follow_redirects, max_redirects, root_certificates, identity_pem, min_tls_version, max_tls_version, danger_accept_invalid_certs, http2, timeout, pool_idle_timeout, pool_max_idle_per_host, max_connections, pool_timeout, proxy, no_proxy, glue, connect, event_loop, spawn_connect, close_conn))]
    fn new(
        py: Python<'_>,
        base_url: Option<&str>,
        default_headers: Option<&Bound<'_, PyAny>>,
        user_agent: &str,
        https_only: bool,
        cookie_store: bool,
        follow_redirects: bool,
        max_redirects: Option<usize>,
        root_certificates: Vec<Vec<u8>>,
        identity_pem: Option<Vec<u8>>,
        min_tls_version: Option<&str>,
        max_tls_version: Option<&str>,
        danger_accept_invalid_certs: bool,
        http2: bool,
        timeout: Option<Duration>,
        pool_idle_timeout: Option<Duration>,
        pool_max_idle_per_host: Option<usize>,
        max_connections: Option<usize>,
        pool_timeout: Option<Duration>,
        proxy: Option<&str>,
        no_proxy: Option<&str>,
        glue: &Bound<'_, PyAny>,
        connect: &ConnectOptions,
        event_loop: &Bound<'_, PyAny>,
        spawn_connect: Py<PyAny>,
        close_conn: Py<PyAny>,
    ) -> PyResult<Self> {
        // The client's `timeout` is only converted, so that a bad one fails on entry with pyo3's
        // own message, as on pyreqwest's builder: each request carries its own timeout.
        let _ = timeout;
        let max_connections = checked_max_connections(max_connections)?;
        let exec = LocalPool::new();
        let spawner = exec.spawner();
        let state = PoolState {
            exec,
            spawner,
            config: ClientConfig::new(base_url, default_headers, user_agent, https_only)?
                .with_proxies(Proxies::new(proxy, no_proxy)?)
                .with_redirects(follow_redirects, max_redirects)
                .with_cookies(cookie_store)
                .with_http2(http2),
            connect: connect.settings.clone(),
            tls: TlsSettings::new(
                &root_certificates,
                identity_pem.as_deref(),
                min_tls_version,
                max_tls_version,
                danger_accept_invalid_certs,
            )?,
            tls_config: None,
            tunnel_tls_config: None,
            idle_policy: IdlePolicy::new(pool_idle_timeout, pool_max_idle_per_host),
            reap_at: None,
            permits: Permits::new(max_connections, pool_timeout),
            origins: Vec::new(),
            conns: Vec::new(),
            slots: Vec::new(),
            free: Vec::new(),
            deadlines: BinaryHeap::new(),
            armed: None,
            done: Rc::new(Cell::new(Vec::new())),
            closed: Rc::new(Cell::new(Vec::new())),
            handshaken: Rc::new(Cell::new(Vec::new())),
            writers: Rc::new(Cell::new(Vec::new())),
            readers: Rc::new(Cell::new(Vec::new())),
            stream_events: Rc::new(Cell::new(Vec::new())),
            event_loop: LoopGlue {
                create_future: event_loop.getattr("create_future")?.unbind(),
                call_later: event_loop.getattr("call_later")?.unbind(),
                add_reader: event_loop.getattr("add_reader")?.unbind(),
                remove_reader: event_loop.getattr("remove_reader")?.unbind(),
                add_writer: event_loop.getattr("add_writer")?.unbind(),
                remove_writer: event_loop.getattr("remove_writer")?.unbind(),
                spawn_connect,
                close_conn,
                on_deadline: None,
                on_writable: None,
                on_readable: None,
            },
            glue: Glue::new(py, glue)?,
            clock: DeadlineClock::new(),
            is_closed: false,
        };
        Ok(Self { state: ThreadBound::new(state) })
    }

    /// The pool's own bound `on_deadline`, `on_writable` and `on_readable`, handed back once so
    /// arming the timer, a writer or a paused reader doesn't look them up, and its `wake`, which
    /// a request streaming a `form=` part from an async iterable runs it with (`chunks.rs`).
    fn set_callbacks(&mut self, on_deadline: Py<PyAny>, on_writable: Py<PyAny>, on_readable: Py<PyAny>, wake: Py<PyAny>) -> PyResult<()> {
        let state = self.state.get_mut()?;
        state.event_loop.on_deadline = Some(on_deadline);
        state.event_loop.on_writable = Some(on_writable);
        state.event_loop.on_readable = Some(on_readable);
        state.config.set_stream_wake(wake);
        Ok(())
    }

    /// A streamed `form=` part's chunk has been pulled, and the request waiting for it woken: run
    /// it, and whatever else that makes ready.
    fn wake(&mut self, py: Python<'_>) -> PyResult<()> {
        self.state.get_mut()?.run(py)
    }

    /// Start a request and return the asyncio Future it resolves (see `response.rs`); under a
    /// mock hook (`mock.rs`), whatever the hook's `request` returns for it instead.
    /// `hook_headers` are a `request_hook=`'s (`VerbHeaders::overrides`).
    #[pyo3(signature = (method, path, query, headers, auth, body, body_kind, decode, timeout, raises, typed_headers, headers_only, defer_error, hook_headers=None))]
    #[allow(clippy::too_many_arguments)]
    fn request(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        method: Bound<'_, PyString>,
        path: &str,
        query: Option<Bound<'_, PyAny>>,
        headers: Option<Bound<'_, PyAny>>,
        auth: Option<&str>,
        body: Option<Bound<'_, PyAny>>,
        body_kind: u8,
        decode: Option<Py<PyAny>>,
        timeout: Option<Duration>,
        raises: Option<Py<PyAny>>,
        typed_headers: Option<Py<PyAny>>,
        headers_only: bool,
        defer_error: bool,
        hook_headers: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let verb_headers = VerbHeaders::default().with_overrides(hook_headers.as_ref());
        if let Some(hook) = mock::hook(py) {
            let call = Call { path, query: query.as_ref(), headers: headers.as_ref(), auth, body: body.as_ref(), body_kind, verb_headers };
            let settings = Settings { decode, timeout, raises, defer_error, typed_headers, headers_only };
            let intercepted = Intercepted::new(slf, py, method, call, settings)?;
            return hook.call_method1(py, intern!(py, "request"), (intercepted,));
        }
        slf.try_borrow_mut()?.state.get_mut()?.request(
            py,
            method,
            path,
            query.as_ref(),
            headers.as_ref(),
            auth,
            body.as_ref(),
            body_kind,
            decode,
            timeout,
            raises,
            typed_headers,
            headers_only,
            defer_error,
            verb_headers,
        )
    }

    /// The `RequestInfo` a request with these arguments carries, sending nothing: what a
    /// `request_hook=` is shown before its headers are added. Fails only as `request` fails
    /// first (`ClientConfig::request_url`), so the error order is the same with a hook.
    fn request_info(&mut self, py: Python<'_>, method: Bound<'_, PyString>, path: &str, query: Option<Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        let state = self.state.get_mut()?;
        let url = state.config.request_url(method.to_str()?, path, query.as_ref())?;
        Ok(state.glue.request_info_of(py, &method, &url)?.unbind())
    }

    /// Prepare a streamed request (nothing is sent until its `open`): `request`'s arguments, less
    /// the decoding and status check (Python reads an error's body itself), plus `accept` and
    /// `last_event_id`, the headers `sse()` sets. Under a mock hook, whatever its `stream`
    /// returns, with `Stream`'s methods.
    #[pyo3(signature = (method, path, query, headers, auth, body, body_kind, timeout, accept, last_event_id, hook_headers=None))]
    #[allow(clippy::too_many_arguments)]
    fn stream(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        method: Bound<'_, PyString>,
        path: &str,
        query: Option<Bound<'_, PyAny>>,
        headers: Option<Bound<'_, PyAny>>,
        auth: Option<&str>,
        body: Option<Bound<'_, PyAny>>,
        body_kind: u8,
        timeout: Option<Duration>,
        accept: Option<&str>,
        last_event_id: Option<&str>,
        hook_headers: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let verb_headers = VerbHeaders::sse(accept, last_event_id)?.with_overrides(hook_headers.as_ref());
        if let Some(hook) = mock::hook(py) {
            let call = Call { path, query: query.as_ref(), headers: headers.as_ref(), auth, body: body.as_ref(), body_kind, verb_headers };
            let intercepted = Intercepted::new(slf, py, method, call, Settings { timeout, ..Settings::default() })?;
            return hook.call_method1(py, intern!(py, "stream"), (intercepted,));
        }
        let (slot, generation, request_info) = slf.try_borrow_mut()?.state.get_mut()?.prepare_stream(
            py,
            method,
            path,
            query.as_ref(),
            headers.as_ref(),
            auth,
            body.as_ref(),
            body_kind,
            timeout,
            verb_headers,
        )?;
        Ok(Py::new(py, AsyncStream { pool: slf.clone().unbind(), slot, generation, request_info })?.into_any())
    }

    /// Python finished `sock_connect` for connection `conn`; `fd` is its socket, and `resolved`
    /// the first address of the host `spawn_connect` asked it to resolve, if any.
    #[pyo3(signature = (conn, fd, resolved=None))]
    fn connected(&mut self, py: Python<'_>, conn: usize, fd: Fd, resolved: Option<&str>) -> PyResult<()> {
        self.state.get_mut()?.connected(py, conn, fd, resolved)
    }

    /// Connecting `conn` failed with `message`; `timed_out` if that was a timeout.
    #[pyo3(signature = (conn, message, timed_out=false))]
    fn connect_failed(&mut self, py: Python<'_>, conn: usize, message: String, timed_out: bool) -> PyResult<()> {
        self.state.get_mut()?.connect_failed(py, conn, message, timed_out)
    }

    fn on_readable(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        self.state.get_mut()?.on_readable(py, conn)
    }

    fn on_writable(&mut self, py: Python<'_>, conn: usize) -> PyResult<()> {
        self.state.get_mut()?.on_writable(py, conn)
    }

    /// The caller's task was cancelled while awaiting `fut`.
    fn cancel(&mut self, py: Python<'_>, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        self.state.get_mut()?.cancel(py, fut)
    }

    /// The shared timer fired: expire every request due and, on the reaper's turn, every idle
    /// connection due, then re-arm for whichever comes next.
    fn on_deadline(&mut self, py: Python<'_>) -> PyResult<()> {
        self.state.get_mut()?.on_deadline(py)
    }

    /// The client is closing: pending requests fail with `RuntimeError`, connections are dropped,
    /// all but those of streams whose head has arrived, which read on.
    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        self.state.get_mut()?.close(py)
    }

    fn __repr__(&self) -> &'static str {
        "<lothc._native.Pool>"
    }
}

/// One streamed request on an async `Pool`, from `Pool.stream`: `open` it, `read` its body chunk
/// by chunk, `close` it (always, however reading ended). Each call returns at once; `open` and
/// `read` give Futures the pool resolves.
#[pyclass(frozen, name = "Stream", module = "lothc._native")]
pub(crate) struct AsyncStream {
    pool: Py<Pool>,
    slot: usize,
    generation: u32,
    request_info: Py<PyAny>,
}

impl AsyncStream {
    fn with<T>(&self, py: Python<'_>, call: impl FnOnce(&mut PoolState) -> PyResult<T>) -> PyResult<T> {
        let mut pool = self.pool.bind(py).try_borrow_mut()?;
        call(pool.state.get_mut()?)
    }
}

#[pymethods]
impl AsyncStream {
    #[getter]
    fn request_info(&self, py: Python<'_>) -> Py<PyAny> {
        self.request_info.clone_ref(py)
    }

    /// Send the request: a Future of its head, `(status, RawHeaders, http_version)`.
    fn open(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.with(py, |state| state.stream_open(py, self.slot, self.generation))
    }

    /// A Future of the body's next chunk, `None` at its end.
    fn read(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.with(py, |state| state.stream_read(py, self.slot, self.generation))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |state| state.stream_close(py, self.slot, self.generation))
    }

    fn __repr__(&self) -> &'static str {
        "<lothc._native.Stream>"
    }
}

/// A request an async `Pool` built under a mock hook, handed to the hook's `request` or `stream`
/// (`mock.rs`) instead of being sent: what the mock sees of it, and the ways to answer it.
#[pyclass(frozen, module = "lothc._native")]
pub(crate) struct Intercepted {
    pool: Py<Pool>,
    core: Core,
}

impl Intercepted {
    fn new(pool: &Bound<'_, Pool>, py: Python<'_>, method: Bound<'_, PyString>, call: Call<'_, '_>, settings: Settings) -> PyResult<Py<Self>> {
        let core = {
            let mut borrowed = pool.try_borrow_mut()?;
            let state = borrowed.state.get_mut()?;
            if state.is_closed {
                return Err(Glue::closed_error());
            }
            Core::new(py, &state.config, &state.glue, method, call, settings)?
        };
        Py::new(py, Self { pool: pool.clone().unbind(), core })
    }

    fn with<T>(&self, py: Python<'_>, call: impl FnOnce(&mut PoolState) -> PyResult<T>) -> PyResult<T> {
        let mut pool = self.pool.bind(py).try_borrow_mut()?;
        call(pool.state.get_mut()?)
    }

    /// The staged request, finished for sending for real.
    fn prepared(&self, py: Python<'_>, state: &PoolState) -> PyResult<Prepared> {
        if state.is_closed {
            return Err(Glue::closed_error());
        }
        state.config.finish(py, &state.glue, self.core.take()?)
    }
}

#[pymethods]
impl Intercepted {
    #[getter]
    fn method(&self, py: Python<'_>) -> Py<PyString> {
        self.core.method.clone_ref(py)
    }

    #[getter]
    fn url(&self) -> &str {
        self.core.url.as_str()
    }

    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        self.core.headers(py)
    }

    #[getter]
    fn body<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.core.body(py)
    }

    #[getter]
    fn request_info(&self, py: Python<'_>) -> Py<PyAny> {
        self.core.request_info.clone_ref(py)
    }

    /// Send it for real, as the pool's `request` would have: its Future.
    fn send(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let settings = self.core.settings.clone_ref(py);
        self.with(py, |state| {
            let prepared = self.prepared(py, state)?;
            state.submit(py, self.core.method.clone_ref(py), prepared, settings)
        })
    }

    /// `send`'s Future was cancelled: as the pool's `cancel`.
    fn cancel(&self, py: Python<'_>, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        self.with(py, |state| state.cancel(py, fut))
    }

    /// Prepare it as the pool's `stream` would have, to open for real.
    fn stream(&self, py: Python<'_>) -> PyResult<AsyncStream> {
        let method = self.core.method.bind(py).clone();
        let (slot, generation, request_info) = self.with(py, |state| {
            let prepared = self.prepared(py, state)?;
            state.add_stream(py, method, prepared, self.core.settings.timeout)
        })?;
        Ok(AsyncStream { pool: self.pool.clone_ref(py), slot, generation, request_info })
    }

    /// Answer it with the mock's response: what the pool's `request` resolves to for that
    /// response (lothc's `Response`, or the status error it raises).
    fn respond<'py>(&self, py: Python<'py>, status: u16, headers: &Bound<'py, PyAny>, body: &[u8]) -> PyResult<Py<PyAny>> {
        self.with(py, |state| Ok(self.core.respond(py, &state.glue, status, headers, body)?.unbind()))
    }

    /// Answer a stream with the mock's response's head, as its `open` resolves to.
    fn head<'py>(&self, py: Python<'py>, status: u16, headers: &Bound<'py, PyAny>) -> PyResult<Py<PyTuple>> {
        self.with(py, |state| Ok(self.core.head(py, &state.glue, status, headers)?.unbind()))
    }

    fn __repr__(&self) -> &'static str {
        "<lothc._native.Intercepted>"
    }
}
