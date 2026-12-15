"""The compiled `lothc._native` extension (native/src/): lothc's own HTTP transport, hyper's
client driven from the asyncio loop (`Pool`, HTTP/1.1 and HTTP/2) or the calling thread
(`SyncPool`, HTTP/1.1). Used only by
`_NativeTransport`/`_SyncNativeTransport` in `lothc/_transport_native.py`, selected by
`native=` on either client (`_uses_native_transport`).

The pools build every result from `glue` (lothc's own classes and helpers), so what a request
returns or raises is exactly what the pyreqwest transport does.
"""

import asyncio
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any, Protocol, final

from ._errors import (
    HTTPConnectionError,
    HTTPResponseError,
    HTTPTimeoutError,
    HTTPTransportError,
    RequestInfo,
)
from ._headers import CaseInsensitiveDict
from ._native_windows import _WindowsLoop
from ._raises import _RaisesTable
from ._response import Response

class _Glue(Protocol):
    """What the pools read off `glue` at construction (`_NativeGlue`)."""

    @property
    def response(self) -> Callable[..., Response[Any, Any]]: ...
    @property
    def request_info(self) -> Callable[[str, str, str, str | None], RequestInfo]: ...
    @property
    def lazy_headers(self) -> Callable[[RawHeaders], CaseInsensitiveDict]: ...
    @property
    def eager_headers(self) -> Callable[[RawHeaders], CaseInsensitiveDict]: ...
    @property
    def status_error(self) -> Callable[..., HTTPResponseError[Any]]: ...
    @property
    def error_response(self) -> Callable[..., Response[Any, Any]]: ...
    @property
    def parse_typed_headers(self) -> Callable[..., object]: ...
    @property
    def connection_error(self) -> type[HTTPConnectionError]: ...
    @property
    def timeout_error(self) -> type[HTTPTimeoutError]: ...
    @property
    def transport_error(self) -> type[HTTPTransportError]: ...
    @property
    def builder_error(self) -> Callable[[str], HTTPTransportError]: ...
    @property
    def decode_error(self) -> Callable[[str], HTTPConnectionError]: ...
    @property
    def request_error(self) -> Callable[[str], HTTPConnectionError]: ...
    @property
    def decode_failure(self) -> Callable[..., BaseException]: ...

class ClientBuildError(ValueError):
    """Settings a client can't be built with, raised by the pools' constructors where reqwest's
    `build()` raises its builder error (a TLS version range rustls can't satisfy, a `user_agent`
    that isn't a header value), with reqwest's message. The transports re-raise it as a plain
    `ValueError`, as the pyreqwest one does pyreqwest's `BuilderError`."""

@final
class RawHeaders:
    """Response headers kept in Rust until first read; built by the pools, not constructible."""

    def items(self) -> list[tuple[str, str]]:
        """Every `(name, value)` in arrival order; names lowercase, a repeated name once per
        value. A value that isn't visible ASCII raises `ValueError`."""

    def __len__(self) -> int: ...

@final
class Stream:
    """One streamed request on a `Pool`, from `Pool.stream`: `open` it, then `read` until `None`,
    and `close` it however that ended (closing one mid-body hangs up its connection)."""

    @property
    def request_info(self) -> RequestInfo: ...
    def open(self) -> asyncio.Future[tuple[int, RawHeaders, str]]:
        """Send it: a Future of its final head, `(status, headers, http_version)`, redirects
        followed. Fails as `request`'s Future does; an error status is not raised."""

    def read(self) -> asyncio.Future[bytes | None]:
        """A Future of the body's next chunk (decoded, for a compressed body), `None` at its end;
        one read at a time."""

    def close(self) -> None: ...

@final
class SyncStream:
    """`Stream` for a `SyncPool`: each call blocks, GIL released, under the request's total
    timeout; a signal doesn't interrupt the wait. One thread at a time."""

    @property
    def request_info(self) -> RequestInfo: ...
    def open(self) -> tuple[int, RawHeaders, str]: ...
    def read(self) -> bytes | None: ...
    def close(self) -> None: ...

@final
class Intercepted:
    """A request an async `Pool` built under a mock hook (`set_mock_hook`), handed to the hook's
    `request` or `stream` instead of being sent: built by the pool's own request code as far as
    pyreqwest's mock middleware sees one (no `accept`/`user-agent`/`accept-encoding`/`cookie`/
    `host`, and no `data=`/`form=` body, which pyreqwest hands reqwest unseen). Answer it once."""

    @property
    def method(self) -> str: ...
    @property
    def url(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]:
        """In order, names lowercase; a value that isn't visible ASCII raises `ValueError`."""

    @property
    def body(self) -> bytes | None: ...
    @property
    def request_info(self) -> RequestInfo: ...
    def send(self) -> asyncio.Future[Response[Any, Any]]:
        """Send it for real, as `Pool.request` would have (failing as it does, scheme checks
        included)."""

    def cancel(self, fut: asyncio.Future[Response[Any, Any]]) -> None:
        """`send`'s Future was cancelled: `Pool.cancel`."""

    def stream(self) -> Stream:
        """Prepare it for real, as `Pool.stream` would have, to `open`."""

    def respond(
        self, status: int, headers: Sequence[tuple[str, str]], body: bytes
    ) -> Response[Any, Any]:
        """Answer it: lothc's `Response` for this response, or the status error it raises, built
        as `Pool.request`'s are (but never followed, decompressed or stored in the cookie jar)."""

    def head(self, status: int, headers: Sequence[tuple[str, str]]) -> tuple[int, RawHeaders, str]:
        """Answer a stream: the head its `open` resolves to."""

@final
class SyncIntercepted:
    """`Intercepted` for a `SyncPool`, handed to the hook's `request_sync`/`stream_sync`."""

    @property
    def method(self) -> str: ...
    @property
    def url(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    @property
    def body(self) -> bytes | None: ...
    @property
    def request_info(self) -> RequestInfo: ...
    def send(self) -> Response[Any, Any]: ...
    def stream(self) -> SyncStream: ...
    def respond(
        self, status: int, headers: Sequence[tuple[str, str]], body: bytes
    ) -> Response[Any, Any]: ...
    def head(
        self, status: int, headers: Sequence[tuple[str, str]]
    ) -> tuple[int, RawHeaders, str]: ...

class _MockHook(Protocol):
    """What `set_mock_hook` installs: each pool hands it every request it would send. `stream`
    and `stream_sync` return an object with `Stream`'s (or `SyncStream`'s) methods, which the
    pools' `stream` then return."""

    def request(self, intercepted: Intercepted, /) -> asyncio.Future[Response[Any, Any]]: ...
    def stream(self, intercepted: Intercepted, /) -> object: ...
    def request_sync(self, intercepted: SyncIntercepted, /) -> Response[Any, Any]: ...
    def stream_sync(self, intercepted: SyncIntercepted, /) -> object: ...

def set_mock_hook(hook: _MockHook | None) -> None:
    """Install `hook` for every pool, in every thread (`None` removes it). Until then, a request
    pays one atomic load for it."""

@final
class ConnectOptions:
    """A client's connection settings (`native/src/connect.rs`): `resolve` as (host, address)
    pairs, `local_address`, `tcp_keepalive`'s idle time (reqwest's 15s if `None`),
    `connect_timeout` and `read_timeout`. An address that isn't one raises `ValueError`, and so
    does a negative duration, as on pyreqwest's builder."""

    def __init__(
        self,
        resolve: Sequence[tuple[str, str]],
        local_address: str | None,
        tcp_keepalive: timedelta | None,
        connect_timeout: timedelta | None,
        read_timeout: timedelta | None,
    ) -> None: ...
    @property
    def local_address(self) -> str | None:
        """`local_address`, as Rust writes it."""

    @property
    def connect_timeout(self) -> float | None:
        """`connect_timeout`, in seconds."""

@final
class Pool:
    """The async pool, bound to the event loop (and thread) it was created on; another thread's
    use is a `RuntimeError`."""

    def __init__(
        self,
        base_url: str | None,
        default_headers: dict[str, str] | None,
        user_agent: str,
        https_only: bool,
        cookie_store: bool,
        follow_redirects: bool,
        max_redirects: int | None,
        root_certificates: Sequence[bytes],
        identity_pem: bytes | None,
        min_tls_version: str | None,
        max_tls_version: str | None,
        danger_accept_invalid_certs: bool,
        http2: bool,
        timeout: timedelta | None,
        pool_idle_timeout: timedelta | None,
        pool_max_idle_per_host: int | None,
        max_connections: int | None,
        pool_timeout: timedelta | None,
        proxy: str | None,
        no_proxy: str | None,
        glue: _Glue,
        connect: ConnectOptions,
        event_loop: asyncio.AbstractEventLoop | _WindowsLoop,
        spawn_connect: Callable[[int, str, int, str | None, list[str] | None], object],
        close_conn: Callable[[int], object],
    ) -> None:
        """`event_loop` is the running loop, or on Windows a `_WindowsLoop` over it, whose
        `add_writer` also takes the bytes to send.
        `spawn_connect(conn, host, port, resolve, addresses)` asks Python to connect a
        socket for connection `conn` (to the origin or its proxy), at `addresses` (`resolve=`'s
        for `host`) if given, resolving `resolve` first if it isn't `None` (a SOCKS proxy's
        target), then `connected` or `connect_failed`; `close_conn(conn)` to unregister and close
        it, or to give up on its connect (`connect_timeout`). `timeout` is the client's, only
        converted (a negative one raises `ValueError`, as pyreqwest's builder does); each request
        carries its own. `pool_idle_timeout`/`pool_max_idle_per_host` default to reqwest's 90s
        and no cap. `max_connections` caps the requests in flight at once, all origins together,
        as pyreqwest does (0 raises `ValueError`); one beyond it waits its turn, for at most
        `pool_timeout` and never past its own timeout, then raises `HTTPTimeoutError`.
        `proxy`/`no_proxy` are `proxy=` and `no_proxy=` (comma-separated); without `proxy`, the
        environment's proxies apply, read now. A `proxy` that isn't a URL raises `ValueError`.
        With `follow_redirects`, a request follows up to `max_redirects` (reqwest's 10 if `None`)
        as reqwest does, within its one timeout; a negative `max_redirects` raises
        `OverflowError` even without, as pyreqwest's builder does. With `cookie_store`, the pool
        keeps a cookie jar, empty at first, as reqwest's `cookie_store(true)` does. With `http2`,
        it offers HTTP/2 over TLS (ALPN), as reqwest's `.http2(true)` does."""

    def set_callbacks(
        self,
        on_deadline: Callable[[], object],
        on_writable: Callable[[int], object],
        on_readable: Callable[[int], object],
        wake: Callable[[], object],
    ) -> None:
        """Hand the pool its own bound `on_deadline`/`on_writable`/`on_readable`/`wake`, once."""

    def wake(self) -> None:
        """Run what's ready: a streamed form part's chunk has been pulled (`_AsyncChunkStream`),
        so the request writing it can go on."""

    def request(
        self,
        method: str,
        path: str,
        query: object,
        headers: dict[str, str] | None,
        auth: str | None,
        body: object,
        body_kind: int,
        decode: Callable[[bytes], object] | None,
        timeout: timedelta | None,
        raises: _RaisesTable | None,
        typed_headers: type | None,
        headers_only: bool,
        defer_error: bool,
        hook_headers: dict[str, str] | Callable[[], dict[str, str]] | None = None,
    ) -> asyncio.Future[Response[Any, Any]]:
        """Start a request; its Future resolves to lothc's `Response` or raises its exception.

        `query` (and a `data=` form `body`) is a `dict` (a `list`/`tuple` value repeats the key)
        or `(name, value)` pairs. `body_kind`: 0 raw `bytes`/`str`, 1 already-encoded JSON, 2 a
        `dict`/`list` to serialize, 3 a form, 4 a multipart body as `_NativeForm` describes it
        (its parts built in order as reqwest's are: a file opened here, its errors pyreqwest's
        `OSError`s; a file part read as it's sent, and a streamed one pulled as it's sent, on the
        loop, an exception it raises raised as it was). `raises` is `None` for no status check;
        with `defer_error`, a 4xx/5xx resolves to `glue.error_response` instead of raising.
        `timeout` is the request's total timeout, as pyreqwest's builder takes it (a negative one
        raises `ValueError`), its deadline rounded up to the end of a millisecond as tokio's timer
        rounds reqwest's. Raises before any I/O for a request that can't be built (`ValueError`,
        `HTTPTransportError`). `hook_headers` are a `request_hook=`'s, set on the request once
        it's built (replacing a header of the same name where it stands, else appended), as the
        pyreqwest transport sets them on its built request: a `dict`, or a callable returning
        one, called only once the request has been built, so one that fails to build never
        calls it.
        """

    def request_info(self, method: str, path: str, query: object) -> RequestInfo:
        """The `RequestInfo` a request with these arguments carries, sending nothing: what a
        `request_hook=` is shown before its headers are added. Raises only what `request` would
        raise first (a bad method, URL or query encoding), leaving an unsupported query value or
        a URL without a host for `request` to raise in its own order."""

    def stream(
        self,
        method: str,
        path: str,
        query: object,
        headers: dict[str, str] | None,
        auth: str | None,
        body: object,
        body_kind: int,
        timeout: timedelta | None,
        accept: str | None,
        last_event_id: str | None,
        hook_headers: dict[str, str] | Callable[[], dict[str, str]] | None = None,
    ) -> Stream:
        """Prepare a streamed request, sending nothing until its `open`: `request`'s arguments
        (failing as it does before any I/O), plus the `accept` and `last-event-id` headers
        `sse()` sets, which go first and last, and then `hook_headers`, as `request` sets them."""

    def connected(self, conn: int, fd: int, resolved: str | None = None) -> None:
        """`conn`'s socket `fd` is connected; `resolved` is the first address of the host
        `spawn_connect` asked to resolve, if any."""
    def connect_failed(self, conn: int, message: str, timed_out: bool = False) -> None:
        """Connecting `conn` failed with `message`; `timed_out` if by a timeout."""

    def on_readable(self, conn: int) -> None: ...
    def on_writable(self, conn: int) -> None: ...
    def cancel(self, fut: asyncio.Future[Response[Any, Any]]) -> None:
        """The caller's task was cancelled while awaiting `fut`."""

    def on_deadline(self) -> None: ...
    def close(self) -> None:
        """Fail every pending request with `RuntimeError` and drop every connection. A stream
        whose head has arrived reads on, its connection closed once its body ends."""

@final
class SyncPool:
    """The sync pool, shareable across threads (each request runs on its caller's thread)."""

    def __init__(
        self,
        base_url: str | None,
        default_headers: dict[str, str] | None,
        user_agent: str,
        https_only: bool,
        cookie_store: bool,
        follow_redirects: bool,
        max_redirects: int | None,
        root_certificates: Sequence[bytes],
        identity_pem: bytes | None,
        min_tls_version: str | None,
        max_tls_version: str | None,
        danger_accept_invalid_certs: bool,
        timeout: timedelta | None,
        pool_idle_timeout: timedelta | None,
        pool_max_idle_per_host: int | None,
        max_connections: int | None,
        pool_timeout: timedelta | None,
        proxy: str | None,
        no_proxy: str | None,
        glue: _Glue,
        connect: ConnectOptions,
    ) -> None:
        """As `Pool`, but idle connections expire only when the pool is used: no reaper."""
    def request(
        self,
        method: str,
        path: str,
        query: object,
        headers: dict[str, str] | None,
        auth: str | None,
        body: object,
        body_kind: int,
        decode: Callable[[bytes], object] | None,
        timeout: timedelta | None,
        raises: _RaisesTable | None,
        typed_headers: type | None,
        headers_only: bool,
        defer_error: bool,
        hook_headers: dict[str, str] | Callable[[], dict[str, str]] | None = None,
    ) -> Response[Any, Any]:
        """One blocking request, GIL released while it waits: `Pool.request`'s arguments."""

    def request_info(self, method: str, path: str, query: object) -> RequestInfo:
        """`Pool.request_info`."""

    def stream(
        self,
        method: str,
        path: str,
        query: object,
        headers: dict[str, str] | None,
        auth: str | None,
        body: object,
        body_kind: int,
        timeout: timedelta | None,
        accept: str | None,
        last_event_id: str | None,
        hook_headers: dict[str, str] | Callable[[], dict[str, str]] | None = None,
    ) -> SyncStream:
        """`Pool.stream`."""

    def close(self) -> None:
        """Fail every request still running (on any thread) with `RuntimeError`, by shutting its
        socket down, and drop every idle connection. A stream whose head has arrived reads on."""
