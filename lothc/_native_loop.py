"""The async native pool's sockets: connected with the asyncio loop's `sock_connect` and watched
with `loop.add_reader`, on the pool's behalf (`native/src/pool.rs` owns the connections, Python
their sockets). The sync pool connects its own, in Rust. On Windows the pool
gets the loop through a `_WindowsLoop` (`_native_pool_loop`).

Each socket is set up as `native/src/connect.rs` describes (reqwest's connector): `resolve=`'s
addresses arrive from the pool, `local_address` is bound before connecting and limits the
addresses tried to its family, each attempt gets its share of `connect_timeout`, and with
addresses of both families they race (happy eyeballs). The pool sets keepalive once a socket is
connected, and enforces `connect_timeout` as a whole.
"""

import asyncio
import socket
import sys
from dataclasses import dataclass
from dataclasses import field as _dataclass_field
from functools import partial
from ipaddress import IPv4Address, IPv6Address, ip_address
from typing import Any

from ._native import ConnectOptions as _ConnectOptions
from ._native import Pool as _NativePool
from ._native_windows import _ProactorLoop, _WindowsLoop

type _Address = tuple[int, tuple[Any, ...]]
# An address to try (its family and socket address) and its share of `connect_timeout`.
type _Attempt = tuple[int, tuple[Any, ...], float | None]
# The loop an async native pool runs on: the running loop, or on Windows a `_WindowsLoop` over it.
type _PoolLoop = asyncio.AbstractEventLoop | _WindowsLoop


def _connect_attempts(
    addresses: list[_Address], local: IPv4Address | IPv6Address | None, timeout: float | None
) -> tuple[list[_Attempt], list[_Attempt]]:
    """The addresses to try, each with its own connect timeout, as hyper-util's `ConnectingTcp`
    splits them (`connect.rs`'s `attempts`): the preferred family (`local`'s only, if there is a
    local address, else the first address's) and the fallback (the other), each in order; each
    family's addresses share `timeout` equally.

    >>> v4, v6 = (socket.AF_INET, ("127.0.0.1", 80)), (socket.AF_INET6, ("::1", 80))
    >>> [[(address[0], share) for _, address, share in family]
    ...     for family in _connect_attempts([v6, v4, v6], None, 1.0)]
    [[('::1', 0.5), ('::1', 0.5)], [('127.0.0.1', 1.0)]]
    >>> [[address[0] for _, address, _ in family]
    ...     for family in _connect_attempts([v6, v4], ip_address("10.0.0.1"), None)]
    [['127.0.0.1'], []]
    """
    if local is not None:
        local_family = socket.AF_INET6 if local.version == 6 else socket.AF_INET
        preferred = [address for address in addresses if address[0] == local_family]
        fallback: list[_Address] = []
    else:
        first = addresses[0][0] if addresses else socket.AF_INET
        preferred = [address for address in addresses if address[0] == first]
        fallback = [address for address in addresses if address[0] != first]
    preferred_attempts, fallback_attempts = (
        [
            (family, sockaddr, None if timeout is None else timeout / len(group))
            for family, sockaddr in group
        ]
        for group in (preferred, fallback)
    )
    return preferred_attempts, fallback_attempts


def _bound_socket(family: int, local: IPv4Address | IPv6Address | None) -> socket.socket:
    """A non-blocking `TCP_NODELAY` socket (reqwest's defaults), bound to `local` (port 0) if it is
    of `family`."""
    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        sock.setblocking(False)  # noqa: FBT003 — the stdlib's own positional flag
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if local is not None and (local.version == 6) == (family == socket.AF_INET6):
            sock.bind((str(local), 0))
    except BaseException:
        sock.close()
        raise
    return sock


async def _connect_socket(
    event_loop: _PoolLoop,
    sock: socket.socket,
    address: tuple[Any, ...],
    timeout: float | None,
) -> socket.socket:
    try:
        async with asyncio.timeout(timeout):
            await event_loop.sock_connect(sock, address)
    except BaseException:
        sock.close()
        raise
    return sock


async def _socket_addresses(
    event_loop: _PoolLoop, host: str, port: int, overrides: list[str] | None
) -> list[_Address]:
    """Where to connect for `host`: `resolve=`'s `overrides` for it, or an IP address as is (no
    resolver round trip), else every address `getaddrinfo` gives, in its order."""
    if overrides is not None:
        return [(_family(ip_address(ip)), (ip, port)) for ip in overrides]
    try:
        address = ip_address(host)
    except ValueError:
        infos = await event_loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        return [(family, sockaddr) for family, _, _, _, sockaddr in infos]
    return [(_family(address), (host, port))]


def _family(address: IPv4Address | IPv6Address) -> int:
    return socket.AF_INET6 if address.version == 6 else socket.AF_INET


async def _first_address(event_loop: _PoolLoop, host: str) -> str | None:
    """reqwest's local resolution for a `socks4://` or `socks5://` proxy's target: the first
    address `host` resolves to (`None` if none), which goes in the SOCKS request instead of the
    name."""
    try:
        infos = await event_loop.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except OSError as error:
        raise OSError(f"error resolving for socks proxy: {error}") from error
    return next((str(sockaddr[0]) for _, _, _, _, sockaddr in infos), None)


@dataclass(slots=True)
class _Target:
    """Where one connection's socket connects (the origin, or its proxy), and how."""

    host: str
    port: int
    # `resolve=`'s addresses for `host`, if it has any.
    overrides: list[str] | None
    local: IPv4Address | IPv6Address | None
    connect_timeout: float | None


async def _connect_family(
    event_loop: _PoolLoop, attempts: list[_Attempt], local: IPv4Address | IPv6Address | None
) -> socket.socket:
    """A connected socket to one family's addresses, trying each in turn, as hyper-util's
    `ConnectingTcpRemote`. A socket that can't be set up (its bind fails) ends it at once; a
    failed connect moves on to the next address, and the first failure is the one raised."""
    first_error: OSError | None = None
    for family, address, timeout in attempts:
        sock = _bound_socket(family, local)
        try:
            return await _connect_socket(event_loop, sock, address, timeout)
        except OSError as error:
            first_error = first_error or error
    raise first_error or OSError("tcp connect error: Network unreachable")


def _close_unused(tasks: list[asyncio.Task[socket.socket]], used: socket.socket | None) -> None:
    """Cancel each of `tasks` still connecting (it closes its own socket), and close the socket of
    any that connected but lost."""
    for task in tasks:
        if not task.done():
            task.cancel()
        elif not task.cancelled() and task.exception() is None and task.result() is not used:
            task.result().close()


async def _race_families(
    event_loop: _PoolLoop,
    preferred: list[_Attempt],
    fallback: list[_Attempt],
    local: IPv4Address | IPv6Address | None,
) -> socket.socket:
    """Happy eyeballs (`connect.rs` has hyper-util's rules): `preferred`, and `fallback` from 300ms
    on or once `preferred` has failed, until one connects. If both fail, the family that failed
    last raises its error, the fallback on a tie."""
    tasks = [asyncio.create_task(_connect_family(event_loop, preferred, local))]
    winner: socket.socket | None = None
    try:
        done, pending = await asyncio.wait(tasks, timeout=0.3)
        if done and tasks[0].exception() is None:
            winner = tasks[0].result()
            return winner
        tasks.append(asyncio.create_task(_connect_family(event_loop, fallback, local)))
        pending.add(tasks[1])
        error: BaseException | None = None
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            # In order, the preferred first, so on a tie the fallback's error is the one kept.
            for task in tasks:
                if task not in done:
                    continue
                failure = task.exception()
                if failure is None:
                    winner = task.result()
                    return winner
                error = failure
        raise error or OSError("tcp connect error: Network unreachable")
    finally:
        _close_unused(tasks, winner)


async def _open_socket(event_loop: _PoolLoop, target: _Target) -> socket.socket:
    """A connected socket to `target`: one family's addresses in turn, or with both families,
    happy eyeballs."""
    addresses = await _socket_addresses(event_loop, target.host, target.port, target.overrides)
    preferred, fallback = _connect_attempts(addresses, target.local, target.connect_timeout)
    if not fallback:
        return await _connect_family(event_loop, preferred, target.local)
    return await _race_families(event_loop, preferred, fallback, target.local)


async def _open_connection_socket(
    event_loop: _PoolLoop, target: _Target, resolve: str | None
) -> tuple[socket.socket, str | None]:
    """`_open_socket` to `target` (the origin, or its proxy), after resolving `resolve` first if
    asked (a `socks4://` or `socks5://` proxy's target, which reqwest resolves before connecting
    the proxy)."""
    resolved = None if resolve is None else await _first_address(event_loop, resolve)
    return await _open_socket(event_loop, target), resolved


def _failure_message(error: OSError) -> str:
    """What a failed connect reports: `asyncio.timeout`'s `TimeoutError` has no message."""
    return str(error) or "tcp connect error: operation timed out"


def _native_pool_loop(event_loop: asyncio.AbstractEventLoop) -> _PoolLoop:
    """The loop an async native pool opened on `event_loop` runs on: `event_loop` itself, except
    on Windows, where the pool reaches it through a `_WindowsLoop` (`_native_windows.py`). A
    Windows loop that can watch a socket neither way (not asyncio's proactor, and no
    `add_reader`) raises `NotImplementedError`."""
    if sys.platform != "win32":
        return event_loop
    if isinstance(event_loop, asyncio.ProactorEventLoop):
        return _ProactorLoop(event_loop)
    if type(event_loop).add_reader is asyncio.AbstractEventLoop.add_reader:
        raise NotImplementedError(
            "the native transport needs asyncio's ProactorEventLoop or an event loop with "
            f'add_reader, not {type(event_loop).__name__}: pass native="off" to use pyreqwest'
        )
    return _WindowsLoop(event_loop)


@dataclass(slots=True, eq=False)
class _LoopConnections:
    """The sockets behind one async native pool, which owns the connections but not their
    sockets: it asks for one with `spawn` (connected with `loop.sock_connect`, then watched with
    `loop.add_reader`) and hands one back with `close` when it retires the connection, or gives
    up on its connect (`connect_timeout`)."""

    _event_loop: _PoolLoop
    _options: _ConnectOptions
    _pool: _NativePool | None = _dataclass_field(default=None, init=False)
    _local: IPv4Address | IPv6Address | None = _dataclass_field(default=None, init=False)
    _sockets: dict[int, socket.socket] = _dataclass_field(default_factory=dict, init=False)
    # Strong references, so a connect in flight isn't garbage-collected; by connection, so the
    # pool giving up on one can cancel it.
    _connecting: dict[int, asyncio.Task[None]] = _dataclass_field(default_factory=dict, init=False)

    async def _connect(self, conn: int, target: _Target, resolve: str | None) -> None:
        try:
            sock, resolved = await _open_connection_socket(self._event_loop, target, resolve)
        except OSError as error:
            if self._pool is not None:
                self._pool.connect_failed(
                    conn, _failure_message(error), isinstance(error, TimeoutError)
                )
            return
        pool = self._pool
        if pool is None:  # the client closed while this was connecting
            sock.close()
            return
        self._sockets[conn] = sock
        fd = sock.fileno()
        self._event_loop.add_reader(fd, pool.on_readable, conn)
        pool.connected(conn, fd, resolved)

    def _forget(self, conn: int, task: asyncio.Task[None]) -> None:
        if self._connecting.get(conn) is task:
            del self._connecting[conn]

    def _close(self, conn: int) -> None:
        task = self._connecting.pop(conn, None)
        if task is not None:
            task.cancel()
        sock = self._sockets.pop(conn, None)
        if sock is None:
            return
        fd = sock.fileno()
        self._event_loop.remove_reader(fd)
        self._event_loop.remove_writer(fd)
        sock.close()

    def attach(self, pool: _NativePool) -> None:
        self._pool = pool
        # Parsed only now, after the pool has checked it as pyreqwest does.
        local_address = self._options.local_address
        self._local = None if local_address is None else ip_address(local_address)

    def spawn(
        self, conn: int, host: str, port: int, resolve: str | None, overrides: list[str] | None
    ) -> None:
        target = _Target(host, port, overrides, self._local, self._options.connect_timeout)
        task = self._event_loop.create_task(self._connect(conn, target, resolve))
        self._connecting[conn] = task
        task.add_done_callback(partial(self._forget, conn))

    def close(self, conn: int) -> None:
        self._close(conn)

    def stop(self) -> None:
        """The pool has closed: connect nothing more. It has closed every socket already but
        those of streams still reading their bodies, which it closes as each one ends."""
        self._pool = None
        for task in self._connecting.values():
            task.cancel()
