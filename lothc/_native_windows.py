"""The async native pool's event loop on Windows, where two things differ from POSIX:

- nothing reports a socket writable again once its send buffer has filled, not on asyncio's
  default loop there. So the pool hands `add_writer` the bytes the buffer turned away
  (`native/src/io/windows.rs`), and the socket counts as writable once `sock_sendall` has sent
  them (`_WindowsLoop`);
- that default loop, `ProactorEventLoop`, can't watch a socket for input either: it has no
  `add_reader`. There a socket is readable when a zero-byte `sock_recv` on it completes, which
  it does once data, the peer's close or a reset arrives, taking nothing; the pool then reads
  with a plain `recv`, as it does elsewhere (`_ProactorLoop`). libuv reads every Windows TCP
  socket this way.
"""

import asyncio
import socket
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from dataclasses import field as _dataclass_field
from functools import partial
from typing import Any
from weakref import WeakValueDictionary

type _OnReady = Callable[[int], object]


@dataclass(slots=True, eq=False)
class _WindowsLoop:
    """What the async native pool asks of its event loop (`_native_loop.py`,
    `native/src/pool.rs`), over a Windows loop that has `add_reader`: `add_writer` as described
    above, and the rest passed straight on."""

    _event_loop: asyncio.AbstractEventLoop
    # By handle, which is all the pool passes `add_reader` and `add_writer`, where `sock_recv`
    # and `sock_sendall` need the socket. Weakly: `_LoopConnections` owns them.
    _sockets: WeakValueDictionary[int, socket.socket] = _dataclass_field(
        default_factory=WeakValueDictionary[int, socket.socket], init=False
    )
    # The send in flight on each socket whose send buffer filled.
    _writes: dict[int, asyncio.Task[None]] = _dataclass_field(default_factory=dict, init=False)

    def _on_sent(self, fd: int, callback: _OnReady, conn: int, send: asyncio.Task[None]) -> None:
        # By identity: a closed socket's handle is reused, so `fd` may be another socket's by now.
        if self._writes.get(fd) is not send:
            return
        del self._writes[fd]
        if send.cancelled():
            return
        # A send that failed is retrieved and dropped: the pool's next `send` fails the same way.
        send.exception()
        callback(conn)

    def create_future(self) -> asyncio.Future[Any]:
        return self._event_loop.create_future()

    def call_later(self, delay: float, callback: Callable[[], object]) -> asyncio.TimerHandle:
        return self._event_loop.call_later(delay, callback)

    def create_task(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        return self._event_loop.create_task(coro)

    async def getaddrinfo(
        self, host: str, port: int | None, **hints: int
    ) -> list[tuple[Any, Any, Any, Any, tuple[Any, ...]]]:
        return await self._event_loop.getaddrinfo(host, port, **hints)

    async def sock_connect(self, sock: socket.socket, address: tuple[Any, ...]) -> None:
        await self._event_loop.sock_connect(sock, address)
        self._sockets[sock.fileno()] = sock

    def add_reader(self, fd: int, callback: _OnReady, conn: int) -> None:
        self._event_loop.add_reader(fd, callback, conn)

    def remove_reader(self, fd: int) -> None:
        self._event_loop.remove_reader(fd)

    def add_writer(self, fd: int, callback: _OnReady, conn: int, data: bytes) -> None:
        """Send `data`, which socket `fd`'s full send buffer turned away, then call
        `callback(conn)`: the socket takes more."""
        sock = self._sockets[fd]
        send = self._event_loop.create_task(
            self._event_loop.sock_sendall(sock, data), name="lothc-write"
        )
        self._writes[fd] = send
        send.add_done_callback(partial(self._on_sent, fd, callback, conn))

    def remove_writer(self, fd: int) -> None:
        send = self._writes.pop(fd, None)
        if send is not None:
            send.cancel()


@dataclass(slots=True, eq=False)
class _ProactorLoop(_WindowsLoop):
    """`_WindowsLoop` over a `ProactorEventLoop`: `add_reader` as described above."""

    # What `add_reader` registered for each watched socket: its callback and connection.
    _readers: dict[int, tuple[_OnReady, int]] = _dataclass_field(default_factory=dict, init=False)
    # The zero-byte read pending on each watched socket.
    _reads: dict[int, asyncio.Task[bytes]] = _dataclass_field(default_factory=dict, init=False)

    def _arm(self, fd: int) -> None:
        if fd in self._reads:
            return
        sock = self._sockets[fd]
        read = self._event_loop.create_task(self._event_loop.sock_recv(sock, 0), name="lothc-read")
        self._reads[fd] = read
        read.add_done_callback(partial(self._on_read, fd))

    def _on_read(self, fd: int, read: asyncio.Task[bytes]) -> None:
        # By identity, as `_on_sent`: `remove_reader` cancelled any read that isn't the latest.
        if self._reads.get(fd) is not read:
            return
        del self._reads[fd]
        if read.cancelled():
            return
        # A read that failed (a reset) is retrieved and dropped: that is readable too, and the
        # pool's own `recv` reports it.
        read.exception()
        callback, conn = self._readers[fd]
        callback(conn)
        # Only now, after the pool has read: armed first, it would complete at once for the same
        # data. Unless the pool stopped watching, having nothing waiting to read.
        if fd in self._readers:
            self._arm(fd)

    def add_reader(self, fd: int, callback: _OnReady, conn: int) -> None:
        """Call `callback(conn)` whenever socket `fd` has something to read, until
        `remove_reader`."""
        self._readers[fd] = (callback, conn)
        self._arm(fd)

    def remove_reader(self, fd: int) -> None:
        self._readers.pop(fd, None)
        read = self._reads.pop(fd, None)
        if read is not None:
            read.cancel()
