"""An HTTPS test server that speaks HTTP/2 to a client that negotiates it (ALPN `h2`) and falls back
to `_server.py`'s HTTP/1.1 handler for one that doesn't, so a test can tell which protocol the
`http2=` setting actually got.

The HTTP/2 side answers a request with a small JSON body naming its method and path, unless its
path asks for one of the behaviours `_respond` lists (a reset stream, a GOAWAY, a redirect, etc.),
each counted per key so a test can read back how often it was sent. It uses the `h2` package (a
dev dependency), the same sans-IO protocol library the `perf` comparison clients build on.
"""

import itertools
import json
import socket
import ssl
import sys
import threading
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import ThreadingHTTPServer

from _server import TestAppHandler, serve_in_background
from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    RequestReceived,
    StreamEnded,
    StreamReset,
)


@dataclass
class _HTTP2State:
    """What every HTTP/2 connection of one server shares: its connection numbers, and how often
    each behaviour's key was requested."""

    connections: Iterator[int] = field(default_factory=itertools.count)
    attempts: dict[str, int] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def bump(self, key: str) -> int:
        with self.lock:
            self.attempts[key] = self.attempts.get(key, 0) + 1
            return self.attempts[key]


def _header_text(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _answer(connection: H2Connection, stream_id: int, data: object) -> None:
    body = json.dumps(data).encode()
    connection.send_headers(
        stream_id,
        [
            (":status", "200"),
            ("content-type", "application/json"),
            ("content-length", str(len(body))),
        ],
    )
    connection.send_data(stream_id, body, end_stream=True)


def _respond(
    connection: H2Connection,
    stream_id: int,
    request: dict[str, str],
    state: _HTTP2State,
    connection_id: int,
) -> bool:
    """Answer one request by its path; `False` once the connection is to close (a GOAWAY).

    - `/connection`: which connection (numbered from 0) it came on.
    - `/attempts/<key>`: how often `<key>` was requested, without counting this one.
    - `/reset/<key>`: RST_STREAM(INTERNAL_ERROR).
    - `/refuse/<key>`: RST_STREAM(REFUSED_STREAM) the first time, then its attempt count.
    - `/goaway/<key>`: GOAWAY(NO_ERROR) refusing it the first time, then its attempt count.
    - `/goaway-error/<key>`: GOAWAY(PROTOCOL_ERROR), every time.
    - `/goaway-timeout/<key>`: GOAWAY(INTERNAL_ERROR) whose debug data says "timeout".
    - `/redirect`: a 302 to `/items/9`.
    - `/slow`: never answered.
    - `/open-body`: a head and one chunk, then a body that never ends.
    - anything else: its method and path.
    """
    path = request[":path"]
    action, _, key = path.removeprefix("/").partition("/")
    match action:
        case "connection":
            _answer(connection, stream_id, {"connection": connection_id})
        case "attempts":
            with state.lock:
                _answer(connection, stream_id, {"attempts": state.attempts.get(key, 0)})
        case "reset":
            state.bump(key)
            connection.reset_stream(stream_id, ErrorCodes.INTERNAL_ERROR)
        case "refuse":
            attempt = state.bump(key)
            if attempt == 1:
                connection.reset_stream(stream_id, ErrorCodes.REFUSED_STREAM)
            else:
                _answer(connection, stream_id, {"attempts": attempt})
        case "goaway":
            attempt = state.bump(key)
            if attempt == 1:
                connection.close_connection(ErrorCodes.NO_ERROR, last_stream_id=0)
                return False
            _answer(connection, stream_id, {"attempts": attempt})
        case "goaway-error":
            state.bump(key)
            connection.close_connection(ErrorCodes.PROTOCOL_ERROR, last_stream_id=0)
            return False
        case "goaway-timeout":
            state.bump(key)
            connection.close_connection(
                ErrorCodes.INTERNAL_ERROR, additional_data=b"timeout", last_stream_id=0
            )
            return False
        case "redirect":
            connection.send_headers(
                stream_id, [(":status", "302"), ("location", "/items/9"), ("content-length", "0")]
            )
            connection.end_stream(stream_id)
        case "slow":
            pass
        case "open-body":
            connection.send_headers(stream_id, [(":status", "200")])
            connection.send_data(stream_id, b"chunk")
        case _:
            _answer(connection, stream_id, {"method": request[":method"], "path": path})
    return True


def _serve_http2(tls_socket: ssl.SSLSocket, state: _HTTP2State) -> None:
    """Answer every request on one HTTP/2 connection until the client closes it."""
    connection_id = next(state.connections)
    connection = H2Connection(H2Configuration(client_side=False))
    connection.initiate_connection()
    tls_socket.sendall(connection.data_to_send())
    requests: dict[int, dict[str, str]] = {}
    serving = True
    while serving and (data := tls_socket.recv(65535)):
        for event in connection.receive_data(data):
            if isinstance(event, RequestReceived):
                requests[event.stream_id] = {
                    _header_text(name): _header_text(value) for name, value in event.headers or ()
                }
            elif isinstance(event, DataReceived):
                connection.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
            elif isinstance(event, StreamEnded):
                request = requests.pop(event.stream_id)
                serving = serving and _respond(
                    connection, event.stream_id, request, state, connection_id
                )
            elif isinstance(event, StreamReset):
                requests.pop(event.stream_id, None)
            elif isinstance(event, ConnectionTerminated):
                return
        tls_socket.sendall(connection.data_to_send())
    # After a GOAWAY, wait for the client to close: closing first could reset the connection
    # before the client has read the GOAWAY.
    while tls_socket.recv(65535):
        pass


class _HTTP2Server(ThreadingHTTPServer):
    """Wraps each accepted connection in TLS, then serves HTTP/2 if ALPN chose `h2`, else hands
    the connection to `TestAppHandler` as plain HTTP/1.1.

    As in `_tls_server.py`, the handshake runs on the per-connection handler thread, and a client
    disconnect or failed handshake is dropped silently.
    """

    def __init__(self, context: ssl.SSLContext) -> None:
        super().__init__(("127.0.0.1", 0), TestAppHandler)
        self._context = context
        self._state = _HTTP2State()

    def finish_request(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        if not isinstance(request, socket.socket):
            raise TypeError(f"Expected a stream socket, got {type(request)!r}")
        try:
            tls_socket = self._context.wrap_socket(request, server_side=True)
        except (ssl.SSLError, ConnectionError):
            return
        with tls_socket:
            if tls_socket.selected_alpn_protocol() == "h2":
                _serve_http2(tls_socket, self._state)
            else:
                super().finish_request(tls_socket, client_address)

    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        if isinstance(sys.exc_info()[1], (ConnectionError, ssl.SSLError)):
            return
        super().handle_error(request, client_address)


@contextmanager
def serve_http2(context: ssl.SSLContext) -> Generator[str]:
    """Serve over TLS with `context`, offering `h2` and `http/1.1` via ALPN; yields the base URL."""
    context.set_alpn_protocols(["h2", "http/1.1"])
    with serve_in_background(_HTTP2Server(context)) as server:
        yield f"https://localhost:{server.server_port}/"
