"""What lothc puts on the wire, pinned exactly: the request line, every header in order with its
casing, and the body, as the test server's `/echo-request` received them, plus each response's
status and `RequestInfo`. Through a proxy, what the proxy received (`_proxy_server.py` records
it): the absolute-form request to an HTTP proxy, the `CONNECT` before a tunnel, the SOCKS5
handshake.

Every case runs on both clients, against the same expected value. A port anywhere in a value is
written `<port>`, and lothc's default user agent `python-lothc/<version>`, since both change from
run to run or release to release. Every test starts with no proxy variables set.
"""

import io
import json
import re
from collections.abc import AsyncIterator, Callable, Generator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

import pytest
import trustme
from _helpers import clear_proxy_variables
from _proxy_server import (
    HTTPProxy,
    ProxiedRequest,
    ProxyTLSHandshake,
    SocksHandshake,
    serve_http_proxy,
    serve_https_proxy,
    serve_socks5_proxy,
)
from _tls_server import tls_server_context
from msgspec import Struct
from pydantic import BaseModel, Field

from lothc import HTTPClient, HTTPTransportError, RequestHook, RequestInfo, SyncHTTPClient

if TYPE_CHECKING:
    from collections.abc import Awaitable, Iterator

type _RequestHookFactory = Callable[[RequestInfo], AbstractContextManager[RequestHook]]


class _QueryStruct(Struct):
    page: int
    tag: str | None = None
    tags: list[str] = []


class _HeadersStruct(Struct):
    x_request_id: str
    x_skip: str | None = None


class _ItemStruct(Struct):
    item_id: int
    note: str | None = None


class _QueryModel(BaseModel):
    page: int
    tag: str | None = None


class _HeadersModel(BaseModel):
    x_request_id: str


class _AliasedModel(BaseModel):
    item_id: int = Field(alias="itemId")


@contextmanager
def _hook_headers(_request: RequestInfo) -> Generator[RequestHook]:
    """A `request_hook=` whose headers replace a default, a call's own header, the auth and a
    `json=` body's content type, and add one of their own."""
    yield RequestHook({
        "X-Hook": "hook",
        "x-default": "hook",
        "X-1": "hook",
        "Authorization": "hook",
        "content-type": "hook",
    })


@dataclass(slots=True)
class _Wire:
    """One request as it arrived."""

    line: str
    headers: list[tuple[str, str]]
    body: bytes = b""


@dataclass(slots=True)
class _Seen:
    status: int
    request: RequestInfo
    # What `/echo-request` (or the proxy) received; `None` for any other route.
    wire: _Wire | None = None


@dataclass(slots=True)
class _Case:
    id: str
    verb: str = "get"
    # `{base_url}`, `{origin}` (`//host:port/`), `{userinfo_base_url}` (`base_url` with
    # `user:pass@`) and `{other}` (`base_url` as `localhost`, another origin on the same server)
    # are filled in from the test server's URL.
    path: str = "/echo-request"
    call: dict[str, Any] = field(default_factory=dict[str, Any])
    client: dict[str, Any] = field(default_factory=dict[str, Any])
    # Appended to the server's URL to make the client's `base_url`.
    base_suffix: str = ""
    # Through an HTTP proxy, the client's credentials for it, as they go in the proxy URL.
    proxy_userinfo: str = ""
    # `None` for a case that only describes a request, its expected value kept elsewhere.
    expected: _Seen | None = field(default=None, kw_only=True)


@dataclass(slots=True)
class _JSONBodyCase:
    id: str
    # `Any`: some of these aren't a `JSONPayload` at all.
    json: Any
    body: bytes


@dataclass(slots=True)
class _JSONErrorCase:
    id: str
    json: Any
    # Matched exactly, not as a base class.
    error: type[Exception]
    message: str


class _DictSubclass(dict[str, int]):
    pass


@dataclass(slots=True)
class _TunnelCase:
    id: str
    client: dict[str, Any]
    # The client's, as they go in the proxy URL.
    userinfo: str
    # What the proxy received (the `CONNECT`), then what the server did through the tunnel.
    expected: tuple[_Wire, _Seen]


@dataclass(slots=True)
class _SocksCase:
    scheme: str
    credentials: tuple[str, str] | None
    # The origin's host: `socks5` is given an address, so nothing depends on how this machine
    # resolves `localhost`.
    host: str
    # Each handshake's `port` is written 0 and stands for the test server's.
    expected: tuple[list[SocksHandshake], _Seen]


@pytest.fixture(name="no_proxy_variables", autouse=True)
def _no_proxy_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    clear_proxy_variables(monkeypatch)


def _masked(text: str, ports: list[int]) -> str:
    for port in ports:
        text = text.replace(f":{port}", ":<port>")
    return text.replace(f"python-lothc/{version('lothc')}", "python-lothc/<version>")


def _masked_wire(wire: _Wire, ports: list[int]) -> _Wire:
    headers = [(name, _masked(value, ports)) for name, value in wire.headers]
    return _Wire(_masked(wire.line, ports), headers, wire.body)


def _masked_request(request: RequestInfo, ports: list[int]) -> RequestInfo:
    return RequestInfo(request.method, _masked(request.url, ports), request.path, request.host)


def _proxied_wire(request: ProxiedRequest) -> _Wire:
    return _Wire(request.line, request.headers, request.body)


def _seen(response: Any, ports: list[int]) -> _Seen:  # noqa: ANN401 — either client's `Response`
    wire = None
    if response.request.path == "/echo-request" and response.status == 200:
        echoed = json.loads(response.data)
        headers = [(name, value) for name, value in echoed["headers"]]
        body = echoed["body"].encode("latin-1")
        wire = _masked_wire(_Wire(echoed["line"], headers, body), ports)
    return _Seen(response.status, _masked_request(response.request, ports), wire)


def _port(url: str) -> int:
    port = urlsplit(url).port
    if port is None:
        raise ValueError(f"{url} has no port")
    return port


def _path(case: _Case, base_url: str) -> str:
    return case.path.format(
        base_url=base_url,
        origin=base_url.removeprefix("http:"),
        userinfo_base_url=base_url.replace("://", "://user:pass@"),
        other=base_url.replace("127.0.0.1", "localhost"),
    )


async def _async_seen(client: HTTPClient, case: _Case, base_url: str, ports: list[int]) -> _Seen:
    async with client:
        send: Callable[..., Awaitable[Any]] = getattr(client, case.verb)
        response = await send(_path(case, base_url), raise_for_status=False, **case.call)
    return _seen(response, ports)


def _sync_seen(client: SyncHTTPClient, case: _Case, base_url: str, ports: list[int]) -> _Seen:
    with client:
        send: Callable[..., Any] = getattr(client, case.verb)
        response = send(_path(case, base_url), raise_for_status=False, **case.call)
    return _seen(response, ports)


def _taken(proxy: HTTPProxy, ports: list[int]) -> list[_Wire]:
    return [_masked_wire(_proxied_wire(request), ports) for request in proxy.requests]


def _with_proxy_wire(seen: _Seen, proxy: HTTPProxy, ports: list[int]) -> _Seen:
    """`seen` with what the proxy received in place of what the server did."""
    (wire,) = _taken(proxy, ports)
    return _Seen(seen.status, seen.request, wire)


def _wire_cases() -> list[_Case]:
    return [
        _Case(
            "plain-get",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "params-and-headers",
            call={
                "params": {"a": "x y", "b": [1, 2], "c": True, "d": 1.5, "e": "ü&=*~"},
                "headers": {"X-Custom": "value"},
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=x+y&b=1&b=2&c=true&d=1.5&e=%C3%BC%26%3D*%7E",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?a=x+y&b=1&b=2&c=true&d=1.5&e=%C3%BC%26%3D*%7E HTTP/1.1",
                    headers=[
                        ("X-Custom", "value"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "params-onto-an-existing-query",
            path="/echo-request?q=1",
            call={"params": {"z": 2}, "headers": {"User-Agent": "user-agent"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?q=1&z=2",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?q=1&z=2 HTTP/1.1",
                    headers=[
                        ("User-Agent", "user-agent"),
                        ("Accept", "*/*"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "params-repeated-signed-and-past-64-bits",
            call={
                "params": {
                    "t": ("a", "b"),
                    "n": -3,
                    "i64-max": 2**63 - 1,
                    "f53": 2**53 + 1,
                    "over": (2**63, 2**64),
                    "under": -(2**63) - 1,
                }
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url=(
                        "http://127.0.0.1:<port>/echo-request?t=a&t=b&n=-3"
                        "&i64-max=9223372036854775807&f53=9007199254740993"
                        "&over=9223372036854775808&over=18446744073709551616"
                        "&under=-9223372036854775809"
                    ),
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line=(
                        "GET /echo-request?t=a&t=b&n=-3&i64-max=9223372036854775807"
                        "&f53=9007199254740993&over=9223372036854775808"
                        "&over=18446744073709551616&under=-9223372036854775809 HTTP/1.1"
                    ),
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "params-floats",
            call={"params": {"f": 1.0, "small": 1e-7, "big": 1e20}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?f=1.0&small=1e-7&big=1e20",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?f=1.0&small=1e-7&big=1e20 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "struct-params-and-headers",
            call={
                "params": _QueryStruct(page=1, tags=["x", "y"]),
                "headers": _HeadersStruct(x_request_id="request-id"),
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?page=1&tags=x&tags=y",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?page=1&tags=x&tags=y HTTP/1.1",
                    headers=[
                        ("X-Request-Id", "request-id"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "model-params-and-headers",
            call={
                "params": _QueryModel(page=2, tag="tag"),
                "headers": _HeadersModel(x_request_id="request-id"),
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?page=2&tag=tag",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?page=2&tag=tag HTTP/1.1",
                    headers=[
                        ("X-Request-Id", "request-id"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "empty-params-drop-the-question-mark",
            path="/echo-request?",
            call={"params": {}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "a-bare-question-mark-is-kept",
            path="/echo-request?",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request? HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "a-fragment-stays-off-the-wire",
            path="/echo-request?a=1#fragment",
            call={"params": {"b": 2}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=1&b=2#fragment",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?a=1&b=2 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "headers-differing-only-in-case",
            call={"headers": {"X-Same": "1", "x-same": "2"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("X-Same", "1"),
                        ("X-Same", "2"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "host-header-override",
            call={"headers": {"Host": "host"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Host", "host"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "accept-encoding-override",
            call={"headers": {"Accept-Encoding": "identity"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "identity"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "default-accept-encoding",
            client={"default_headers": {"Accept-Encoding": "gzip", "X-Default": "0"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "gzip"),
                        ("X-Default", "0"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "bearer-token",
            client={"bearer_token": "token"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Bearer token"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "skip-auth",
            client={"bearer_token": "token"},
            call={"skip_auth": True},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "basic-auth",
            client={"basic_auth": ("user", "pa:ss")},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYTpzcw=="),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "basic-auth-without-password",
            client={"basic_auth": ("user", None)},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjo="),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "authorization-header-overrides-auth",
            client={"bearer_token": "token"},
            call={"headers": {"X-First": "1", "Authorization": "authorization"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "authorization"),
                        ("X-First", "1"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "userinfo-in-the-url",
            path="{userinfo_base_url}echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "userinfo-in-the-url-and-a-bearer-token",
            path="{userinfo_base_url}echo-request",
            client={"bearer_token": "token"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Bearer token"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "user-agent",
            client={"user_agent": "user-agent"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "user-agent"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "default-headers",
            client={"default_headers": {"X-Default": "default", "Accept": "accept"}},
            call={"headers": {"x-default": "override"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "accept"),
                        ("X-Default", "override"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "default-headers-user-agent-wins-over-user-agent",
            client={"default_headers": {"User-Agent": "default"}, "user_agent": "user-agent"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("User-Agent", "default"),
                        ("Accept", "*/*"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "default-authorization-and-bearer-token",
            client={
                "default_headers": {"Authorization": "default", "X-Default": "0"},
                "bearer_token": "token",
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("X-Default", "0"),
                        ("Authorization", "Bearer token"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "json-dict",
            verb="post",
            call={"json": {"k": [1, 2.5, "s", None, True], "u": "ü"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "36"),
                    ],
                    body=b'{"k":[1,2.5,"s",null,true],"u":"\xc3\xbc"}',
                ),
            ),
        ),
        _Case(
            "json-dict-keys-and-numbers",
            verb="post",
            call={
                "json": {"b": {"d": 1, "c": 2}, "a": [1e20, 0.1, -0.0, 1e-7, 1e16, 1e15, 5e-324]}
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "77"),
                    ],
                    body=b'{"a":[1e+20,0.1,-0.0,1e-7,1e+16,1000000000000000.0,5e-324],"b":{"c":2,"d":1}}',
                ),
            ),
        ),
        _Case(
            "json-list",
            verb="put",
            call={"json": [1e20, float("nan"), chr(0x2028), "\x00"]},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PUT /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "27"),
                    ],
                    body=b'[1e+20,null,"\xe2\x80\xa8","\\u0000"]',
                ),
            ),
        ),
        _Case(
            "json-struct",
            verb="post",
            call={"json": _ItemStruct(item_id=1)},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "25"),
                    ],
                    body=b'{"item_id":1,"note":null}',
                ),
            ),
        ),
        _Case(
            "json-model-by-alias",
            verb="patch",
            call={"json": _AliasedModel(itemId=1)},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PATCH",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PATCH /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "12"),
                    ],
                    body=b'{"itemId":1}',
                ),
            ),
        ),
        _Case(
            "json-dict-replaces-a-content-type-header",
            verb="post",
            call={
                "json": {"a": 1},
                "headers": {"X-1": "1", "Content-Type": "text/plain", "X-2": "2"},
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("X-1", "1"),
                        ("Content-Type", "application/json"),
                        ("X-2", "2"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "7"),
                    ],
                    body=b'{"a":1}',
                ),
            ),
        ),
        _Case(
            "json-struct-replaces-a-content-type-header",
            verb="post",
            client={"default_headers": {"Content-Type": "default", "X-Default": "0"}},
            call={"json": _ItemStruct(item_id=1), "headers": {"X-1": "1"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("X-Default", "0"),
                        ("X-1", "1"),
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "25"),
                    ],
                    body=b'{"item_id":1,"note":null}',
                ),
            ),
        ),
        _Case(
            "data-form",
            verb="post",
            client={"bearer_token": "token"},
            call={
                "data": {"a": "x y", "b": [1, 2], "c": "ü&=*~", "d": True},
                "headers": {"X-1": "1"},
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Authorization", "Bearer token"),
                        ("X-1", "1"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "39"),
                    ],
                    body=b"a=x+y&b=1&b=2&c=%C3%BC%26%3D*%7E&d=true",
                ),
            ),
        ),
        _Case(
            "data-model",
            verb="post",
            call={"data": _QueryModel(page=1)},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "6"),
                    ],
                    body=b"page=1",
                ),
            ),
        ),
        _Case(
            "data-keeps-a-content-type-header",
            verb="post",
            call={"data": {"a": "b"}, "headers": {"content-type": "text/plain"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "text/plain"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "3"),
                    ],
                    body=b"a=b",
                ),
            ),
        ),
        _Case(
            "data-empty",
            verb="post",
            call={"data": {}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "content-text",
            verb="post",
            call={"content": "héllo"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "6"),
                    ],
                    body=b"h\xc3\xa9llo",
                ),
            ),
        ),
        _Case(
            "content-bytes",
            verb="delete",
            call={"content": b"\x00\xffraw"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="DELETE /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"\x00\xffraw",
                ),
            ),
        ),
        _Case(
            "content-empty",
            verb="put",
            call={"content": b""},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PUT /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "post-without-a-body",
            verb="post",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "delete",
            verb="delete",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="DELETE /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "base-path-prefix-kept",
            path="items/7",
            base_suffix="prefix/",
            expected=_Seen(
                status=404,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/prefix/items/7",
                    path="/prefix/items/7",
                    host="127.0.0.1",
                ),
                wire=None,
            ),
        ),
        _Case(
            "leading-slash-drops-the-base-path",
            base_suffix="prefix/",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "absolute-url-overrides-the-base",
            path="{base_url}echo-request",
            base_suffix="prefix/",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "protocol-relative-url",
            path="{origin}echo-request",
            base_suffix="prefix/",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "relative-path-without-leading-slash",
            path="echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "percent-encoding-and-dot-segments",
            path="/échø/../echo%20x/./y",
            expected=_Seen(
                status=404,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo%20x/y",
                    path="/echo%20x/y",
                    host="127.0.0.1",
                ),
                wire=None,
            ),
        ),
        _Case(
            "head",
            verb="head",
            path="/items/7",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="HEAD",
                    url="http://127.0.0.1:<port>/items/7",
                    path="/items/7",
                    host="127.0.0.1",
                ),
                wire=None,
            ),
        ),
        _Case(
            "options",
            verb="options",
            path="/items",
            expected=_Seen(
                status=204,
                request=RequestInfo(
                    method="OPTIONS",
                    url="http://127.0.0.1:<port>/items",
                    path="/items",
                    host="127.0.0.1",
                ),
                wire=None,
            ),
        ),
        _Case(
            "params-infinite-and-nan",
            call={"params": {"inf": float("inf"), "ninf": float("-inf"), "nan": float("nan")}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?inf=inf&ninf=-inf&nan=NaN",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?inf=inf&ninf=-inf&nan=NaN HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "request-hook-headers",
            verb="post",
            client={
                "request_hook": _hook_headers,
                "default_headers": {"X-Default": "0", "Accept": "accept"},
                "bearer_token": "token",
            },
            call={"json": {"a": 1}, "headers": {"X-1": "1", "X-2": "2"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("X-Default", "hook"),
                        ("Accept", "accept"),
                        ("Authorization", "hook"),
                        ("X-1", "hook"),
                        ("X-2", "2"),
                        ("Content-Type", "hook"),
                        ("X-Hook", "hook"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "7"),
                    ],
                    body=b'{"a":1}',
                ),
            ),
        ),
        _Case(
            "request-hook-headers-head",
            verb="head",
            path="/items/7",
            client={"request_hook": _hook_headers},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="HEAD",
                    url="http://127.0.0.1:<port>/items/7",
                    path="/items/7",
                    host="127.0.0.1",
                ),
                wire=None,
            ),
        ),
        _Case(
            "download",
            verb="download",
            call={"params": {"a": 1}, "headers": {"X-1": "1"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=1",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?a=1 HTTP/1.1",
                    headers=[
                        ("X-1", "1"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "download-auth-and-defaults",
            verb="download",
            client={"basic_auth": ("user", "pass"), "default_headers": {"X-Default": "0"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("X-Default", "0"),
                        ("Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
    ]


def _bearer_auth_case() -> _Case:
    return _Case(
        "bearer-auth",
        verb="post",
        call={"json": {"a": 1}},
        expected=_Seen(
            status=200,
            request=RequestInfo(
                method="POST",
                url="http://127.0.0.1:<port>/echo-request",
                path="/echo-request",
                host="127.0.0.1",
            ),
            wire=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Authorization", "Bearer token"),
                    ("Content-Type", "application/json"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "7"),
                ],
                body=b'{"a":1}',
            ),
        ),
    )


def _no_base_url_case() -> _Case:
    return _Case(
        "no-base-url",
        path="{base_url}echo-request",
        call={"params": {"a": "b"}},
        expected=_Seen(
            status=200,
            request=RequestInfo(
                method="GET",
                url="http://127.0.0.1:<port>/echo-request?a=b",
                path="/echo-request",
                host="127.0.0.1",
            ),
            wire=_Wire(
                line="GET /echo-request?a=b HTTP/1.1",
                headers=[
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=b"",
            ),
        ),
    )


def _tls_cases() -> list[_Case]:
    return [
        _Case(
            "plain-get",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="https://localhost:<port>/echo-request",
                    path="/echo-request",
                    host="localhost",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "localhost:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "params-and-headers",
            call={"params": {"a": "x y"}, "headers": {"X-Custom": "value"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="https://localhost:<port>/echo-request?a=x+y",
                    path="/echo-request",
                    host="localhost",
                ),
                wire=_Wire(
                    line="GET /echo-request?a=x+y HTTP/1.1",
                    headers=[
                        ("X-Custom", "value"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "localhost:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "json-dict",
            verb="post",
            call={"json": {"a": 1}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="https://localhost:<port>/echo-request",
                    path="/echo-request",
                    host="localhost",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "localhost:<port>"),
                        ("Content-Length", "7"),
                    ],
                    body=b'{"a":1}',
                ),
            ),
        ),
        _Case(
            "data-form",
            verb="post",
            call={"data": {"a": "x y"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="https://localhost:<port>/echo-request",
                    path="/echo-request",
                    host="localhost",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "localhost:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"a=x+y",
                ),
            ),
        ),
        _Case(
            "content-bytes",
            verb="delete",
            call={"content": b"\x00\xffraw"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="https://localhost:<port>/echo-request",
                    path="/echo-request",
                    host="localhost",
                ),
                wire=_Wire(
                    line="DELETE /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "localhost:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"\x00\xffraw",
                ),
            ),
        ),
        _Case(
            "head",
            verb="head",
            path="/items/7",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="HEAD",
                    url="https://localhost:<port>/items/7",
                    path="/items/7",
                    host="localhost",
                ),
                wire=None,
            ),
        ),
    ]


def _tunnelled_case() -> _Case:
    return _Case("tunnelled", call={"params": {"a": "b"}})


def _tunnel_cases() -> list[_TunnelCase]:
    return [
        _TunnelCase(
            "defaults",
            {},
            "",
            (
                _Wire(
                    line="CONNECT localhost:<port> HTTP/1.1",
                    headers=[
                        ("Host", "localhost:<port>"),
                        ("user-agent", "python-lothc/<version>"),
                    ],
                    body=b"",
                ),
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _TunnelCase(
            "defaults-credentials",
            {},
            "us%20er:p%40ss@",
            (
                _Wire(
                    line="CONNECT localhost:<port> HTTP/1.1",
                    headers=[
                        ("Host", "localhost:<port>"),
                        ("user-agent", "python-lothc/<version>"),
                        ("proxy-authorization", "Basic dXMgZXI6cEBzcw=="),
                    ],
                    body=b"",
                ),
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _TunnelCase(
            "user-agent",
            {"user_agent": "user-agent"},
            "",
            (
                _Wire(
                    line="CONNECT localhost:<port> HTTP/1.1",
                    headers=[("Host", "localhost:<port>"), ("user-agent", "user-agent")],
                    body=b"",
                ),
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "user-agent"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _TunnelCase(
            "user-agent-credentials",
            {"user_agent": "user-agent"},
            "us%20er:p%40ss@",
            (
                _Wire(
                    line="CONNECT localhost:<port> HTTP/1.1",
                    headers=[
                        ("Host", "localhost:<port>"),
                        ("user-agent", "user-agent"),
                        ("proxy-authorization", "Basic dXMgZXI6cEBzcw=="),
                    ],
                    body=b"",
                ),
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "user-agent"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        # The request's user agent is the default header's; the `CONNECT`'s is `user_agent`'s.
        _TunnelCase(
            "default-user-agent",
            {"default_headers": {"User-Agent": "default"}},
            "",
            (
                _Wire(
                    line="CONNECT localhost:<port> HTTP/1.1",
                    headers=[
                        ("Host", "localhost:<port>"),
                        ("user-agent", "python-lothc/<version>"),
                    ],
                    body=b"",
                ),
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("User-Agent", "default"),
                            ("Accept", "*/*"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _TunnelCase(
            "default-user-agent-credentials",
            {"default_headers": {"User-Agent": "default"}},
            "us%20er:p%40ss@",
            (
                _Wire(
                    line="CONNECT localhost:<port> HTTP/1.1",
                    headers=[
                        ("Host", "localhost:<port>"),
                        ("user-agent", "python-lothc/<version>"),
                        ("proxy-authorization", "Basic dXMgZXI6cEBzcw=="),
                    ],
                    body=b"",
                ),
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("User-Agent", "default"),
                            ("Accept", "*/*"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
    ]


def _socks_cases() -> list[_SocksCase]:
    return [
        _SocksCase(
            "socks5",
            None,
            "127.0.0.1",
            (
                [
                    SocksHandshake(
                        methods=b"\x00", credentials=None, address_type=1, host="127.0.0.1", port=0
                    )
                ],
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _SocksCase(
            "socks5",
            ("user", "pass"),
            "127.0.0.1",
            (
                [
                    SocksHandshake(
                        methods=b"\x02",
                        credentials=("user", "pass"),
                        address_type=1,
                        host="127.0.0.1",
                        port=0,
                    )
                ],
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _SocksCase(
            "socks5h",
            None,
            "localhost",
            (
                [
                    SocksHandshake(
                        methods=b"\x00", credentials=None, address_type=3, host="localhost", port=0
                    )
                ],
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://localhost:<port>/echo-request",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
        _SocksCase(
            "socks5h",
            ("user", "pass"),
            "localhost",
            (
                [
                    SocksHandshake(
                        methods=b"\x02",
                        credentials=("user", "pass"),
                        address_type=3,
                        host="localhost",
                        port=0,
                    )
                ],
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://localhost:<port>/echo-request",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ),
            ),
        ),
    ]


def _large_body() -> bytes:
    return bytes(range(256)) * 16_384


def _large_body_case(server_url_fixture: str) -> _Case:
    """The body itself is compared on its own, and left out of `expected`."""
    expected = {
        "base_url": _Seen(
            status=200,
            request=RequestInfo(
                method="POST",
                url="http://127.0.0.1:<port>/echo-request",
                path="/echo-request",
                host="127.0.0.1",
            ),
            wire=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "4194304"),
                ],
                body=b"",
            ),
        ),
        "https_base_url": _Seen(
            status=200,
            request=RequestInfo(
                method="POST",
                url="https://localhost:<port>/echo-request",
                path="/echo-request",
                host="localhost",
            ),
            wire=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "localhost:<port>"),
                    ("Content-Length", "4194304"),
                ],
                body=b"",
            ),
        ),
    }
    return _Case(
        "large-body",
        verb="post",
        call={"content": _large_body()},
        expected=expected[server_url_fixture],
    )


def _proxied_cases() -> list[_Case]:
    return [
        _Case(
            "plain-get",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "params-and-headers",
            call={"params": {"a": "x y"}, "headers": {"X-Custom": "value"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=x+y",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request?a=x+y HTTP/1.1",
                    headers=[
                        ("X-Custom", "value"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "host-header-override",
            call={"headers": {"Host": "host"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Host", "host"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "bearer-token",
            client={"bearer_token": "token"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Bearer token"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "basic-auth",
            client={"basic_auth": ("user", "pa:ss")},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYTpzcw=="),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "user-agent",
            client={"user_agent": "user-agent"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "user-agent"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "default-headers",
            client={"default_headers": {"X-Default": "default", "Accept": "accept"}},
            call={"headers": {"x-default": "override"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "accept"),
                        ("X-Default", "override"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "json-dict",
            verb="post",
            call={"json": {"a": 1}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "7"),
                    ],
                    body=b'{"a":1}',
                ),
            ),
        ),
        _Case(
            "data-form",
            verb="post",
            call={"data": {"a": "x y"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"a=x+y",
                ),
            ),
        ),
        _Case(
            "content-bytes",
            verb="delete",
            call={"content": b"\x00\xffraw"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="DELETE http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"\x00\xffraw",
                ),
            ),
        ),
        _Case(
            "post-without-a-body",
            verb="post",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "a-fragment-stays-off-the-wire",
            path="/echo-request?a=1#fragment",
            call={"params": {"b": 2}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=1&b=2#fragment",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request?a=1&b=2 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "head",
            verb="head",
            path="/items/7",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="HEAD",
                    url="http://127.0.0.1:<port>/items/7",
                    path="/items/7",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="HEAD http://127.0.0.1:<port>/items/7 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "options",
            verb="options",
            path="/items",
            expected=_Seen(
                status=204,
                request=RequestInfo(
                    method="OPTIONS",
                    url="http://127.0.0.1:<port>/items",
                    path="/items",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="OPTIONS http://127.0.0.1:<port>/items HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "a-proxy-authorization-header",
            call={"headers": {"Proxy-Authorization": "proxy-authorization"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Proxy-Authorization", "proxy-authorization"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        # The proxy sends these on to the test server's port, whatever they ask for.
        _Case(
            "the-default-port-left-out",
            path="http://host:80/echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET", url="http://host/echo-request", path="/echo-request", host="host"
                ),
                wire=_Wire(
                    line="GET http://host/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "host"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "no-port",
            path="http://host/echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET", url="http://host/echo-request", path="/echo-request", host="host"
                ),
                wire=_Wire(
                    line="GET http://host/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "host"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "another-port-kept",
            path="http://host:8080/echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://host:8080/echo-request",
                    path="/echo-request",
                    host="host",
                ),
                wire=_Wire(
                    line="GET http://host:8080/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "host:8080"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials",
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-a-host-header",
            call={"headers": {"Host": "host"}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Host", "host"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-a-body",
            verb="post",
            call={"json": {"a": 1}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "7"),
                    ],
                    body=b'{"a":1}',
                ),
            ),
        ),
        _Case(
            "credentials-and-a-proxy-authorization-header",
            call={"headers": {"Proxy-Authorization": "proxy-authorization"}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Proxy-Authorization", "proxy-authorization"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-the-default-port",
            path="http://host:80/echo-request",
            proxy_userinfo="us%20er:p%40ss@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET", url="http://host/echo-request", path="/echo-request", host="host"
                ),
                wire=_Wire(
                    line="GET http://host/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXMgZXI6cEBzcw=="),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "host"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-params-and-headers",
            call={"params": {"a": "x y"}, "headers": {"X-Custom": "value"}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=x+y",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request?a=x+y HTTP/1.1",
                    headers=[
                        ("X-Custom", "value"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-bearer-token",
            client={"bearer_token": "token"},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Bearer token"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-basic-auth",
            client={"basic_auth": ("user", "pa:ss")},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYTpzcw=="),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-user-agent",
            client={"user_agent": "user-agent"},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "user-agent"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-default-headers",
            client={"default_headers": {"X-Default": "default", "Accept": "accept"}},
            call={"headers": {"x-default": "override"}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "accept"),
                        ("X-Default", "override"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-data-form",
            verb="post",
            call={"data": {"a": "x y"}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"a=x+y",
                ),
            ),
        ),
        _Case(
            "credentials-and-content-bytes",
            verb="delete",
            call={"content": b"\x00\xffraw"},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="DELETE http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"\x00\xffraw",
                ),
            ),
        ),
        _Case(
            "credentials-and-post-without-a-body",
            verb="post",
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-a-fragment-stays-off-the-wire",
            path="/echo-request?a=1#fragment",
            call={"params": {"b": 2}},
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/echo-request?a=1&b=2#fragment",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET http://127.0.0.1:<port>/echo-request?a=1&b=2 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-head",
            verb="head",
            path="/items/7",
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="HEAD",
                    url="http://127.0.0.1:<port>/items/7",
                    path="/items/7",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="HEAD http://127.0.0.1:<port>/items/7 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-options",
            verb="options",
            path="/items",
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=204,
                request=RequestInfo(
                    method="OPTIONS",
                    url="http://127.0.0.1:<port>/items",
                    path="/items",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="OPTIONS http://127.0.0.1:<port>/items HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-no-port",
            path="http://host/echo-request",
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET", url="http://host/echo-request", path="/echo-request", host="host"
                ),
                wire=_Wire(
                    line="GET http://host/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "host"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "credentials-and-another-port-kept",
            path="http://host:8080/echo-request",
            proxy_userinfo="user:pass@",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://host:8080/echo-request",
                    path="/echo-request",
                    host="host",
                ),
                wire=_Wire(
                    line="GET http://host:8080/echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "host:8080"),
                    ],
                    body=b"",
                ),
            ),
        ),
    ]


# --- Direct ---------------------------------------------------------------------------------


@pytest.mark.parametrize("case", _wire_cases(), ids=lambda case: case.id)
async def test_request_goes_out_as_pinned(base_url: str, case: _Case) -> None:
    client = HTTPClient(base_url=f"{base_url}{case.base_suffix}", **case.client)

    assert await _async_seen(client, case, base_url, [_port(base_url)]) == case.expected


@pytest.mark.parametrize("case", _wire_cases(), ids=lambda case: case.id)
def test_sync_request_goes_out_as_pinned(base_url: str, case: _Case) -> None:
    client = SyncHTTPClient(base_url=f"{base_url}{case.base_suffix}", **case.client)

    assert _sync_seen(client, case, base_url, [_port(base_url)]) == case.expected


async def _bearer() -> str:
    return "token"


def _sync_bearer() -> str:
    return "token"


async def test_a_bearer_auth_token_goes_out_as_pinned(base_url: str) -> None:
    case = _bearer_auth_case()
    client = HTTPClient(base_url=base_url, bearer_auth=_bearer)

    assert await _async_seen(client, case, base_url, [_port(base_url)]) == case.expected


def test_sync_a_bearer_auth_token_goes_out_as_pinned(base_url: str) -> None:
    case = _bearer_auth_case()
    client = SyncHTTPClient(base_url=base_url, bearer_auth=_sync_bearer)

    assert _sync_seen(client, case, base_url, [_port(base_url)]) == case.expected


async def test_without_a_base_url_an_absolute_url_goes_out_as_pinned(base_url: str) -> None:
    case = _no_base_url_case()

    assert await _async_seen(HTTPClient(), case, base_url, [_port(base_url)]) == case.expected


def test_sync_without_a_base_url_an_absolute_url_goes_out_as_pinned(base_url: str) -> None:
    case = _no_base_url_case()

    assert _sync_seen(SyncHTTPClient(), case, base_url, [_port(base_url)]) == case.expected


# --- json= -------------------------------------------------------------------------------------
# Values outside the plain `dict`/`list`/`str`/`int`/`float`/`bool`/`None` most bodies are made of.


def _nested_lists(levels: int) -> list[Any]:
    value: list[Any] = [1]
    for _ in range(levels - 1):
        value = [value]
    return value


def _json_body_cases() -> list[_JSONBodyCase]:
    return [
        _JSONBodyCase("dict-subclass", _DictSubclass({"b": 1, "a": 2}), b'{"a":2,"b":1}'),
        _JSONBodyCase("depth-65", _nested_lists(65), b"[" * 65 + b"1" + b"]" * 65),
        _JSONBodyCase(
            "nan-and-infinity", [float("nan"), float("inf"), float("-inf")], b"[null,null,null]"
        ),
    ]


def _json_error_cases() -> list[_JSONErrorCase]:
    return [
        _JSONErrorCase(
            "non-str-key",
            {1: "a"},
            TypeError,
            "unexpected type: 'int' object is not an instance of 'str'",
        ),
        _JSONErrorCase("int-beyond-64-bits", {"a": 2**64}, Exception, "JSON number out of range"),
        _JSONErrorCase(
            "lone-surrogate",
            {"a": "\ud800"},
            UnicodeEncodeError,
            "'utf-8' codec can't encode character '\\ud800' in position 0: surrogates not allowed",
        ),
    ]


@pytest.mark.parametrize("case", _json_body_cases(), ids=lambda case: case.id)
async def test_a_json_body_goes_out_as_pinned(base_url: str, case: _JSONBodyCase) -> None:
    async with HTTPClient(base_url=base_url) as client:
        response = await client.post("echo-request", json=case.json)
    seen = _seen(response, [_port(base_url)])

    assert seen.wire is not None
    assert seen.wire.body == case.body


@pytest.mark.parametrize("case", _json_body_cases(), ids=lambda case: case.id)
def test_sync_a_json_body_goes_out_as_pinned(base_url: str, case: _JSONBodyCase) -> None:
    with SyncHTTPClient(base_url=base_url) as client:
        response = client.post("echo-request", json=case.json)
    seen = _seen(response, [_port(base_url)])

    assert seen.wire is not None
    assert seen.wire.body == case.body


@pytest.mark.parametrize("case", _json_error_cases(), ids=lambda case: case.id)
async def test_a_json_body_that_cannot_be_written_raises(
    base_url: str, case: _JSONErrorCase
) -> None:
    async with HTTPClient(base_url=base_url) as client:
        with pytest.raises(case.error) as exc_info:
            await client.post("echo-request", json=case.json)

    assert (type(exc_info.value), str(exc_info.value)) == (case.error, case.message)


@pytest.mark.parametrize("case", _json_error_cases(), ids=lambda case: case.id)
def test_sync_a_json_body_that_cannot_be_written_raises(
    base_url: str, case: _JSONErrorCase
) -> None:
    with SyncHTTPClient(base_url=base_url) as client, pytest.raises(case.error) as exc_info:
        client.post("echo-request", json=case.json)

    assert (type(exc_info.value), str(exc_info.value)) == (case.error, case.message)


# --- TLS --------------------------------------------------------------------------------------


@pytest.mark.parametrize("case", _tls_cases(), ids=lambda case: case.id)
async def test_request_over_tls_goes_out_as_pinned(
    https_base_url: str, tls_ca_pem: bytes, case: _Case
) -> None:
    client = HTTPClient(base_url=https_base_url, root_certificates=[tls_ca_pem])
    seen = await _async_seen(client, case, https_base_url, [_port(https_base_url)])

    assert seen == case.expected


@pytest.mark.parametrize("case", _tls_cases(), ids=lambda case: case.id)
def test_sync_request_over_tls_goes_out_as_pinned(
    https_base_url: str, tls_ca_pem: bytes, case: _Case
) -> None:
    client = SyncHTTPClient(base_url=https_base_url, root_certificates=[tls_ca_pem])
    seen = _sync_seen(client, case, https_base_url, [_port(https_base_url)])

    assert seen == case.expected


# A body far bigger than a socket's send buffer, so sending it has to wait for the socket to
# drain, in plain HTTP and over TLS.
@pytest.mark.parametrize("server_url_fixture", ["base_url", "https_base_url"])
async def test_a_large_body_goes_out_whole(
    server_url_fixture: str, tls_ca_pem: bytes, request: pytest.FixtureRequest
) -> None:
    server_url: str = request.getfixturevalue(server_url_fixture)
    case = _large_body_case(server_url_fixture)
    client = HTTPClient(base_url=server_url, root_certificates=[tls_ca_pem])

    seen = await _async_seen(client, case, server_url, [_port(server_url)])

    assert seen.wire is not None
    assert seen.wire.body == _large_body()
    seen.wire.body = b""
    assert seen == case.expected


@pytest.mark.parametrize("server_url_fixture", ["base_url", "https_base_url"])
def test_sync_a_large_body_goes_out_whole(
    server_url_fixture: str, tls_ca_pem: bytes, request: pytest.FixtureRequest
) -> None:
    server_url: str = request.getfixturevalue(server_url_fixture)
    case = _large_body_case(server_url_fixture)
    client = SyncHTTPClient(base_url=server_url, root_certificates=[tls_ca_pem])

    seen = _sync_seen(client, case, server_url, [_port(server_url)])

    assert seen.wire is not None
    assert seen.wire.body == _large_body()
    seen.wire.body = b""
    assert seen == case.expected


# --- form= ---------------------------------------------------------------------------------------
# A multipart body's boundary is random: it's checked against reqwest's format (four 16-digit hex
# numbers joined by dashes), then written `<boundary>` wherever it appears.


def _boundary_masked(seen: _Seen) -> _Seen:
    """`seen` with the boundary its `Content-Type` names written `<boundary>` everywhere."""
    assert seen.wire is not None
    content_type = dict(seen.wire.headers)["Content-Type"]
    match = re.fullmatch(
        r"multipart/form-data; boundary=([0-9a-f]{16}(?:-[0-9a-f]{16}){3})", content_type
    )
    assert match is not None, content_type
    boundary = match[1]
    headers = [(name, value.replace(boundary, "<boundary>")) for name, value in seen.wire.headers]
    body = seen.wire.body.replace(boundary.encode(), b"<boundary>")
    return _Seen(seen.status, seen.request, _Wire(seen.wire.line, headers, body))


def _pinned_form(files: Path) -> dict[str, Any]:
    (files / "a.PNG").write_bytes(b"png")
    (files / "noext").write_bytes(b"no-ext")
    return {
        "text": "value",
        "number": 7,
        "flag": True,
        "empty": "",
        "a b/ü": "encoded",
        "bytes": b"\x00\xff",
        "json": {"a": 1},
        "file": ('q"uote\\ü.txt', b"file"),
        "typed": ("n.bin", b"typed", "Application/X-Type; Charset=UTF-8"),
        "path": files / "a.PNG",
        "no-extension": files / "noext",
        "repeat": ("1", "2"),
    }


def _form_seen(content_length: int, body: bytes) -> _Seen:
    return _Seen(
        status=200,
        request=RequestInfo(
            method="POST",
            url="http://127.0.0.1:<port>/echo-request",
            path="/echo-request",
            host="127.0.0.1",
        ),
        wire=_Wire(
            line="POST /echo-request HTTP/1.1",
            headers=[
                ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                ("Content-Length", str(content_length)),
                ("X-1", "1"),
                ("Accept", "*/*"),
                ("User-Agent", "python-lothc/<version>"),
                ("Accept-Encoding", "zstd,gzip,deflate,br"),
                ("Host", "127.0.0.1:<port>"),
            ],
            body=body,
        ),
    )


# Each part as reqwest writes it: a name that needs percent-encoding as `name*=utf-8''...`, a
# filename's `"` and `\` escaped (non-ASCII as is), a file's type from its extension (unknown:
# octet-stream), an explicit type as `mime` normalizes it, and `Content-Length` counted ahead.
def _pinned_form_seen() -> _Seen:
    return _form_seen(
        1967,
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="text"\r\n\r\nvalue\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="number"\r\n\r\n7\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="flag"\r\n\r\ntrue\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="empty"\r\n\r\n\r\n'
        b"--<boundary>\r\n"
        b"Content-Disposition: form-data; name*=utf-8''a%20b%2F%C3%BC\r\n\r\nencoded\r\n"
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="bytes"\r\n\r\n\x00\xff\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="json"\r\n'
        b"Content-Type: application/json\r\n\r\n"
        b'{"a": 1}\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="file"; filename="q\\"uote\\\\\xc3\xbc.txt"\r\n'
        b"Content-Type: text/plain\r\n\r\n"
        b"file\r\n"
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="typed"; filename="n.bin"\r\n'
        b"Content-Type: application/x-type; charset=utf-8\r\n\r\n"
        b"typed\r\n"
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="path"; filename="a.PNG"\r\n'
        b"Content-Type: image/png\r\n\r\n"
        b"png\r\n"
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="no-extension"; filename="noext"\r\n'
        b"Content-Type: application/octet-stream\r\n\r\n"
        b"no-ext\r\n"
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="repeat"\r\n\r\n1\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="repeat"\r\n\r\n2\r\n'
        b"--<boundary>--\r\n",
    )


async def test_a_form_goes_out_as_pinned(base_url: str, tmp_path: Path) -> None:
    case = _Case("form", "post", call={"form": _pinned_form(tmp_path), "headers": {"X-1": "1"}})

    seen = await _async_seen(HTTPClient(base_url=base_url), case, base_url, [_port(base_url)])

    assert _boundary_masked(seen) == _pinned_form_seen()


def test_sync_a_form_goes_out_as_pinned(base_url: str, tmp_path: Path) -> None:
    case = _Case("form", "post", call={"form": _pinned_form(tmp_path), "headers": {"X-1": "1"}})

    seen = _sync_seen(SyncHTTPClient(base_url=base_url), case, base_url, [_port(base_url)])

    assert _boundary_masked(seen) == _pinned_form_seen()


# No parts: an empty body, its length still sent, as reqwest sends it.
async def test_an_empty_form_goes_out_as_pinned(base_url: str) -> None:
    case = _Case("empty-form", "post", call={"form": {}, "headers": {"X-1": "1"}})

    seen = await _async_seen(HTTPClient(base_url=base_url), case, base_url, [_port(base_url)])

    assert _boundary_masked(seen) == _form_seen(0, b"")


def test_sync_an_empty_form_goes_out_as_pinned(base_url: str) -> None:
    case = _Case("empty-form", "post", call={"form": {}, "headers": {"X-1": "1"}})

    seen = _sync_seen(SyncHTTPClient(base_url=base_url), case, base_url, [_port(base_url)])

    assert _boundary_masked(seen) == _form_seen(0, b"")


def _streamed_form() -> dict[str, Any]:
    return {
        "text": "value",
        "file": ("f.txt", iter((b"one", b"", b"two"))),
        "typed": ("t.bin", iter((b"x",)), "x/y"),
        "empty": ("e.bin", iter(())),
    }


# A streamed part makes the length unknown: no `Content-Length`, and hyper's `Transfer-Encoding:
# chunked` last. `/echo-request` reports the body as it arrived, a chunk per piece of reqwest's
# multipart stream (each part's boundary line, headers, value, a chunk per streamed chunk, and
# closing CRLF, then the closing boundary), an empty piece none, then the empty last chunk.
def _streamed_form_seen() -> _Seen:
    return _Seen(
        status=200,
        request=RequestInfo(
            method="POST",
            url="http://127.0.0.1:<port>/echo-request",
            path="/echo-request",
            host="127.0.0.1",
        ),
        wire=_Wire(
            line="POST /echo-request HTTP/1.1",
            headers=[
                ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                ("X-1", "1"),
                ("Accept", "*/*"),
                ("User-Agent", "python-lothc/<version>"),
                ("Accept-Encoding", "zstd,gzip,deflate,br"),
                ("Host", "127.0.0.1:<port>"),
                ("Transfer-Encoding", "chunked"),
            ],
            body=(
                b"47\r\n--<boundary>\r\n\r\n"
                b'2F\r\nContent-Disposition: form-data; name="text"\r\n\r\n\r\n'
                b"5\r\nvalue\r\n"
                b"2\r\n\r\n\r\n"
                b"47\r\n--<boundary>\r\n\r\n"
                b'5B\r\nContent-Disposition: form-data; name="file"; filename="f.txt"\r\n'
                b"Content-Type: text/plain\r\n\r\n\r\n"
                b"3\r\none\r\n"
                b"3\r\ntwo\r\n"
                b"2\r\n\r\n\r\n"
                b"47\r\n--<boundary>\r\n\r\n"
                b'55\r\nContent-Disposition: form-data; name="typed"; filename="t.bin"\r\n'
                b"Content-Type: x/y\r\n\r\n\r\n"
                b"1\r\nx\r\n"
                b"2\r\n\r\n\r\n"
                b"47\r\n--<boundary>\r\n\r\n"
                b'6A\r\nContent-Disposition: form-data; name="empty"; filename="e.bin"\r\n'
                b"Content-Type: application/octet-stream\r\n\r\n\r\n"
                b"2\r\n\r\n\r\n"
                b"49\r\n--<boundary>--\r\n\r\n"
                b"0\r\n\r\n"
            ),
        ),
    )


async def test_a_form_with_a_streamed_part_goes_out_as_pinned(base_url: str) -> None:
    case = _Case("streamed-form", "post", call={"form": _streamed_form(), "headers": {"X-1": "1"}})

    seen = await _async_seen(HTTPClient(base_url=base_url), case, base_url, [_port(base_url)])

    assert _boundary_masked(seen) == _streamed_form_seen()


def test_sync_a_form_with_a_streamed_part_goes_out_as_pinned(base_url: str) -> None:
    case = _Case("streamed-form", "post", call={"form": _streamed_form(), "headers": {"X-1": "1"}})

    seen = _sync_seen(SyncHTTPClient(base_url=base_url), case, base_url, [_port(base_url)])

    assert _boundary_masked(seen) == _streamed_form_seen()


# --- Through an HTTP proxy --------------------------------------------------------------------


@pytest.mark.parametrize("case", _proxied_cases(), ids=lambda case: case.id)
async def test_request_to_an_http_proxy_goes_out_as_pinned(base_url: str, case: _Case) -> None:
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{case.proxy_userinfo}")
        client = HTTPClient(base_url=base_url, proxy=proxy_url, **case.client)
        seen = _with_proxy_wire(await _async_seen(client, case, base_url, ports), proxy, ports)

    assert seen == case.expected


@pytest.mark.parametrize("case", _proxied_cases(), ids=lambda case: case.id)
def test_sync_request_to_an_http_proxy_goes_out_as_pinned(base_url: str, case: _Case) -> None:
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{case.proxy_userinfo}")
        client = SyncHTTPClient(base_url=base_url, proxy=proxy_url, **case.client)
        seen = _with_proxy_wire(_sync_seen(client, case, base_url, ports), proxy, ports)

    assert seen == case.expected


# --- Through a CONNECT tunnel -----------------------------------------------------------------


def _tunnel_case_id(case: _TunnelCase) -> str:
    return case.id


@pytest.mark.parametrize("case", _tunnel_cases(), ids=_tunnel_case_id)
async def test_a_tunnel_goes_out_as_pinned(
    https_base_url: str, tls_ca_pem: bytes, case: _TunnelCase
) -> None:
    with serve_http_proxy() as proxy:
        ports = [_port(https_base_url), _port(proxy.url)]
        client = HTTPClient(
            base_url=https_base_url,
            root_certificates=[tls_ca_pem],
            proxy=proxy.url.replace("://", f"://{case.userinfo}"),
            **case.client,
        )
        seen = await _async_seen(client, _tunnelled_case(), https_base_url, ports)
        (connect,) = _taken(proxy, ports)

    assert (connect, seen) == case.expected


@pytest.mark.parametrize("case", _tunnel_cases(), ids=_tunnel_case_id)
def test_sync_a_tunnel_goes_out_as_pinned(
    https_base_url: str, tls_ca_pem: bytes, case: _TunnelCase
) -> None:
    with serve_http_proxy() as proxy:
        ports = [_port(https_base_url), _port(proxy.url)]
        client = SyncHTTPClient(
            base_url=https_base_url,
            root_certificates=[tls_ca_pem],
            proxy=proxy.url.replace("://", f"://{case.userinfo}"),
            **case.client,
        )
        seen = _sync_seen(client, _tunnelled_case(), https_base_url, ports)
        (connect,) = _taken(proxy, ports)

    assert (connect, seen) == case.expected


# --- Through SOCKS5 ---------------------------------------------------------------------------


def _socks_case_id(case: _SocksCase) -> str:
    return case.scheme + ("" if case.credentials is None else "-credentials")


def _socks_handshakes(handshakes: list[SocksHandshake], port: int) -> list[SocksHandshake]:
    return [
        SocksHandshake(
            h.methods, h.credentials, h.address_type, h.host, 0 if h.port == port else h.port
        )
        for h in handshakes
    ]


def _socks_proxy_url(case: _SocksCase, address: str) -> str:
    userinfo = "" if case.credentials is None else ":".join(case.credentials) + "@"
    return f"{case.scheme}://{userinfo}{address}"


@pytest.mark.parametrize("case", _socks_cases(), ids=_socks_case_id)
async def test_socks5_goes_out_as_pinned(base_url: str, case: _SocksCase) -> None:
    origin = base_url.replace("127.0.0.1", case.host)
    with serve_socks5_proxy(credentials=case.credentials) as proxy:
        client = HTTPClient(base_url=origin, proxy=_socks_proxy_url(case, proxy.address))
        seen = await _async_seen(client, _Case("socks"), origin, [_port(base_url)])
        handshakes = _socks_handshakes(proxy.handshakes, _port(base_url))

    assert (handshakes, seen) == case.expected


@pytest.mark.parametrize("case", _socks_cases(), ids=_socks_case_id)
def test_sync_socks5_goes_out_as_pinned(base_url: str, case: _SocksCase) -> None:
    origin = base_url.replace("127.0.0.1", case.host)
    with serve_socks5_proxy(credentials=case.credentials) as proxy:
        client = SyncHTTPClient(base_url=origin, proxy=_socks_proxy_url(case, proxy.address))
        seen = _sync_seen(client, _Case("socks"), origin, [_port(base_url)])
        handshakes = _socks_handshakes(proxy.handshakes, _port(base_url))

    assert (handshakes, seen) == case.expected


# --- Streaming verbs ------------------------------------------------------------------------------
# `stream_get`/`stream_post` return no `RequestInfo`: what's pinned is what `/echo-request` got.


@dataclass(slots=True)
class _Pinned[T]:
    """`case`, and what it's pinned to where that isn't a `_Seen`."""

    case: _Case
    expected: T


def _echoed(data: bytes, ports: list[int]) -> _Wire:
    """`/echo-request`'s answer as a `_Wire`."""
    echoed = json.loads(data)
    headers = [(name, value) for name, value in echoed["headers"]]
    return _masked_wire(_Wire(echoed["line"], headers, echoed["body"].encode("latin-1")), ports)


def _streamed_cases() -> list[_Pinned[_Wire]]:
    return [
        _Pinned(
            _Case(
                "stream-get",
                verb="stream_get",
                call={"params": {"a": "x y"}, "headers": {"X": "1"}},
            ),
            expected=_Wire(
                line="GET /echo-request?a=x+y HTTP/1.1",
                headers=[
                    ("X", "1"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=b"",
            ),
        ),
        _Pinned(
            _Case(
                "stream-get-auth-and-defaults",
                verb="stream_get",
                client={
                    "bearer_token": "token",
                    "default_headers": {"Accept": "a", "X-Default": "0"},
                },
            ),
            expected=_Wire(
                line="GET /echo-request HTTP/1.1",
                headers=[
                    ("Accept", "a"),
                    ("X-Default", "0"),
                    ("Authorization", "Bearer token"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=b"",
            ),
        ),
        _Pinned(
            _Case(
                "stream-post-json", verb="stream_post", call={"json": {"b": 1, "a": [1.5, None]}}
            ),
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Content-Type", "application/json"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "22"),
                ],
                body=b'{"a":[1.5,null],"b":1}',
            ),
        ),
        _Pinned(
            _Case("stream-post-data", verb="stream_post", call={"data": {"a": "x y"}}),
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Content-Type", "application/x-www-form-urlencoded"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "5"),
                ],
                body=b"a=x+y",
            ),
        ),
        _Pinned(
            _Case("stream-post-content", verb="stream_post", call={"content": b"\x00raw"}),
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "4"),
                ],
                body=b"\x00raw",
            ),
        ),
        _Pinned(
            _Case(
                "stream-post-request-hook-headers",
                verb="stream_post",
                client={"request_hook": _hook_headers, "default_headers": {"X-Default": "0"}},
                call={"json": {"a": 1}, "headers": {"X-1": "1"}},
            ),
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("X-Default", "hook"),
                    ("X-1", "hook"),
                    ("Content-Type", "hook"),
                    ("X-Hook", "hook"),
                    ("Authorization", "hook"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "7"),
                ],
                body=b'{"a":1}',
            ),
        ),
        _Pinned(
            _Case(
                "stream-get-redirected",
                verb="stream_get",
                path="/redirect-to?to=/echo-request",
                client={"bearer_token": "token"},
                call={"headers": {"X": "1"}},
            ),
            expected=_Wire(
                line="GET /echo-request HTTP/1.1",
                headers=[
                    ("Authorization", "Bearer token"),
                    ("X", "1"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=b"",
            ),
        ),
        _Pinned(
            _Case(
                "stream-post-redirected-by-308",
                verb="stream_post",
                path="/redirect-to?status=308&to=/echo-request",
                call={"json": {"a": 1}},
            ),
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Content-Type", "application/json"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Referer", "http://127.0.0.1:<port>/redirect-to?status=308&to=/echo-request"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Content-Length", "7"),
                ],
                body=b'{"a":1}',
            ),
        ),
        _Pinned(
            _Case(
                "stream-post-redirected-by-302",
                verb="stream_post",
                path="/redirect-to?status=302&to={other}echo-request",
                call={"json": {"a": 1}, "headers": {"Cookie": "c"}},
            ),
            expected=_Wire(
                line="GET /echo-request HTTP/1.1",
                headers=[
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Accept", "*/*"),
                    (
                        "Referer",
                        "http://127.0.0.1:<port>/redirect-to?status=302&to=http://localhost:<port>/echo-request",
                    ),
                    ("Host", "localhost:<port>"),
                ],
                body=b"",
            ),
        ),
    ]


async def _async_streamed(client: HTTPClient, case: _Case, base_url: str) -> _Wire:
    async with client:
        stream: Callable[..., AsyncIterator[bytes]] = getattr(client, case.verb)
        chunks = stream(_path(case, base_url), **case.call)
        return _echoed(b"".join([chunk async for chunk in chunks]), [_port(base_url)])


def _sync_streamed(client: SyncHTTPClient, case: _Case, base_url: str) -> _Wire:
    with client:
        stream: Callable[..., Iterator[bytes]] = getattr(client, case.verb)
        return _echoed(b"".join(stream(_path(case, base_url), **case.call)), [_port(base_url)])


@pytest.mark.parametrize("pinned", _streamed_cases(), ids=lambda pinned: pinned.case.id)
async def test_a_streamed_request_goes_out_as_pinned(base_url: str, pinned: _Pinned[_Wire]) -> None:
    client = HTTPClient(base_url=base_url, **pinned.case.client)

    assert await _async_streamed(client, pinned.case, base_url) == pinned.expected


@pytest.mark.parametrize("pinned", _streamed_cases(), ids=lambda pinned: pinned.case.id)
def test_sync_a_streamed_request_goes_out_as_pinned(base_url: str, pinned: _Pinned[_Wire]) -> None:
    client = SyncHTTPClient(base_url=base_url, **pinned.case.client)

    assert _sync_streamed(client, pinned.case, base_url) == pinned.expected


# --- Requests that can't be built ----------------------------------------------------------------
# Two faults each: which one is raised, with or without a `request_hook=` (which once changed it,
# as it built the `RequestInfo` the hook is shown).


def _unbuildable_cases() -> list[_Pinned[type[BaseException]]]:
    unsupported_query = {"a": [[1, 2]]}
    bad_header = {"x-bad": "bad\n"}
    missing_file = {"f": Path("missing-file")}
    return [
        _Pinned[type[BaseException]](
            _Case(
                "bad-header-unsupported-query",
                call={"headers": bad_header, "params": unsupported_query},
            ),
            expected=ValueError,
        ),
        _Pinned[type[BaseException]](
            _Case(
                "missing-file-unsupported-query",
                "post",
                call={"form": missing_file, "params": unsupported_query},
            ),
            expected=FileNotFoundError,
        ),
        _Pinned[type[BaseException]](
            _Case("bad-header-no-host", path="unix:/x", call={"headers": bad_header}),
            expected=ValueError,
        ),
        _Pinned[type[BaseException]](
            _Case(
                "stream-bad-header-unsupported-query",
                "stream_get",
                call={"headers": bad_header, "params": unsupported_query},
            ),
            expected=ValueError,
        ),
        _Pinned[type[BaseException]](
            _Case(
                "stream-missing-file-unsupported-query",
                "stream_post",
                call={"form": missing_file, "params": unsupported_query},
            ),
            expected=FileNotFoundError,
        ),
    ]


async def _async_sent(client: HTTPClient, case: _Case, base_url: str) -> None:
    send: Callable[..., Any] = getattr(client, case.verb)
    if case.verb.startswith("stream"):
        _ = [chunk async for chunk in send(_path(case, base_url), **case.call)]
    else:
        await send(_path(case, base_url), **case.call)


def _sync_sent(client: SyncHTTPClient, case: _Case, base_url: str) -> None:
    send: Callable[..., Any] = getattr(client, case.verb)
    if case.verb.startswith("stream"):
        _ = list(send(_path(case, base_url), **case.call))
    else:
        send(_path(case, base_url), **case.call)


@pytest.mark.parametrize("request_hook", [None, _hook_headers], ids=["no-hook", "hook"])
@pytest.mark.parametrize("pinned", _unbuildable_cases(), ids=lambda pinned: pinned.case.id)
async def test_a_request_that_cannot_be_built_raises_as_pinned(
    base_url: str, pinned: _Pinned[type[BaseException]], request_hook: _RequestHookFactory | None
) -> None:
    async with HTTPClient(base_url=base_url, request_hook=request_hook) as client:
        with pytest.raises((ValueError, OSError, HTTPTransportError)) as raised:
            await _async_sent(client, pinned.case, base_url)

    assert raised.type is pinned.expected


@pytest.mark.parametrize("request_hook", [None, _hook_headers], ids=["no-hook", "hook"])
@pytest.mark.parametrize("pinned", _unbuildable_cases(), ids=lambda pinned: pinned.case.id)
def test_sync_a_request_that_cannot_be_built_raises_as_pinned(
    base_url: str, pinned: _Pinned[type[BaseException]], request_hook: _RequestHookFactory | None
) -> None:
    with (
        SyncHTTPClient(base_url=base_url, request_hook=request_hook) as client,
        pytest.raises((ValueError, OSError, HTTPTransportError)) as raised,
    ):
        _sync_sent(client, pinned.case, base_url)

    assert raised.type is pinned.expected


# --- Redirects -----------------------------------------------------------------------------------
# What the last hop's `/echo-request` received, the hops before it having shaped it (method and
# body kept or dropped, credentials dropped across origins, `Referer`), and the first URL's
# `RequestInfo`.


def _hop_seen(response: Any, ports: list[int]) -> _Seen:  # noqa: ANN401 — either client's `Response`
    wire = _echoed(response.data, ports) if response.status == 200 else None
    return _Seen(response.status, _masked_request(response.request, ports), wire)


def _redirect_cases() -> list[_Case]:
    return [
        _Case(
            "redirect-same-origin",
            path="/redirect-to?to=/echo-request",
            client={"bearer_token": "token"},
            call={"headers": {"Cookie": "c", "X-1": "1", "Referer": "referer"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Bearer token"),
                        ("Cookie", "c"),
                        ("X-1", "1"),
                        ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-to-another-origin",
            path="/redirect-to?to={other}echo-request",
            client={"bearer_token": "token"},
            call={
                "headers": {
                    "Cookie": "c",
                    "X-1": "1",
                    "Proxy-Authorization": "p",
                    "WWW-Authenticate": "w",
                    "Cookie2": "c2",
                }
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("X-1", "1"),
                        ("Accept", "*/*"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/echo-request",
                        ),
                        ("Host", "localhost:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-on-within-another-origin",
            path="/redirect-to?to={other}redirect-to%3Fto%3D/echo-request",
            client={"basic_auth": ("user", "pass")},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/redirect-to%3Fto%3D/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Referer", "http://localhost:<port>/redirect-to?to=/echo-request"),
                        ("Host", "localhost:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-there-and-back",
            path="/redirect-to?to={other}redirect-to%3Fto%3D{base_url}echo-request",
            client={"bearer_token": "token"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/redirect-to%3Fto%3Dhttp://127.0.0.1:<port>/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        (
                            "Referer",
                            "http://localhost:<port>/redirect-to?to=http://127.0.0.1:<port>/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-twice",
            path="/redirect-to?to=/redirect-to%3Fto%3D/echo-request",
            call={"params": {"a": 1}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=/redirect-to%3Fto%3D/echo-request&a=1",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-relative-path",
            path="/redirect-to?to=echo-request%3Fq%3D1",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=echo-request%3Fq%3D1",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request?q=1 HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Referer", "http://127.0.0.1:<port>/redirect-to?to=echo-request%3Fq%3D1"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-protocol-relative",
            path="/redirect-to?to={origin}echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=//127.0.0.1:<port>/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?to=//127.0.0.1:<port>/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-with-a-fragment",
            path="/redirect-to?to=/echo-request%23fragment",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=/echo-request%23fragment",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?to=/echo-request%23fragment",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-from-userinfo-in-the-url",
            path="{userinfo_base_url}redirect-to?to=/echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYXNz"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-keeps-defaults-and-overrides",
            path="/redirect-to?to=/echo-request",
            client={"default_headers": {"X-Default": "0", "Accept": "a"}, "user_agent": "ua"},
            call={"headers": {"Accept-Encoding": "identity", "Host": "host"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("X-Default", "0"),
                        ("Accept", "a"),
                        ("Accept-Encoding", "identity"),
                        ("Host", "host"),
                        ("User-Agent", "ua"),
                        ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-post-json-302",
            verb="post",
            path="/redirect-to?status=302&to=/echo-request",
            call={"json": {"a": 1}, "headers": {"Content-Encoding": "identity", "X-1": "1"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("User-Agent", "python-lothc/<version>"),
                        ("X-1", "1"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Accept", "*/*"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-post-data-301",
            verb="post",
            path="/redirect-to?status=301&to=/echo-request",
            call={"data": {"a": "b"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=301&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=301&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-post-json-303",
            verb="post",
            path="/redirect-to?status=303&to=/echo-request",
            call={"json": _ItemStruct(item_id=1)},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-put-303",
            verb="put",
            path="/redirect-to?status=303&to=/echo-request",
            call={"content": b"body", "headers": {"Content-Type": "text/plain"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-put-302",
            verb="put",
            path="/redirect-to?status=302&to=/echo-request",
            call={"content": "body"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PUT /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "4"),
                    ],
                    body=b"body",
                ),
            ),
        ),
        _Case(
            "redirect-patch-307",
            verb="patch",
            path="/redirect-to?status=307&to=/echo-request",
            call={"json": [1, 2]},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PATCH",
                    url="http://127.0.0.1:<port>/redirect-to?status=307&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PATCH /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/json"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=307&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "5"),
                    ],
                    body=b"[1,2]",
                ),
            ),
        ),
        _Case(
            "redirect-post-data-308",
            verb="post",
            path="/redirect-to?status=308&to=/echo-request",
            call={"data": {"a": "b"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=308&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "application/x-www-form-urlencoded"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=308&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "3"),
                    ],
                    body=b"a=b",
                ),
            ),
        ),
        _Case(
            "redirect-delete-301",
            verb="delete",
            path="/redirect-to?status=301&to=/echo-request",
            call={"content": b"x"},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="http://127.0.0.1:<port>/redirect-to?status=301&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="DELETE /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=301&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                        ("Content-Length", "1"),
                    ],
                    body=b"x",
                ),
            ),
        ),
        _Case(
            "redirect-post-empty-307",
            verb="post",
            path="/redirect-to?status=307&to=/echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=307&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=307&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _Case(
            "redirect-download",
            verb="download",
            path="/redirect-to?to=/echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="GET",
                    url="http://127.0.0.1:<port>/redirect-to?to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
    ]


async def _async_hop_seen(client: HTTPClient, case: _Case, base_url: str) -> _Seen:
    async with client:
        send: Callable[..., Awaitable[Any]] = getattr(client, case.verb)
        response = await send(_path(case, base_url), **case.call)
    return _hop_seen(response, [_port(base_url)])


def _sync_hop_seen(client: SyncHTTPClient, case: _Case, base_url: str) -> _Seen:
    with client:
        send: Callable[..., Any] = getattr(client, case.verb)
        response = send(_path(case, base_url), **case.call)
    return _hop_seen(response, [_port(base_url)])


@pytest.mark.parametrize("case", _redirect_cases(), ids=lambda case: case.id)
async def test_a_redirect_is_followed_as_pinned(base_url: str, case: _Case) -> None:
    client = HTTPClient(base_url=base_url, **case.client)

    assert await _async_hop_seen(client, case, base_url) == case.expected


@pytest.mark.parametrize("case", _redirect_cases(), ids=lambda case: case.id)
def test_sync_a_redirect_is_followed_as_pinned(base_url: str, case: _Case) -> None:
    client = SyncHTTPClient(base_url=base_url, **case.client)

    assert _sync_hop_seen(client, case, base_url) == case.expected


# --- sse() ---------------------------------------------------------------------------------------
# `sse()`'s own headers around the caller's: `accept` first (displacing a default one), then auth
# and `headers=`, then `last-event-id` on the reconnect `/echo-request-sse` forces. Each event is
# that connection's request line and headers, its `key=` written `key`.


def _sse_wire(data: dict[str, Any], key: str, ports: list[int]) -> _Wire:
    headers = [(name, value) for name, value in data["headers"]]
    return _masked_wire(_Wire(data["line"].replace(key, "key"), headers), ports)


def _sse_client_settings() -> dict[str, Any]:
    return {
        "bearer_token": "token",
        "default_headers": {"Accept": "accept", "X-Default": "0", "Last-Event-ID": "default"},
    }


def _sse_expected() -> list[tuple[str, _Wire]]:
    return [
        (
            "1",
            _Wire(
                line="GET /echo-request-sse?key=key HTTP/1.1",
                headers=[
                    ("Last-Event-Id", "default"),
                    ("X-Default", "0"),
                    ("Accept", "text/event-stream"),
                    ("Authorization", "Bearer token"),
                    ("X-1", "1"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=b"",
            ),
        ),
        (
            "2",
            _Wire(
                line="GET /echo-request-sse?key=key HTTP/1.1",
                headers=[
                    ("X-Default", "0"),
                    ("Accept", "text/event-stream"),
                    ("Authorization", "Bearer token"),
                    ("X-1", "1"),
                    ("Last-Event-Id", "1"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=b"",
            ),
        ),
    ]


async def test_sse_goes_out_as_pinned(base_url: str, server_key: str) -> None:
    async with HTTPClient(base_url=base_url, **_sse_client_settings()) as client:
        events = client.sse(
            "echo-request-sse",
            params={"key": server_key},
            headers={"X-1": "1"},
            reconnect_delay=0,
            into=dict,
        )
        seen = [
            (event.id, _sse_wire(event.data, server_key, [_port(base_url)]))
            async for event in events
        ]

    assert seen == _sse_expected()


def test_sync_sse_goes_out_as_pinned(base_url: str, server_key: str) -> None:
    with SyncHTTPClient(base_url=base_url, **_sse_client_settings()) as client:
        events = client.sse(
            "echo-request-sse",
            params={"key": server_key},
            headers={"X-1": "1"},
            reconnect_delay=0,
            into=dict,
        )
        seen = [
            (event.id, _sse_wire(event.data, server_key, [_port(base_url)])) for event in events
        ]

    assert seen == _sse_expected()


# --- Redirects and retries through an HTTP proxy -------------------------------------------------
# The proxy sees every hop and every attempt (another host needs no DNS there, since the proxy
# sends everything to the test server's port). A run's own `/status-then-ok` key is written `key`.


def _taken_without_key(proxy: HTTPProxy, ports: list[int], key: str) -> list[_Wire]:
    return [
        _Wire(
            wire.line.replace(key, "key"),
            [(name, value.replace(key, "key")) for name, value in wire.headers],
            wire.body,
        )
        for wire in _taken(proxy, ports)
    ]


def _proxied_redirect_cases() -> list[_Pinned[tuple[_Seen, list[_Wire]]]]:
    return [
        _Pinned(
            _Case(
                "redirect-same-origin",
                path="/redirect-to?to=/echo-request",
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line="GET http://127.0.0.1:<port>/redirect-to?to=/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-to-another-host",
                path="/redirect-to?to=http://other.test/echo-request",
                client={"bearer_token": "token"},
                call={"headers": {"Cookie": "c", "X-1": "1"}},
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=http://other.test/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?"
                            "to=http://other.test/echo-request HTTP/1.1"
                        ),
                        headers=[
                            ("Authorization", "Bearer token"),
                            ("Cookie", "c"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://other.test/echo-request HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=http://other.test/echo-request",
                            ),
                            ("Host", "other.test"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-post-json-302",
                verb="post",
                path="/redirect-to?status=302&to=/echo-request",
                call={"json": {"a": 1}},
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "POST http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                            ),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-head-303",
                verb="head",
                path="/redirect-to?status=303&to=/items/7",
                call={"headers": {"Content-Type": "text/plain"}},
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="HEAD",
                        url="http://127.0.0.1:<port>/redirect-to?status=303&to=/items/7",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "HEAD http://127.0.0.1:<port>/redirect-to?status=303&to=/items/7 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Content-Type", "text/plain"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="HEAD http://127.0.0.1:<port>/items/7 HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?status=303&to=/items/7",
                            ),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-same-origin-with-credentials",
                path="/redirect-to?to=/echo-request",
                proxy_userinfo="user:pass@",
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line="GET http://127.0.0.1:<port>/redirect-to?to=/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Referer", "http://127.0.0.1:<port>/redirect-to?to=/echo-request"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-to-another-host-with-credentials",
                path="/redirect-to?to=http://other.test/echo-request",
                client={"bearer_token": "token"},
                call={"headers": {"Cookie": "c", "X-1": "1"}},
                proxy_userinfo="user:pass@",
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=http://other.test/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?"
                            "to=http://other.test/echo-request HTTP/1.1"
                        ),
                        headers=[
                            ("Authorization", "Bearer token"),
                            ("Cookie", "c"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://other.test/echo-request HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=http://other.test/echo-request",
                            ),
                            ("Host", "other.test"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-post-json-302-with-credentials",
                verb="post",
                path="/redirect-to?status=302&to=/echo-request",
                call={"json": {"a": 1}},
                proxy_userinfo="user:pass@",
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "POST http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                            ),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "redirect-head-303-with-credentials",
                verb="head",
                path="/redirect-to?status=303&to=/items/7",
                call={"headers": {"Content-Type": "text/plain"}},
                proxy_userinfo="user:pass@",
            ),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="HEAD",
                        url="http://127.0.0.1:<port>/redirect-to?status=303&to=/items/7",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "HEAD http://127.0.0.1:<port>/redirect-to?status=303&to=/items/7 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Content-Type", "text/plain"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="HEAD http://127.0.0.1:<port>/items/7 HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?status=303&to=/items/7",
                            ),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
    ]


@pytest.mark.parametrize("pinned", _proxied_redirect_cases(), ids=lambda pinned: pinned.case.id)
async def test_every_hop_to_an_http_proxy_goes_out_as_pinned(
    base_url: str, pinned: _Pinned[tuple[_Seen, list[_Wire]]]
) -> None:
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{pinned.case.proxy_userinfo}")
        client = HTTPClient(base_url=base_url, proxy=proxy_url, **pinned.case.client)
        seen = await _async_seen(client, pinned.case, base_url, ports), _taken(proxy, ports)

    assert seen == pinned.expected


@pytest.mark.parametrize("pinned", _proxied_redirect_cases(), ids=lambda pinned: pinned.case.id)
def test_sync_every_hop_to_an_http_proxy_goes_out_as_pinned(
    base_url: str, pinned: _Pinned[tuple[_Seen, list[_Wire]]]
) -> None:
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{pinned.case.proxy_userinfo}")
        client = SyncHTTPClient(base_url=base_url, proxy=proxy_url, **pinned.case.client)
        seen = _sync_seen(client, pinned.case, base_url, ports), _taken(proxy, ports)

    assert seen == pinned.expected


def _retried_cases() -> list[_Pinned[tuple[int, list[_Wire]]]]:
    """`{key}` is each run's own `/status-then-ok` key, its first attempt failing. Pinned: the
    status (a stream's chunk count), then every request the proxy saw."""
    retries: dict[str, Any] = {"max_retries": 1, "backoff_base": 0.001}
    return [
        _Pinned(
            _Case("retried-get", path="/status-then-ok?key={key}&fail_times=1", client=retries),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-put-with-auth",
                verb="put",
                path="/status-then-ok?key={key}&fail_times=1",
                client={**retries, "bearer_token": "token"},
                call={"content": b"body", "headers": {"X-1": "1"}},
            ),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "PUT http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Authorization", "Bearer token"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "4"),
                        ],
                        body=b"body",
                    ),
                    _Wire(
                        line=(
                            "PUT http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Authorization", "Bearer token"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "4"),
                        ],
                        body=b"body",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-post-json",
                verb="post",
                path="/status-then-ok?key={key}&fail_times=1",
                client={**retries, "retry_methods": {"POST"}},
                call={"json": {"a": 1}},
            ),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "POST http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                    _Wire(
                        line=(
                            "POST http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-head",
                verb="head",
                path="/status-then-ok?key={key}&fail_times=1",
                client=retries,
            ),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "HEAD http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "HEAD http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-after-a-redirect",
                path="/redirect-to?to=/status-then-ok%3Fkey%3D{key}%26fail_times%3D1",
                client=retries,
            ),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?"
                            "to=/status-then-ok%3Fkey%3Dkey%26fail_times%3D1 HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=/status-then-ok%3Fkey%3Dkey%26fail_times%3D1",
                            ),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?"
                            "to=/status-then-ok%3Fkey%3Dkey%26fail_times%3D1 HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=/status-then-ok%3Fkey%3Dkey%26fail_times%3D1",
                            ),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-by-a-retry-after",
                path="/status-then-ok?key={key}&fail_times=1&status=429",
                client=retries,
            ),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1&"
                            "status=429 HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1&"
                            "status=429 HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-stream-get",
                verb="stream_get",
                path="/status-then-ok?key={key}&fail_times=1",
                client=retries,
            ),
            expected=(
                1,
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-with-request-hook-headers",
                verb="post",
                path="/status-then-ok?key={key}&fail_times=1",
                client={**retries, "retry_methods": {"POST"}, "request_hook": _hook_headers},
                call={"json": {"a": 1}, "headers": {"X-1": "1"}},
            ),
            expected=(
                200,
                [
                    _Wire(
                        line=(
                            "POST http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("X-1", "hook"),
                            ("Content-Type", "hook"),
                            ("X-Hook", "hook"),
                            ("X-Default", "hook"),
                            ("Authorization", "hook"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                    _Wire(
                        line=(
                            "POST http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("X-1", "hook"),
                            ("Content-Type", "hook"),
                            ("X-Hook", "hook"),
                            ("X-Default", "hook"),
                            ("Authorization", "hook"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                ],
            ),
        ),
        _Pinned(
            _Case(
                "retried-stream-get-with-request-hook-headers",
                verb="stream_get",
                path="/status-then-ok?key={key}&fail_times=1",
                client={**retries, "request_hook": _hook_headers},
            ),
            expected=(
                1,
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("X-Hook", "hook"),
                            ("X-Default", "hook"),
                            ("X-1", "hook"),
                            ("Authorization", "hook"),
                            ("Content-Type", "hook"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/status-then-ok?key=key&fail_times=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("X-Hook", "hook"),
                            ("X-Default", "hook"),
                            ("X-1", "hook"),
                            ("Authorization", "hook"),
                            ("Content-Type", "hook"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
    ]


def _keyed_path(case: _Case, base_url: str, key: str) -> str:
    return _path(_Case(case.id, path=case.path.replace("{key}", key)), base_url)


async def _async_attempts(client: HTTPClient, case: _Case, path: str) -> int:
    async with client:
        if case.verb == "stream_get":
            return len([chunk async for chunk in client.stream_get(path)])
        send: Callable[..., Awaitable[Any]] = getattr(client, case.verb)
        return (await send(path, **case.call)).status


def _sync_attempts(client: SyncHTTPClient, case: _Case, path: str) -> int:
    with client:
        if case.verb == "stream_get":
            return len(list(client.stream_get(path)))
        send: Callable[..., Any] = getattr(client, case.verb)
        return send(path, **case.call).status


@pytest.mark.parametrize("pinned", _retried_cases(), ids=lambda pinned: pinned.case.id)
async def test_every_attempt_to_an_http_proxy_goes_out_as_pinned(
    base_url: str, server_key: str, pinned: _Pinned[tuple[int, list[_Wire]]]
) -> None:
    path = _keyed_path(pinned.case, base_url, server_key)
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        client = HTTPClient(base_url=base_url, proxy=proxy.url, **pinned.case.client)
        seen = (
            await _async_attempts(client, pinned.case, path),
            _taken_without_key(proxy, ports, server_key),
        )

    assert seen == pinned.expected


@pytest.mark.parametrize("pinned", _retried_cases(), ids=lambda pinned: pinned.case.id)
def test_sync_every_attempt_to_an_http_proxy_goes_out_as_pinned(
    base_url: str, server_key: str, pinned: _Pinned[tuple[int, list[_Wire]]]
) -> None:
    path = _keyed_path(pinned.case, base_url, server_key)
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        client = SyncHTTPClient(base_url=base_url, proxy=proxy.url, **pinned.case.client)
        seen = (
            _sync_attempts(client, pinned.case, path),
            _taken_without_key(proxy, ports, server_key),
        )

    assert seen == pinned.expected


# --- More form= bodies ---------------------------------------------------------------------------
# Every boundary is written `<boundary>`; a form with a streamed part goes out chunked, and
# `/echo-request` reports its body as it arrived, every chunk's size line included.


@dataclass(frozen=True, slots=True)
class _FormFile:
    """A file in `form_files`, put into a form when its case runs: its `Path`, or with `opened` the
    file open for reading (a named `BufferedIOBase`)."""

    name: str
    opened: bool = False


@dataclass(frozen=True, slots=True)
class _Buffered:
    """An unnamed in-memory stream (`io.BytesIO`), made afresh for each run: one read consumes
    it."""

    content: bytes


@dataclass(frozen=True, slots=True)
class _Chunks:
    """A streamed part's chunks, made an iterator afresh for each run."""

    chunks: tuple[bytes, ...]


@dataclass(frozen=True, slots=True)
class _AsyncChunks:
    """`_Chunks` as an async generator, for an async client only."""

    chunks: tuple[bytes, ...]


async def _async_chunks(chunks: tuple[bytes, ...]) -> AsyncIterator[bytes]:
    for chunk in chunks:
        yield chunk


@dataclass(slots=True)
class _FormCase[T]:
    id: str
    # `_FormFile`s, `_Buffered`s and `_Chunks` become real when the case runs (`_resolved`).
    form: dict[str, Any]
    verb: str = "post"
    path: str = "/echo-request"
    call: dict[str, Any] = field(default_factory=dict[str, Any])
    client: dict[str, Any] = field(default_factory=dict[str, Any])
    expected: T = field(kw_only=True)


@pytest.fixture(name="form_files")
def _form_files(tmp_path: Path) -> Path:
    files = {
        "a.txt": b"text-file",
        "noext": b"no-ext",
        "a.PNG": b"png",
        "a.weirdext": b"weird",
        "empty.json": b"",
    }
    for name, content in files.items():
        (tmp_path / name).write_bytes(content)
    return tmp_path


def _resolved(value: object, files: Path, stack: ExitStack) -> object:
    """`value` with every `_FormFile`/`_Buffered`/`_Chunks` in it made real, files opened on
    `stack`."""
    match value:
        case _FormFile(name=name, opened=True):
            return stack.enter_context((files / name).open("rb"))
        case _FormFile(name=name):
            return files / name
        case _Buffered(content=content):
            return io.BytesIO(content)
        case _Chunks(chunks=chunks):
            return iter(chunks)
        case _AsyncChunks(chunks=chunks):
            return _async_chunks(chunks)
        case tuple():
            items = cast("tuple[object, ...]", value)
            return tuple(_resolved(item, files, stack) for item in items)
        case _:
            return value


def _form_call[T](case: _FormCase[T], files: Path, stack: ExitStack) -> _Case:
    form = {name: _resolved(value, files, stack) for name, value in case.form.items()}
    return _Case(case.id, case.verb, case.path, {**case.call, "form": form}, case.client)


def _boundaries_masked_wire(wire: _Wire) -> _Wire:
    pattern = r"\b[0-9a-f]{16}(?:-[0-9a-f]{16}){3}\b"
    headers = [(name, re.sub(pattern, "<boundary>", value)) for name, value in wire.headers]
    return _Wire(wire.line, headers, re.sub(pattern.encode(), b"<boundary>", wire.body))


def _boundaries_masked(seen: _Seen) -> _Seen:
    wire = None if seen.wire is None else _boundaries_masked_wire(seen.wire)
    return _Seen(seen.status, seen.request, wire)


def _form_parts_by_kind() -> dict[str, Any]:
    return {
        "file-tuple": ("n.txt", b"x"),
        "file-tuple-with-type": ("n.bin", b"y", "Application/X-Foo; Charset=UTF-8"),
        "file-tuple-without-extension": ("noext", b"z"),
        "path-tuple": ("given.png", _FormFile("a.txt")),
        "path-tuple-with-type": ("given.txt", _FormFile("a.txt"), "text/x-c"),
        "path-with-type": (_FormFile("a.txt"), "image/gif"),
        "path": _FormFile("a.txt"),
        "path-without-extension": _FormFile("noext"),
        "path-uppercase-extension": _FormFile("a.PNG"),
        "path-unknown-extension": _FormFile("a.weirdext"),
        "empty-path": _FormFile("empty.json"),
        "named-stream": _FormFile("a.txt", opened=True),
        "unnamed-stream": _Buffered(b"buffered"),
    }


def _form_cases() -> list[_FormCase[_Seen]]:
    redirect = "/redirect-to?status={}&to=/echo-request"
    streamed = {"f": ("f.bin", _Chunks((b"1",)))}
    return [
        _FormCase(
            "bytes",
            {"b": b"\x00\xff\r\n--", "empty": b""},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "317"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="b"\r\n'
                        b"\r\n"
                        b"\x00\xff\r\n"
                        b"--\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="empty"\r\n'
                        b"\r\n"
                        b"\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "files",
            _form_parts_by_kind(),
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "2432"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="file-tuple"; filename="n.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"x\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="file-tuple-with-type"; '
                        b'filename="n.bin"\r\n'
                        b"Content-Type: application/x-foo; charset=utf-8\r\n"
                        b"\r\n"
                        b"y\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; "
                        b'name="file-tuple-without-extension"; filename="noext"\r\n'
                        b"\r\n"
                        b"z\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-tuple"; '
                        b'filename="given.png"\r\n'
                        b"Content-Type: image/png\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-tuple-with-type"; '
                        b'filename="given.txt"\r\n'
                        b"Content-Type: text/x-c\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-with-type"; '
                        b'filename="a.txt"\r\n'
                        b"Content-Type: image/gif\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path"; filename="a.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-without-extension"; '
                        b'filename="noext"\r\n'
                        b"Content-Type: application/octet-stream\r\n"
                        b"\r\n"
                        b"no-ext\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-uppercase-extension"; '
                        b'filename="a.PNG"\r\n'
                        b"Content-Type: image/png\r\n"
                        b"\r\n"
                        b"png\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-unknown-extension"; '
                        b'filename="a.weirdext"\r\n'
                        b"Content-Type: application/octet-stream\r\n"
                        b"\r\n"
                        b"weird\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="empty-path"; '
                        b'filename="empty.json"\r\n'
                        b"Content-Type: application/json\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="named-stream"; filename="a.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="unnamed-stream"\r\n'
                        b"\r\n"
                        b"buffered\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "files-without-type-inference",
            _form_parts_by_kind(),
            call={"infer_mime_type_from_file_extension": False},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "2381"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="file-tuple"; filename="n.txt"\r\n'
                        b"\r\n"
                        b"x\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="file-tuple-with-type"; '
                        b'filename="n.bin"\r\n'
                        b"Content-Type: application/x-foo; charset=utf-8\r\n"
                        b"\r\n"
                        b"y\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; "
                        b'name="file-tuple-without-extension"; filename="noext"\r\n'
                        b"\r\n"
                        b"z\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-tuple"; '
                        b'filename="given.png"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-tuple-with-type"; '
                        b'filename="given.txt"\r\n'
                        b"Content-Type: text/x-c\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-with-type"; '
                        b'filename="a.txt"\r\n'
                        b"Content-Type: image/gif\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path"; filename="a.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-without-extension"; '
                        b'filename="noext"\r\n'
                        b"Content-Type: application/octet-stream\r\n"
                        b"\r\n"
                        b"no-ext\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-uppercase-extension"; '
                        b'filename="a.PNG"\r\n'
                        b"Content-Type: image/png\r\n"
                        b"\r\n"
                        b"png\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="path-unknown-extension"; '
                        b'filename="a.weirdext"\r\n'
                        b"Content-Type: application/octet-stream\r\n"
                        b"\r\n"
                        b"weird\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="empty-path"; '
                        b'filename="empty.json"\r\n'
                        b"Content-Type: application/json\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="named-stream"; filename="a.txt"\r\n'
                        b"\r\n"
                        b"text-file\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="unnamed-stream"\r\n'
                        b"\r\n"
                        b"buffered\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "names-needing-encoding",
            {
                "a b": "1",
                'q"t': "2",
                "pc%": "3",
                "ü中": "4",
                "sl/ash": "5",
                "ok-_.~!$&'()*+,;=:@": "6",
                "": "7",
                "c\r\nr": "8",
                "#?{}<>`": "9",
                "nul\x00": "10",
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "1384"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''a%20b\r\n"
                        b"\r\n"
                        b"1\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''q%22t\r\n"
                        b"\r\n"
                        b"2\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''pc%25\r\n"
                        b"\r\n"
                        b"3\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''%C3%BC%E4%B8%AD\r\n"
                        b"\r\n"
                        b"4\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''sl%2Fash\r\n"
                        b"\r\n"
                        b"5\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="ok-_.~!$&\'()*+,;=:@"\r\n'
                        b"\r\n"
                        b"6\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name=""\r\n'
                        b"\r\n"
                        b"7\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''c%0D%0Ar\r\n"
                        b"\r\n"
                        b"8\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''%23%3F%7B%7D%3C%3E%60\r\n"
                        b"\r\n"
                        b"9\r\n"
                        b"--<boundary>\r\n"
                        b"Content-Disposition: form-data; name*=utf-8''nul%00\r\n"
                        b"\r\n"
                        b"10\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "filenames-needing-escapes",
            {"f": ('q"uote\\back\r\nnl ü.txt', b"x"), "empty": ("", b"y")},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "391"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="f"; '
                        b'filename="q\\"uote\\\\back\\\r\\\nnl \xc3\xbc.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"x\r\n"
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="empty"; filename=""\r\n'
                        b"\r\n"
                        b"y\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "auth-defaults-and-headers",
            {"a": "b"},
            call={"headers": {"X-1": "1", "Accept": "accept"}},
            client={"bearer_token": "token", "default_headers": {"X-Default": "0"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "191"),
                        ("X-Default", "0"),
                        ("Authorization", "Bearer token"),
                        ("X-1", "1"),
                        ("Accept", "accept"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="a"\r\n'
                        b"\r\n"
                        b"b\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "a-default-content-type-replaces-the-forms",
            {"a": "b"},
            client={"default_headers": {"Content-Type": "default", "X-Default": "0"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "default"),
                        ("Content-Length", "191"),
                        ("X-Default", "0"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="a"\r\n'
                        b"\r\n"
                        b"b\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "a-content-type-header-replaces-the-forms",
            {"a": "b"},
            call={"headers": {"X-1": "1", "content-type": "own"}},
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "own"),
                        ("Content-Length", "191"),
                        ("X-1", "1"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="a"\r\n'
                        b"\r\n"
                        b"b\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "userinfo-in-the-url",
            {"a": "b"},
            path="{userinfo_base_url}echo-request",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Authorization", "Basic dXNlcjpwYXNz"),
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "191"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="a"\r\n'
                        b"\r\n"
                        b"b\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "patch",
            {"a": "b"},
            verb="patch",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PATCH",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PATCH /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "191"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="a"\r\n'
                        b"\r\n"
                        b"b\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "delete",
            {"a": "b"},
            verb="delete",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="DELETE",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="DELETE /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "191"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=(
                        b"--<boundary>\r\n"
                        b'Content-Disposition: form-data; name="a"\r\n'
                        b"\r\n"
                        b"b\r\n"
                        b"--<boundary>--\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "put-303-becomes-a-get",
            {"a": "b"},
            verb="put",
            path=redirect.format(303),
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept", "*/*"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _FormCase(
            "an-empty-form-follows-a-put-302",
            {},
            verb="put",
            path=redirect.format(302),
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PUT /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Content-Length", "0"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=302&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
        _FormCase(
            "streamed-parts",
            {
                "text": "v",
                "empty-bytes": b"",
                "streamed": ("s.bin", _Chunks((b"one", b"", b"two"))),
                "streamed-with-type": ("t.txt", _Chunks((b"x",)), "text/x-t"),
                "streamed-empty": ("e.json", _Chunks(())),
                "path": _FormFile("a.txt"),
                "empty-path": _FormFile("empty.json"),
                "named-stream": _FormFile("a.txt", opened=True),
                "json": [1],
            },
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="POST /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Transfer-Encoding", "chunked"),
                    ],
                    body=(
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"2F\r\n"
                        b'Content-Disposition: form-data; name="text"\r\n'
                        b"\r\n"
                        b"\r\n"
                        b"1\r\n"
                        b"v\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"36\r\n"
                        b'Content-Disposition: form-data; name="empty-bytes"\r\n'
                        b"\r\n"
                        b"\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"6D\r\n"
                        b'Content-Disposition: form-data; name="streamed"; filename="s.bin"\r\n'
                        b"Content-Type: application/octet-stream\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"3\r\n"
                        b"one\r\n"
                        b"3\r\n"
                        b"two\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"67\r\n"
                        b'Content-Disposition: form-data; name="streamed-with-type"; '
                        b'filename="t.txt"\r\n'
                        b"Content-Type: text/x-t\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"1\r\n"
                        b"x\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"6C\r\n"
                        b'Content-Disposition: form-data; name="streamed-empty"; '
                        b'filename="e.json"\r\n'
                        b"Content-Type: application/json\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"5B\r\n"
                        b'Content-Disposition: form-data; name="path"; filename="a.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"9\r\n"
                        b"text-file\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"6C\r\n"
                        b'Content-Disposition: form-data; name="empty-path"; '
                        b'filename="empty.json"\r\n'
                        b"Content-Type: application/json\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"63\r\n"
                        b'Content-Disposition: form-data; name="named-stream"; filename="a.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"9\r\n"
                        b"text-file\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"4F\r\n"
                        b'Content-Disposition: form-data; name="json"\r\n'
                        b"Content-Type: application/json\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"3\r\n"
                        b"[1]\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"49\r\n"
                        b"--<boundary>--\r\n"
                        b"\r\n"
                        b"0\r\n"
                        b"\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "streamed-put",
            streamed,
            verb="put",
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="PUT",
                    url="http://127.0.0.1:<port>/echo-request",
                    path="/echo-request",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="PUT /echo-request HTTP/1.1",
                    headers=[
                        ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Host", "127.0.0.1:<port>"),
                        ("Transfer-Encoding", "chunked"),
                    ],
                    body=(
                        b"47\r\n"
                        b"--<boundary>\r\n"
                        b"\r\n"
                        b"66\r\n"
                        b'Content-Disposition: form-data; name="f"; filename="f.bin"\r\n'
                        b"Content-Type: application/octet-stream\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"1\r\n"
                        b"1\r\n"
                        b"2\r\n"
                        b"\r\n"
                        b"\r\n"
                        b"49\r\n"
                        b"--<boundary>--\r\n"
                        b"\r\n"
                        b"0\r\n"
                        b"\r\n"
                    ),
                ),
            ),
        ),
        _FormCase(
            "a-streamed-post-307-is-not-followed",
            streamed,
            path=redirect.format(307),
            expected=_Seen(
                status=307,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=307&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=None,
            ),
        ),
        _FormCase(
            "a-streamed-post-303-becomes-a-get",
            streamed,
            path=redirect.format(303),
            expected=_Seen(
                status=200,
                request=RequestInfo(
                    method="POST",
                    url="http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                    path="/redirect-to",
                    host="127.0.0.1",
                ),
                wire=_Wire(
                    line="GET /echo-request HTTP/1.1",
                    headers=[
                        ("Accept-Encoding", "zstd,gzip,deflate,br"),
                        ("Accept", "*/*"),
                        ("User-Agent", "python-lothc/<version>"),
                        (
                            "Referer",
                            "http://127.0.0.1:<port>/redirect-to?status=303&to=/echo-request",
                        ),
                        ("Host", "127.0.0.1:<port>"),
                    ],
                    body=b"",
                ),
            ),
        ),
    ]


async def _async_form_seen(
    client: HTTPClient, case: _Case, base_url: str, ports: list[int]
) -> _Seen:
    async with client:
        send: Callable[..., Awaitable[Any]] = getattr(client, case.verb)
        response = await send(_path(case, base_url), raise_for_status=False, **case.call)
    return _boundaries_masked(_hop_seen(response, ports))


def _sync_form_seen(client: SyncHTTPClient, case: _Case, base_url: str, ports: list[int]) -> _Seen:
    with client:
        send: Callable[..., Any] = getattr(client, case.verb)
        response = send(_path(case, base_url), raise_for_status=False, **case.call)
    return _boundaries_masked(_hop_seen(response, ports))


@pytest.mark.parametrize("case", _form_cases(), ids=lambda case: case.id)
async def test_more_forms_go_out_as_pinned(
    base_url: str, form_files: Path, case: _FormCase[_Seen]
) -> None:
    client = HTTPClient(base_url=base_url, **case.client)
    with ExitStack() as stack:
        call = _form_call(case, form_files, stack)
        seen = await _async_form_seen(client, call, base_url, [_port(base_url)])

    assert seen == case.expected


@pytest.mark.parametrize("case", _form_cases(), ids=lambda case: case.id)
def test_sync_more_forms_go_out_as_pinned(
    base_url: str, form_files: Path, case: _FormCase[_Seen]
) -> None:
    client = SyncHTTPClient(base_url=base_url, **case.client)
    with ExitStack() as stack:
        call = _form_call(case, form_files, stack)
        seen = _sync_form_seen(client, call, base_url, [_port(base_url)])

    assert seen == case.expected


# An async iterable is an async client's only.
def _async_streamed_form_case() -> _FormCase[_Seen]:
    return _FormCase(
        "async-streamed-beside-others",
        {"a": "b", "f": ("f.txt", _AsyncChunks((b"x",)), "x/y"), "g": ("g.bin", _Chunks((b"y",)))},
        expected=_Seen(
            status=200,
            request=RequestInfo(
                method="POST",
                url="http://127.0.0.1:<port>/echo-request",
                path="/echo-request",
                host="127.0.0.1",
            ),
            wire=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Transfer-Encoding", "chunked"),
                ],
                body=(
                    b"47\r\n"
                    b"--<boundary>\r\n"
                    b"\r\n"
                    b"2C\r\n"
                    b'Content-Disposition: form-data; name="a"\r\n'
                    b"\r\n"
                    b"\r\n"
                    b"1\r\n"
                    b"b\r\n"
                    b"2\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"47\r\n"
                    b"--<boundary>\r\n"
                    b"\r\n"
                    b"51\r\n"
                    b'Content-Disposition: form-data; name="f"; filename="f.txt"\r\n'
                    b"Content-Type: x/y\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"1\r\n"
                    b"x\r\n"
                    b"2\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"47\r\n"
                    b"--<boundary>\r\n"
                    b"\r\n"
                    b"66\r\n"
                    b'Content-Disposition: form-data; name="g"; filename="g.bin"\r\n'
                    b"Content-Type: application/octet-stream\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"1\r\n"
                    b"y\r\n"
                    b"2\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"49\r\n"
                    b"--<boundary>--\r\n"
                    b"\r\n"
                    b"0\r\n"
                    b"\r\n"
                ),
            ),
        ),
    )


async def test_an_async_streamed_part_beside_others_goes_out_as_pinned(
    base_url: str, form_files: Path
) -> None:
    case = _async_streamed_form_case()
    with ExitStack() as stack:
        call = _form_call(case, form_files, stack)
        seen = await _async_form_seen(
            HTTPClient(base_url=base_url), call, base_url, [_port(base_url)]
        )

    assert seen == case.expected


def _streamed_form_cases() -> list[_FormCase[_Wire]]:
    return [
        _FormCase(
            "stream-post-form",
            {"a": "b", "f": _FormFile("a.txt")},
            verb="stream_post",
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                    ("Content-Length", "361"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                ],
                body=(
                    b"--<boundary>\r\n"
                    b'Content-Disposition: form-data; name="a"\r\n'
                    b"\r\n"
                    b"b\r\n"
                    b"--<boundary>\r\n"
                    b'Content-Disposition: form-data; name="f"; filename="a.txt"\r\n'
                    b"Content-Type: text/plain\r\n"
                    b"\r\n"
                    b"text-file\r\n"
                    b"--<boundary>--\r\n"
                ),
            ),
        ),
        _FormCase(
            "stream-post-a-streamed-part",
            {"a": "b", "f": ("f.bin", _Chunks((b"one", b"two")))},
            verb="stream_post",
            expected=_Wire(
                line="POST /echo-request HTTP/1.1",
                headers=[
                    ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Host", "127.0.0.1:<port>"),
                    ("Transfer-Encoding", "chunked"),
                ],
                body=(
                    b"47\r\n"
                    b"--<boundary>\r\n"
                    b"\r\n"
                    b"2C\r\n"
                    b'Content-Disposition: form-data; name="a"\r\n'
                    b"\r\n"
                    b"\r\n"
                    b"1\r\n"
                    b"b\r\n"
                    b"2\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"47\r\n"
                    b"--<boundary>\r\n"
                    b"\r\n"
                    b"66\r\n"
                    b'Content-Disposition: form-data; name="f"; filename="f.bin"\r\n'
                    b"Content-Type: application/octet-stream\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"3\r\n"
                    b"one\r\n"
                    b"3\r\n"
                    b"two\r\n"
                    b"2\r\n"
                    b"\r\n"
                    b"\r\n"
                    b"49\r\n"
                    b"--<boundary>--\r\n"
                    b"\r\n"
                    b"0\r\n"
                    b"\r\n"
                ),
            ),
        ),
    ]


@pytest.mark.parametrize("case", _streamed_form_cases(), ids=lambda case: case.id)
async def test_a_streamed_form_goes_out_as_pinned(
    base_url: str, form_files: Path, case: _FormCase[_Wire]
) -> None:
    with ExitStack() as stack:
        call = _form_call(case, form_files, stack)
        wire = await _async_streamed(HTTPClient(base_url=base_url), call, base_url)

    assert _boundaries_masked_wire(wire) == case.expected


@pytest.mark.parametrize("case", _streamed_form_cases(), ids=lambda case: case.id)
def test_sync_a_streamed_form_goes_out_as_pinned(
    base_url: str, form_files: Path, case: _FormCase[_Wire]
) -> None:
    with ExitStack() as stack:
        call = _form_call(case, form_files, stack)
        wire = _sync_streamed(SyncHTTPClient(base_url=base_url), call, base_url)

    assert _boundaries_masked_wire(wire) == case.expected


# A file many times one read of it (64 KiB), so it's read and sent in several pieces, in plain HTTP
# and over TLS.
def _large_file() -> bytes:
    return bytes(range(256)) * 4_096


def _large_file_seen(server_url: str) -> _Seen:
    scheme, host = urlsplit(server_url).scheme, urlsplit(server_url).hostname
    body = (
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="a"\r\n\r\nb\r\n'
        b"--<boundary>\r\n"
        b'Content-Disposition: form-data; name="f"; filename="large.bin"\r\n'
        b"Content-Type: application/octet-stream\r\n\r\n" + _large_file() + b"\r\n--<boundary>\r\n"
        b'Content-Disposition: form-data; name="z"\r\n\r\ny\r\n'
        b"--<boundary>--\r\n"
    )
    return _Seen(
        status=200,
        request=RequestInfo(
            method="POST",
            url=f"{scheme}://{host}:<port>/echo-request",
            path="/echo-request",
            host=host,
        ),
        wire=_Wire(
            line="POST /echo-request HTTP/1.1",
            headers=[
                ("Content-Type", "multipart/form-data; boundary=<boundary>"),
                ("Content-Length", "1049064"),
                ("Accept", "*/*"),
                ("User-Agent", "python-lothc/<version>"),
                ("Accept-Encoding", "zstd,gzip,deflate,br"),
                ("Host", f"{host}:<port>"),
            ],
            body=body,
        ),
    )


@pytest.mark.parametrize("server_url_fixture", ["base_url", "https_base_url"])
async def test_a_large_form_file_goes_out_whole(
    server_url_fixture: str, tmp_path: Path, tls_ca_pem: bytes, request: pytest.FixtureRequest
) -> None:
    server_url: str = request.getfixturevalue(server_url_fixture)
    (tmp_path / "large.bin").write_bytes(_large_file())
    case = _Case(
        "large-file", "post", call={"form": {"a": "b", "f": tmp_path / "large.bin", "z": "y"}}
    )
    client = HTTPClient(base_url=server_url, root_certificates=[tls_ca_pem])

    seen = await _async_form_seen(client, case, server_url, [_port(server_url)])

    assert seen == _large_file_seen(server_url)


@pytest.mark.parametrize("server_url_fixture", ["base_url", "https_base_url"])
def test_sync_a_large_form_file_goes_out_whole(
    server_url_fixture: str, tmp_path: Path, tls_ca_pem: bytes, request: pytest.FixtureRequest
) -> None:
    server_url: str = request.getfixturevalue(server_url_fixture)
    (tmp_path / "large.bin").write_bytes(_large_file())
    case = _Case(
        "large-file", "post", call={"form": {"a": "b", "f": tmp_path / "large.bin", "z": "y"}}
    )
    client = SyncHTTPClient(base_url=server_url, root_certificates=[tls_ca_pem])

    seen = _sync_form_seen(client, case, server_url, [_port(server_url)])

    assert seen == _large_file_seen(server_url)


# --- An https:// proxy ---------------------------------------------------------------------------


@dataclass(slots=True)
class _HTTPSProxyCase:
    id: str
    server_url_fixture: str
    # The client's credentials, as they go in the proxy URL.
    userinfo: str
    # What the server answered, what the proxy received, and the TLS handshakes it completed.
    expected: tuple[_Seen, list[_Wire], list[ProxyTLSHandshake]]


def _https_proxy_cases() -> list[_HTTPSProxyCase]:
    return [
        _HTTPSProxyCase(
            "http-origin",
            "base_url",
            "",
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="http://127.0.0.1:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="POST /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "9"),
                        ],
                        body=b'{"c":"d"}',
                    ),
                ),
                [
                    _Wire(
                        line="POST http://127.0.0.1:<port>/echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "9"),
                        ],
                        body=b'{"c":"d"}',
                    )
                ],
                [
                    ProxyTLSHandshake(
                        server_name="localhost", alpn="http/1.1", client_certificate=False
                    )
                ],
            ),
        ),
        _HTTPSProxyCase(
            "http-origin-with-credentials",
            "base_url",
            "us%20er:p%40ss@",
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="http://127.0.0.1:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="POST /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "9"),
                        ],
                        body=b'{"c":"d"}',
                    ),
                ),
                [
                    _Wire(
                        line="POST http://127.0.0.1:<port>/echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXMgZXI6cEBzcw=="),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "9"),
                        ],
                        body=b'{"c":"d"}',
                    )
                ],
                [
                    ProxyTLSHandshake(
                        server_name="localhost", alpn="http/1.1", client_certificate=False
                    )
                ],
            ),
        ),
        _HTTPSProxyCase(
            "https-origin",
            "https_base_url",
            "",
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="POST /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                            ("Content-Length", "9"),
                        ],
                        body=b'{"c":"d"}',
                    ),
                ),
                [
                    _Wire(
                        line="CONNECT localhost:<port> HTTP/1.1",
                        headers=[
                            ("Host", "localhost:<port>"),
                            ("user-agent", "python-lothc/<version>"),
                        ],
                        body=b"",
                    )
                ],
                [ProxyTLSHandshake(server_name="localhost", alpn=None, client_certificate=False)],
            ),
        ),
        _HTTPSProxyCase(
            "https-origin-with-credentials",
            "https_base_url",
            "us%20er:p%40ss@",
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="https://localhost:<port>/echo-request?a=b",
                        path="/echo-request",
                        host="localhost",
                    ),
                    wire=_Wire(
                        line="POST /echo-request?a=b HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                            ("Content-Length", "9"),
                        ],
                        body=b'{"c":"d"}',
                    ),
                ),
                [
                    _Wire(
                        line="CONNECT localhost:<port> HTTP/1.1",
                        headers=[
                            ("Host", "localhost:<port>"),
                            ("user-agent", "python-lothc/<version>"),
                            ("proxy-authorization", "Basic dXMgZXI6cEBzcw=="),
                        ],
                        body=b"",
                    )
                ],
                [ProxyTLSHandshake(server_name="localhost", alpn=None, client_certificate=False)],
            ),
        ),
    ]


@pytest.mark.parametrize("case", _https_proxy_cases(), ids=lambda case: case.id)
async def test_a_request_through_an_https_proxy_goes_out_as_pinned(
    tls_ca: trustme.CA, tls_ca_pem: bytes, case: _HTTPSProxyCase, request: pytest.FixtureRequest
) -> None:
    server_url: str = request.getfixturevalue(case.server_url_fixture)
    call = _Case("over-tls", verb="post", call={"params": {"a": "b"}, "json": {"c": "d"}})
    with serve_https_proxy(tls_server_context(tls_ca)) as proxy:
        ports = [_port(server_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{case.userinfo}")
        client = HTTPClient(base_url=server_url, root_certificates=[tls_ca_pem], proxy=proxy_url)
        seen = await _async_seen(client, call, server_url, ports)
        received = seen, _taken(proxy, ports), list(proxy.tls_handshakes)

    assert received == case.expected


@pytest.mark.parametrize("case", _https_proxy_cases(), ids=lambda case: case.id)
def test_sync_a_request_through_an_https_proxy_goes_out_as_pinned(
    tls_ca: trustme.CA, tls_ca_pem: bytes, case: _HTTPSProxyCase, request: pytest.FixtureRequest
) -> None:
    server_url: str = request.getfixturevalue(case.server_url_fixture)
    call = _Case("over-tls", verb="post", call={"params": {"a": "b"}, "json": {"c": "d"}})
    with serve_https_proxy(tls_server_context(tls_ca)) as proxy:
        ports = [_port(server_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{case.userinfo}")
        client = SyncHTTPClient(
            base_url=server_url, root_certificates=[tls_ca_pem], proxy=proxy_url
        )
        seen = _sync_seen(client, call, server_url, ports)
        received = seen, _taken(proxy, ports), list(proxy.tls_handshakes)

    assert received == case.expected


# --- cookie_store= -------------------------------------------------------------------------------


@dataclass(slots=True)
class _CookieCase[T]:
    """`case`, sent with `cookie_store=True` once `setup`'s paths (`_path`'s placeholders filled
    in) have been fetched on the same client, filling its jar."""

    case: _Case
    setup: list[str]
    expected: T


def _jar() -> list[str]:
    return ["/cookies/set?set=a=1;%20Path=/&set=b=2;%20Path=/"]


async def _async_cookie_seen(
    client: HTTPClient, case: _CookieCase[Any], base_url: str, ports: list[int]
) -> _Seen:
    async with client:
        for path in case.setup:
            await client.get(_path(_Case("setup", path=path), base_url))
        send: Callable[..., Awaitable[Any]] = getattr(client, case.case.verb)
        response = await send(_path(case.case, base_url), raise_for_status=False, **case.case.call)
    return _seen(response, ports)


def _sync_cookie_seen(
    client: SyncHTTPClient, case: _CookieCase[Any], base_url: str, ports: list[int]
) -> _Seen:
    with client:
        for path in case.setup:
            client.get(_path(_Case("setup", path=path), base_url))
        send: Callable[..., Any] = getattr(client, case.case.verb)
        response = send(_path(case.case, base_url), raise_for_status=False, **case.case.call)
    return _seen(response, ports)


def _own_host_cookie_case() -> _CookieCase[_Seen]:
    return _CookieCase(
        _Case("jar-cookies-and-an-own-host", call={"headers": {"Host": "host"}}),
        _jar(),
        expected=_Seen(
            status=200,
            request=RequestInfo(
                method="GET",
                url="http://127.0.0.1:<port>/echo-request",
                path="/echo-request",
                host="127.0.0.1",
            ),
            wire=_Wire(
                line="GET /echo-request HTTP/1.1",
                headers=[
                    ("Host", "host"),
                    ("Accept", "*/*"),
                    ("User-Agent", "python-lothc/<version>"),
                    ("Accept-Encoding", "zstd,gzip,deflate,br"),
                    ("Cookie", "a=1; b=2"),
                ],
                body=b"",
            ),
        ),
    )


async def test_jar_cookies_beside_an_own_host_header_go_out_as_pinned(base_url: str) -> None:
    case = _own_host_cookie_case()
    client = HTTPClient(base_url=base_url, cookie_store=True)

    assert await _async_cookie_seen(client, case, base_url, [_port(base_url)]) == case.expected


def test_sync_jar_cookies_beside_an_own_host_header_go_out_as_pinned(base_url: str) -> None:
    case = _own_host_cookie_case()
    client = SyncHTTPClient(base_url=base_url, cookie_store=True)

    assert _sync_cookie_seen(client, case, base_url, [_port(base_url)]) == case.expected


# Through an HTTP proxy, which sees the requests that fill the jar too.
def _proxied_cookie_cases() -> list[_CookieCase[tuple[_Seen, list[_Wire]]]]:
    return [
        _CookieCase(
            _Case(
                "jar-cookies",
                client={"bearer_token": "token", "default_headers": {"X-Default": "0"}},
                call={"headers": {"X-1": "1"}},
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("X-Default", "0"),
                            ("Authorization", "Bearer token"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("X-Default", "0"),
                            ("Authorization", "Bearer token"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("X-Default", "0"),
                            ("Authorization", "Bearer token"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-json",
                verb="post",
                call={"json": {"a": 1}},
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="POST /echo-request HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-and-an-own-host",
                call={"headers": {"Host": "host"}},
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Host", "host"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Host", "host"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "an-own-cookie-header",
                call={"headers": {"Cookie": "own"}},
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Cookie", "own"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Cookie", "own"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "an-empty-jar",
            ),
            [],
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    )
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "a-cookie-set-by-a-redirect",
                path="/redirect-to?to=/echo-request&cookie=c=1",
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=/echo-request&cookie=c=1",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?to=/echo-request&cookie=c=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=/echo-request&cookie=c=1",
                            ),
                            ("Cookie", "a=1; b=2; c=1"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-for-another-origin",
                path="/redirect-to?to={other}echo-request",
                call={"headers": {"Cookie": "own", "X-1": "1"}},
            ),
            [*_jar(), "{other}cookies/set?set=o=1;%20Path=/"],
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://localhost:<port>/cookies/set?set=o=1;%20Path=/ HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?"
                            "to=http://localhost:<port>/echo-request HTTP/1.1"
                        ),
                        headers=[
                            ("Cookie", "own"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://localhost:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/echo-request",
                            ),
                            ("Cookie", "o=1"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-with-credentials",
                client={"bearer_token": "token", "default_headers": {"X-Default": "0"}},
                call={"headers": {"X-1": "1"}},
                proxy_userinfo="user:pass@",
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("X-Default", "0"),
                            ("Authorization", "Bearer token"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("X-Default", "0"),
                            ("Authorization", "Bearer token"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("X-Default", "0"),
                            ("Authorization", "Bearer token"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-json-with-credentials",
                verb="post",
                call={"json": {"a": 1}},
                proxy_userinfo="user:pass@",
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="POST",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="POST /echo-request HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="POST http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Content-Type", "application/json"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                            ("Content-Length", "7"),
                        ],
                        body=b'{"a":1}',
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-and-an-own-host-with-credentials",
                call={"headers": {"Host": "host"}},
                proxy_userinfo="user:pass@",
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Host", "host"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Host", "host"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "an-own-cookie-header-with-credentials",
                call={"headers": {"Cookie": "own"}},
                proxy_userinfo="user:pass@",
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Cookie", "own"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Cookie", "own"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "an-empty-jar-with-credentials",
                proxy_userinfo="user:pass@",
            ),
            [],
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/echo-request",
                        path="/echo-request",
                        host="127.0.0.1",
                    ),
                    wire=_Wire(
                        line="GET /echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ),
                [
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    )
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "a-cookie-set-by-a-redirect-with-credentials",
                path="/redirect-to?to=/echo-request&cookie=c=1",
                proxy_userinfo="user:pass@",
            ),
            _jar(),
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=/echo-request&cookie=c=1",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?to=/echo-request&cookie=c=1 "
                            "HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Cookie", "a=1; b=2"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://127.0.0.1:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=/echo-request&cookie=c=1",
                            ),
                            ("Cookie", "a=1; b=2; c=1"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
        _CookieCase(
            _Case(
                "jar-cookies-for-another-origin-with-credentials",
                path="/redirect-to?to={other}echo-request",
                call={"headers": {"Cookie": "own", "X-1": "1"}},
                proxy_userinfo="user:pass@",
            ),
            [*_jar(), "{other}cookies/set?set=o=1;%20Path=/"],
            expected=(
                _Seen(
                    status=200,
                    request=RequestInfo(
                        method="GET",
                        url="http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/echo-request",
                        path="/redirect-to",
                        host="127.0.0.1",
                    ),
                    wire=None,
                ),
                [
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/cookies/set?set=a=1;%20Path=/&"
                            "set=b=2;%20Path=/ HTTP/1.1"
                        ),
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://localhost:<port>/cookies/set?set=o=1;%20Path=/ HTTP/1.1",
                        headers=[
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line=(
                            "GET http://127.0.0.1:<port>/redirect-to?"
                            "to=http://localhost:<port>/echo-request HTTP/1.1"
                        ),
                        headers=[
                            ("Cookie", "own"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            ("Proxy-Authorization", "Basic dXNlcjpwYXNz"),
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("Host", "127.0.0.1:<port>"),
                        ],
                        body=b"",
                    ),
                    _Wire(
                        line="GET http://localhost:<port>/echo-request HTTP/1.1",
                        headers=[
                            ("Accept-Encoding", "zstd,gzip,deflate,br"),
                            ("X-1", "1"),
                            ("Accept", "*/*"),
                            ("User-Agent", "python-lothc/<version>"),
                            (
                                "Referer",
                                "http://127.0.0.1:<port>/redirect-to?to=http://localhost:<port>/echo-request",
                            ),
                            ("Cookie", "o=1"),
                            ("Host", "localhost:<port>"),
                        ],
                        body=b"",
                    ),
                ],
            ),
        ),
    ]


@pytest.mark.parametrize("case", _proxied_cookie_cases(), ids=lambda case: case.case.id)
async def test_jar_cookies_to_an_http_proxy_go_out_as_pinned(
    base_url: str, case: _CookieCase[tuple[_Seen, list[_Wire]]]
) -> None:
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{case.case.proxy_userinfo}")
        client = HTTPClient(
            base_url=base_url, cookie_store=True, proxy=proxy_url, **case.case.client
        )
        seen = await _async_cookie_seen(client, case, base_url, ports), _taken(proxy, ports)

    assert seen == case.expected


@pytest.mark.parametrize("case", _proxied_cookie_cases(), ids=lambda case: case.case.id)
def test_sync_jar_cookies_to_an_http_proxy_go_out_as_pinned(
    base_url: str, case: _CookieCase[tuple[_Seen, list[_Wire]]]
) -> None:
    with serve_http_proxy(upstream_port=_port(base_url)) as proxy:
        ports = [_port(base_url), _port(proxy.url)]
        proxy_url = proxy.url.replace("://", f"://{case.case.proxy_userinfo}")
        client = SyncHTTPClient(
            base_url=base_url, cookie_store=True, proxy=proxy_url, **case.case.client
        )
        seen = _sync_cookie_seen(client, case, base_url, ports), _taken(proxy, ports)

    assert seen == case.expected
