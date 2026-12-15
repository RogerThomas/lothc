"""Which transport a client gets, and what the native transport refuses rather
than silently doing differently from the pyreqwest one: every client setting and request feature it
hasn't ported is a `NotImplementedError` naming it, at construction for a setting, on use for
anything else.
`test_transport_wire_parity.py` covers what it does support.

The transport a client got shows through how each words a connection error, and for
`SyncHTTPClient` through `http2=True`, which its native transport refuses under `native="on"`
until it speaks HTTP/2 (`"auto"` hands it to pyreqwest instead). `LOTHC_TRANSPORT`
(`task test-native`'s and `task test-pyreqwest`'s override, which wins over `native=`) is unset
for every test here, and set again by the ones about it, so each runs the same under every task.
"""

import asyncio
import sys
from collections.abc import AsyncGenerator, Generator
from hashlib import sha256
from typing import Any

import pytest

from lothc import HTTPClient, HTTPConnectionError, HTTPTimeoutError, SyncHTTPClient


@pytest.fixture(name="no_transport_override", autouse=True)
def _no_transport_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unsets `LOTHC_TRANSPORT`, which wins over `native=`, so every test here gets the transport
    it asks for under every task; a test about the override sets it again."""
    monkeypatch.delenv("LOTHC_TRANSPORT", raising=False)


@pytest.fixture(name="native_client")
async def _native_client(base_url: str) -> AsyncGenerator[HTTPClient]:
    async with HTTPClient(base_url=base_url, native="on") as client:
        yield client


@pytest.fixture(name="sync_native_client")
def _sync_native_client(base_url: str) -> Generator[SyncHTTPClient]:
    with SyncHTTPClient(base_url=base_url, native="on") as client:
        yield client


def _pyreqwest_selections() -> list[dict[str, Any]]:
    return [{"native": "off"}, {}, {"native": "auto"}]


def _native_by_default_selections() -> list[dict[str, Any]]:
    return [{}, {"native": "auto"}]


def _invalid_modes() -> list[object]:
    return ["yes", True]


def _http2_selections() -> list[tuple[dict[str, Any], str]]:
    """(the client's `native=`, the transport it gets with `http2=True`)."""
    return [
        ({"native": "on"}, "on"),
        ({}, "on"),
        ({"native": "auto"}, "on"),
        ({"native": "off"}, "off"),
    ]


async def _connection_error(selection: dict[str, Any]) -> str:
    """What a request to a closed port raises, as text: the two transports word it differently
    (CLAUDE.md)."""
    async with HTTPClient(base_url="http://127.0.0.1:1/", **selection) as client:
        with pytest.raises(HTTPConnectionError) as caught:
            await client.get("items/7")
    return str(caught.value)


def _sync_connection_error(selection: dict[str, Any]) -> str:
    with (
        SyncHTTPClient(base_url="http://127.0.0.1:1/", **selection) as client,
        pytest.raises(HTTPConnectionError) as caught,
    ):
        client.get("items/7")
    return str(caught.value)


@pytest.mark.parametrize(
    ("selection", "native"), _http2_selections(), ids=["native-on", "default", "auto", "native-off"]
)
async def test_http2_selects_the_native_transport_unless_native_is_off(
    selection: dict[str, Any], native: str
) -> None:
    error = await _connection_error({"http2": True, **selection})

    assert error == await _connection_error({"native": native})


def test_sync_native_on_selects_the_native_transport() -> None:
    with pytest.raises(NotImplementedError, match="http2= is not supported by the native"):
        SyncHTTPClient(http2=True, native="on")


@pytest.mark.parametrize("selection", _native_by_default_selections(), ids=["default", "auto"])
async def test_auto_or_the_default_selects_the_native_transport(selection: dict[str, Any]) -> None:
    error = await _connection_error(selection)

    assert error == await _connection_error({"native": "on"})
    assert error != await _connection_error({"native": "off"})


@pytest.mark.parametrize("selection", _native_by_default_selections(), ids=["default", "auto"])
def test_sync_auto_or_the_default_selects_the_native_transport(selection: dict[str, Any]) -> None:
    error = _sync_connection_error(selection)

    assert error == _sync_connection_error({"native": "on"})
    assert error != _sync_connection_error({"native": "off"})


@pytest.mark.parametrize(
    "selection", _pyreqwest_selections(), ids=["native-off", "default", "auto"]
)
def test_sync_native_off_or_auto_with_http2_selects_pyreqwest(
    selection: dict[str, Any], base_url: str
) -> None:
    with SyncHTTPClient(base_url=base_url, http2=True, **selection) as client:
        result = client.get("items/7", into=dict)

    assert result.data == {"id": 7, "name": "item-7"}


@pytest.mark.parametrize("native", _invalid_modes(), ids=["unknown", "bool"])
def test_an_invalid_native_mode_is_rejected(native: object) -> None:
    settings: dict[str, Any] = {"native": native}

    with pytest.raises(ValueError, match="'native' must be 'auto', 'off' or 'on'"):
        HTTPClient(**settings)


@pytest.mark.parametrize("native", _invalid_modes(), ids=["unknown", "bool"])
def test_sync_an_invalid_native_mode_is_rejected(native: object) -> None:
    settings: dict[str, Any] = {"native": native}

    with pytest.raises(ValueError, match="'native' must be 'auto', 'off' or 'on'"):
        SyncHTTPClient(**settings)


async def test_the_transport_override_wins_over_native_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native = await _connection_error({"native": "on"})
    monkeypatch.setenv("LOTHC_TRANSPORT", "native")

    assert await _connection_error({"native": "off"}) == native


def test_sync_the_transport_override_wins_over_native_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOTHC_TRANSPORT", "native")

    with pytest.raises(NotImplementedError, match="http2= is not supported by the native"):
        SyncHTTPClient(http2=True, native="off")


async def test_the_pyreqwest_override_wins_over_native_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pyreqwest = await _connection_error({"native": "off"})
    monkeypatch.setenv("LOTHC_TRANSPORT", "pyreqwest")

    assert await _connection_error({"native": "on"}) == pyreqwest


def test_sync_the_pyreqwest_override_wins_over_native_on(
    base_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LOTHC_TRANSPORT", "pyreqwest")

    with SyncHTTPClient(base_url=base_url, http2=True, native="on") as client:
        result = client.get("items/7", into=dict)

    assert result.data == {"id": 7, "name": "item-7"}


class _UnwatchingLoop(asyncio.SelectorEventLoop):
    """An event loop that isn't asyncio's proactor and has no `add_reader` either."""

    add_reader = asyncio.AbstractEventLoop.add_reader


async def _open_native_client() -> None:
    async with HTTPClient(native="on"):
        pass


async def _echoed_body(base_url: str, content: str) -> str:
    async with HTTPClient(base_url=base_url, native="on") as client:
        result = await client.post("echo-body", content=content, into=dict)
    return result.data["body"]


@pytest.mark.skipif(sys.platform != "win32", reason="every POSIX event loop has add_reader")
def test_native_transport_refuses_a_windows_loop_that_cannot_watch_a_socket() -> None:
    with (
        asyncio.Runner(loop_factory=_UnwatchingLoop) as runner,
        pytest.raises(NotImplementedError, match="needs asyncio's ProactorEventLoop"),
    ):
        runner.run(_open_native_client())


def test_native_transport_runs_on_a_selector_loop(base_url: str) -> None:
    # Windows' second stock loop; 4 MiB, so the socket's send buffer fills.
    content = "0123456789abcdef" * 262_144
    expected = sha256(content.encode()).hexdigest()

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        echoed = runner.run(_echoed_body(base_url, content))

    assert sha256(echoed.encode()).hexdigest() == expected


def _unported_settings() -> list[tuple[str, Any]]:
    return [
        ("http2", True),
    ]


@pytest.mark.parametrize(("setting", "value"), _unported_settings())
def test_sync_native_transport_refuses_an_unported_setting(setting: str, value: object) -> None:
    settings: dict[str, Any] = {setting: value}

    with pytest.raises(NotImplementedError, match=f"{setting}= is not supported by the native"):
        SyncHTTPClient(native="on", **settings)


async def test_native_transport_pools_connections_per_origin(
    base_url: str, https_base_url: str, tls_ca_pem: bytes
) -> None:
    async with HTTPClient(root_certificates=[tls_ca_pem], native="on") as client:
        results = [
            await client.get(f"{server_url}items/7", into=dict)
            for server_url in (base_url, https_base_url, base_url, https_base_url)
        ]

    assert [result.request.url for result in results] == [
        f"{server_url}items/7"
        for server_url in (base_url, https_base_url, base_url, https_base_url)
    ]


def test_sync_native_transport_pools_connections_per_origin(
    base_url: str, https_base_url: str, tls_ca_pem: bytes
) -> None:
    with SyncHTTPClient(root_certificates=[tls_ca_pem], native="on") as client:
        results = [
            client.get(f"{server_url}items/7", into=dict)
            for server_url in (base_url, https_base_url, base_url, https_base_url)
        ]

    assert [result.request.url for result in results] == [
        f"{server_url}items/7"
        for server_url in (base_url, https_base_url, base_url, https_base_url)
    ]


async def test_native_transport_keeps_working_after_a_cancelled_request(
    native_client: HTTPClient,
) -> None:
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(native_client.get("slow", params={"seconds": 5}), 0.05)

    assert (await native_client.get("items/7", into=dict)).status == 200


async def test_native_transport_times_out_a_request_in_flight(native_client: HTTPClient) -> None:
    with pytest.raises(HTTPTimeoutError):
        await native_client.get("slow", params={"seconds": 5}, timeout=0.05)

    assert (await native_client.get("items/7", into=dict)).status == 200


def test_sync_native_transport_times_out_a_request_in_flight(
    sync_native_client: SyncHTTPClient,
) -> None:
    with pytest.raises(HTTPTimeoutError):
        sync_native_client.get("slow", params={"seconds": 5}, timeout=0.05)

    assert sync_native_client.get("items/7", into=dict).status == 200
