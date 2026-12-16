"""The native transport's own behaviour: the event loops it runs on, pooling per origin, and
recovering from a cancelled or timed-out request.
"""

import asyncio
import sys
from collections.abc import AsyncGenerator, Generator
from hashlib import sha256

import pytest

from lothc import HTTPClient, HTTPTimeoutError, SyncHTTPClient


@pytest.fixture(name="native_client")
async def _native_client(base_url: str) -> AsyncGenerator[HTTPClient]:
    async with HTTPClient(base_url=base_url) as client:
        yield client


@pytest.fixture(name="sync_native_client")
def _sync_native_client(base_url: str) -> Generator[SyncHTTPClient]:
    with SyncHTTPClient(base_url=base_url) as client:
        yield client


class _UnwatchingLoop(asyncio.SelectorEventLoop):
    """An event loop that isn't asyncio's proactor and has no `add_reader` either."""

    add_reader = asyncio.AbstractEventLoop.add_reader


async def _open_native_client() -> None:
    async with HTTPClient():
        pass


async def _echoed_body(base_url: str, content: str) -> str:
    async with HTTPClient(base_url=base_url) as client:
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


async def test_native_transport_pools_connections_per_origin(
    base_url: str, https_base_url: str, tls_ca_pem: bytes
) -> None:
    async with HTTPClient(root_certificates=[tls_ca_pem]) as client:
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
    with SyncHTTPClient(root_certificates=[tls_ca_pem]) as client:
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
