"""`http2=True` against a server that speaks HTTP/2 (`_h2_server.py`): the client must really
negotiate it, not just accept the setting, and then share one connection, recover from what an
HTTP/2 server can send back, and classify its errors as reqwest does. The fallback to HTTP/1.1
against a server that doesn't is tested in `test_client_build.py` and `test_tls.py`.
"""

import asyncio
from collections.abc import AsyncGenerator, Generator

import pytest

from lothc import HTTPClient, HTTPConnectionError, HTTPTimeoutError, SyncHTTPClient


@pytest.fixture(name="http2_client")
async def _http2_client(http2_base_url: str, tls_ca_pem: bytes) -> AsyncGenerator[HTTPClient]:
    async with HTTPClient(
        base_url=http2_base_url, http2=True, root_certificates=[tls_ca_pem]
    ) as client:
        yield client


@pytest.fixture(name="sync_http2_client")
def _sync_http2_client(http2_base_url: str, tls_ca_pem: bytes) -> Generator[SyncHTTPClient]:
    with SyncHTTPClient(
        base_url=http2_base_url, http2=True, root_certificates=[tls_ca_pem]
    ) as client:
        yield client


async def test_http2_true_negotiates_http2_with_a_server_that_offers_it(
    http2_client: HTTPClient,
) -> None:
    response = await http2_client.get("items/7", into=dict)

    assert response.http_version == "HTTP/2.0"
    assert response.data == {"method": "GET", "path": "/items/7"}


def test_sync_http2_true_negotiates_http2_with_a_server_that_offers_it(
    sync_http2_client: SyncHTTPClient,
) -> None:
    response = sync_http2_client.get("items/7", into=dict)

    assert response.http_version == "HTTP/2.0"
    assert response.data == {"method": "GET", "path": "/items/7"}


async def test_without_http2_the_same_server_is_spoken_to_over_http1(
    http2_base_url: str, tls_ca_pem: bytes
) -> None:
    async with HTTPClient(base_url=http2_base_url, root_certificates=[tls_ca_pem]) as client:
        response = await client.get("items/7", into=dict)

    assert response.http_version == "HTTP/1.1"
    assert response.data == {"id": 7, "name": "item-7"}


def test_sync_without_http2_the_same_server_is_spoken_to_over_http1(
    http2_base_url: str, tls_ca_pem: bytes
) -> None:
    with SyncHTTPClient(base_url=http2_base_url, root_certificates=[tls_ca_pem]) as client:
        response = client.get("items/7", into=dict)

    assert response.http_version == "HTTP/1.1"
    assert response.data == {"id": 7, "name": "item-7"}


async def test_http2_carries_several_requests_on_one_client(http2_client: HTTPClient) -> None:
    paths = [(await http2_client.get(f"items/{n}", into=dict)).data["path"] for n in range(3)]

    assert paths == ["/items/0", "/items/1", "/items/2"]


async def _attempts(client: HTTPClient, key: str) -> int:
    return (await client.get(f"attempts/{key}", into=dict)).data["attempts"]


async def test_http2_carries_concurrent_requests_on_one_connection(
    http2_client: HTTPClient,
) -> None:
    responses = await asyncio.gather(*(http2_client.get("connection", into=dict) for _ in range(5)))

    assert len({response.data["connection"] for response in responses}) == 1


async def test_an_http2_request_that_times_out_leaves_its_connection_open(
    http2_client: HTTPClient,
) -> None:
    before = (await http2_client.get("connection", into=dict)).data

    with pytest.raises(HTTPTimeoutError):
        await http2_client.get("slow", timeout=0.05)

    assert (await http2_client.get("connection", into=dict)).data == before


async def test_an_http2_request_cancelled_leaves_its_connection_open(
    http2_client: HTTPClient,
) -> None:
    before = (await http2_client.get("connection", into=dict)).data
    slow = asyncio.ensure_future(http2_client.get("slow"))
    await asyncio.sleep(0.05)

    slow.cancel()

    with pytest.raises(asyncio.CancelledError):
        await slow
    assert (await http2_client.get("connection", into=dict)).data == before


async def test_an_http2_stream_closed_early_leaves_its_connection_open(
    http2_client: HTTPClient,
) -> None:
    before = (await http2_client.get("connection", into=dict)).data
    chunks = http2_client.stream_get("open-body")
    await anext(chunks)

    await chunks.aclose()

    assert (await http2_client.get("connection", into=dict)).data == before


async def test_http2_follows_a_redirect(http2_client: HTTPClient) -> None:
    response = await http2_client.get("redirect", into=dict)

    assert response.data == {"method": "GET", "path": "/items/9"}


async def test_an_http2_stream_reset_by_the_server_is_not_retried(
    http2_client: HTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        await http2_client.get(f"reset/{server_key}", max_retries=2)

    assert await _attempts(http2_client, server_key) == 1


async def test_an_http2_connection_error_is_retried(
    http2_client: HTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        await http2_client.get(f"goaway-error/{server_key}", max_retries=1)

    assert await _attempts(http2_client, server_key) == 2


async def test_an_http2_connection_error_that_says_timeout_is_a_timeout(
    http2_client: HTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPTimeoutError):
        await http2_client.get(f"goaway-timeout/{server_key}")


@pytest.mark.parametrize("path", ["refuse", "goaway"])
async def test_a_request_the_http2_server_refuses_is_sent_again(
    http2_client: HTTPClient, path: str, server_key: str
) -> None:
    response = await http2_client.post(f"{path}/{server_key}", content=b"content", into=dict)

    assert response.data == {"attempts": 2}


async def test_a_multipart_request_the_http2_server_refuses_is_not_sent_again(
    http2_client: HTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        await http2_client.post(f"refuse/{server_key}", form={"field": "field"})

    assert await _attempts(http2_client, server_key) == 1
