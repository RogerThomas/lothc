import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, assert_type, cast

import msgspec
import pytest
from msgspec import Struct
from msgspec.json import Decoder
from pydantic import BaseModel, TypeAdapter

from lothc import (
    HTTPClient,
    HTTPConnectionError,
    HTTPDecodeError,
    HTTPResponseError,
    HTTPTimeoutError,
    HTTPTransportError,
    SSEEvent,
    SyncHTTPClient,
)
from lothc.testing import LOTHCMocker


class TickEvent(Struct):
    msg: str
    now: int


async def test_sse_yields_raw_events(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events")]

    assert len(events) == 10
    assert all(isinstance(event, SSEEvent) for event in events)
    assert events[0].event == "tick"


async def test_sse_yields_typed_events_via_decoder(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events", into=Decoder(TickEvent))]

    assert events[0].data == TickEvent(msg="hello 0", now=0)
    assert events[-1].data == TickEvent(msg="hello 9", now=900)
    assert events[0].event == "tick"


@pytest.mark.parametrize("interruptible", [False, True], ids=["blocking", "interruptible"])
def test_sync_sse_yields_raw_events(sync_client: SyncHTTPClient, *, interruptible: bool) -> None:
    events = list(sync_client.sse("events", interruptible=interruptible))

    assert len(events) == 10
    assert events[0].event == "tick"


async def test_sse_missing_id_is_an_empty_string(client: HTTPClient) -> None:
    # The spec makes `id:` optional and most real servers never send it; like a browser's
    # `lastEventId`, a missing one reads as "".
    events = [event async for event in client.sse("events", params={"omit": "id"})]

    assert events[0].id == ""


def test_sync_sse_missing_id_is_an_empty_string(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events", params={"omit": "id"}))

    assert events[0].id == ""


async def test_sse_skips_comment_only_and_unrecognized_field_records(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events-weird")]

    assert len(events) == 1
    assert events[0].data == "hello"
    assert events[0].event == "message"


async def test_sse_raises_on_an_error_status_even_with_raise_for_status_false(
    base_url: str,
) -> None:
    async with HTTPClient(base_url=base_url, raise_for_status=False) as client:
        with pytest.raises(HTTPResponseError) as exc_info:
            _ = [event async for event in client.sse("boom")]

    assert exc_info.value.status == 500


async def test_sse_yields_typed_events_via_struct_class(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events", into=TickEvent)]

    assert events[0].data == TickEvent(msg="hello 0", now=0)


class TickModel(BaseModel):
    msg: str
    now: int


async def test_sse_yields_typed_events_via_pydantic_model(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events", into=TickModel)]

    assert events[0].data == TickModel(msg="hello 0", now=0)


async def test_sse_yields_typed_events_via_pydantic_type_adapter(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events", into=TypeAdapter(TickModel))]

    assert events[0].data == TickModel(msg="hello 0", now=0)


async def test_sse_transport_error_mid_stream_raises_connection_error(client: HTTPClient) -> None:
    with pytest.raises(HTTPConnectionError):
        [event async for event in client.sse("events-truncated", max_reconnects=0)]


async def test_sse_events_arrive_incrementally_not_buffered_until_stream_end(
    client: HTTPClient,
) -> None:
    """Regression test for a buffered read (reqwest's default `streamed_read_buffer_limit`, 64KB),
    which withholds every received byte until either that fills or the stream ends, so a
    small-record SSE stream would arrive as one microseconds-scale burst right at EOF instead of
    as the server actually writes it (one event per `time.sleep(0.001)` in `tests/_server.py`).
    """
    previous = time.perf_counter()
    deltas: list[float] = []
    async for _ in client.sse("events"):
        now = time.perf_counter()
        deltas.append(now - previous)
        previous = now

    assert len(deltas) == 10
    # Buffered-until-EOF collapses nearly every delta to microseconds (all released together at
    # stream end), with the stream's whole real duration dumped into a single outlier instead.
    # Real incremental delivery keeps most per-event gaps close to the server's real
    # `time.sleep(0.001)` pace — checking the majority (not every delta, not just the max) keeps
    # this from flaking on a single slow scheduler wakeup.
    assert sum(delta > 0.0003 for delta in deltas) >= len(deltas) // 2


def test_sync_sse_skips_comment_only_and_unrecognized_field_records(
    sync_client: SyncHTTPClient,
) -> None:
    events = list(sync_client.sse("events-weird"))

    assert len(events) == 1
    assert events[0].data == "hello"


def test_sync_sse_raises_on_an_error_status_even_with_raise_for_status_false(
    base_url: str,
) -> None:
    with (
        SyncHTTPClient(base_url=base_url, raise_for_status=False) as client,
        pytest.raises(HTTPResponseError) as exc_info,
    ):
        _ = list(client.sse("boom"))

    assert exc_info.value.status == 500


def test_sync_sse_yields_typed_events_via_struct_class(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events", into=TickEvent))

    assert events[0].data == TickEvent(msg="hello 0", now=0)


@pytest.mark.parametrize("interruptible", [False, True], ids=["blocking", "interruptible"])
def test_sync_sse_transport_error_mid_stream_raises_connection_error(
    sync_client: SyncHTTPClient, *, interruptible: bool
) -> None:
    with pytest.raises(HTTPConnectionError):
        list(sync_client.sse("events-truncated", max_reconnects=0, interruptible=interruptible))


def test_sync_sse_interruptible_raises_on_an_error_status_even_with_raise_for_status_false(
    base_url: str,
) -> None:
    with (
        SyncHTTPClient(base_url=base_url, raise_for_status=False) as client,
        pytest.raises(HTTPResponseError) as exc_info,
    ):
        _ = list(client.sse("boom", interruptible=True))

    assert exc_info.value.status == 500


def _consume_one_event_then_break(sync_client: SyncHTTPClient) -> None:
    for _ in sync_client.sse("events", interruptible=True):
        break


def test_sync_sse_interruptible_early_break_does_not_hang(sync_client: SyncHTTPClient) -> None:
    with ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(_consume_one_event_then_break, sync_client).result(timeout=5)


def test_sync_sse_events_arrive_incrementally_not_buffered_until_stream_end(
    sync_client: SyncHTTPClient,
) -> None:
    """Sync mirror of `test_sse_events_arrive_incrementally_not_buffered_until_stream_end`."""
    previous = time.perf_counter()
    deltas: list[float] = []
    for _ in sync_client.sse("events"):
        now = time.perf_counter()
        deltas.append(now - previous)
        previous = now

    assert len(deltas) == 10
    assert sum(delta > 0.0003 for delta in deltas) >= len(deltas) // 2


async def test_sse_is_not_killed_by_the_client_level_total_timeout(base_url: str) -> None:
    # 6 events at 0.025s spacing is a ~0.15s stream — 3x a 0.05s total `timeout`, which must not
    # apply to an open-ended SSE stream at all. Only the ratio carries the assertion, and a green
    # run never waits on the timeout at all (nothing applies it), so both numbers are scaled down
    # together: the old 0.6s/0.3s pair asserted exactly this at 4x the cost.
    async with HTTPClient(base_url=base_url, timeout=0.05) as client:
        events = [
            event async for event in client.sse("events", params={"interval": 0.025, "count": 6})
        ]

    assert len(events) == 6


def test_sync_sse_is_not_killed_by_the_client_level_total_timeout(base_url: str) -> None:
    with SyncHTTPClient(base_url=base_url, timeout=0.05) as client:
        events = list(client.sse("events", params={"interval": 0.025, "count": 6}))

    assert len(events) == 6


# `read_timeout` also bounds the connect and the wait for the response's head (reqwest's starts
# with the request), which a stalled machine can outlast: a try that times out before its first
# event shows nothing about the gap after it, so it is made again, for up to 2s (five tries in a
# row once fell inside one stall).
async def _first_event_before_a_timed_out_gap(client: HTTPClient) -> SSEEvent[str]:
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        stream = client.sse("events", params={"interval": 0.3, "count": 3}, max_reconnects=0)
        try:
            first = await anext(stream)
        except HTTPTimeoutError:
            continue
        with pytest.raises(HTTPTimeoutError):
            await anext(stream)
        return first
    raise AssertionError("no try's first event arrived within read_timeout")


def _sync_first_event_before_a_timed_out_gap(client: SyncHTTPClient) -> SSEEvent[str]:
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        stream = client.sse("events", params={"interval": 0.3, "count": 3}, max_reconnects=0)
        try:
            first = next(stream)
        except HTTPTimeoutError:
            continue
        with pytest.raises(HTTPTimeoutError):
            next(stream)
        return first
    raise AssertionError("no try's first event arrived within read_timeout")


async def test_sse_read_timeout_bounds_the_idle_gap_between_events(base_url: str) -> None:
    async with HTTPClient(base_url=base_url, read_timeout=0.03) as client:
        first = await _first_event_before_a_timed_out_gap(client)

    assert first.id == "0"


def test_sync_sse_read_timeout_bounds_the_idle_gap_between_events(base_url: str) -> None:
    with SyncHTTPClient(base_url=base_url, read_timeout=0.03) as client:
        first = _sync_first_event_before_a_timed_out_gap(client)

    assert first.id == "0"


async def test_sse_reconnects_after_a_dropped_connection_with_last_event_id(
    client: HTTPClient, server_key: str
) -> None:
    events = [
        event
        async for event in client.sse("events-reconnect", params={"key": server_key}, into=dict)
    ]

    assert [event.id for event in events] == ["0", "1", "2", "3"]
    # The server echoes every `Last-Event-ID` value it received on each connection: none on the
    # first, exactly the last id seen on the reconnect.
    assert [event.data["last"] for event in events] == [[], [], ["1"], ["1"]]


async def test_sse_reconnect_replaces_the_callers_own_last_event_id(
    client: HTTPClient, server_key: str
) -> None:
    # A caller resuming from a stored id sends it on the first connection; a reconnect must send
    # the id this stream has seen since in its place, not as a second value beside it.
    events = [
        event
        async for event in client.sse(
            "events-reconnect",
            params={"key": server_key},
            headers={"Last-Event-ID": "stale"},
            into=dict,
        )
    ]

    assert [event.data["last"] for event in events] == [["stale"], ["stale"], ["1"], ["1"]]


@pytest.mark.parametrize("interruptible", [False, True], ids=["blocking", "interruptible"])
def test_sync_sse_reconnects_after_a_dropped_connection_with_last_event_id(
    sync_client: SyncHTTPClient, server_key: str, *, interruptible: bool
) -> None:
    events = list(
        sync_client.sse(
            "events-reconnect",
            params={"key": server_key},
            into=dict,
            interruptible=interruptible,
        )
    )

    assert [event.id for event in events] == ["0", "1", "2", "3"]
    assert [event.data["last"] for event in events] == [[], [], ["1"], ["1"]]


@pytest.mark.parametrize("interruptible", [False, True], ids=["blocking", "interruptible"])
def test_sync_sse_reconnect_replaces_the_callers_own_last_event_id(
    sync_client: SyncHTTPClient, server_key: str, *, interruptible: bool
) -> None:
    events = list(
        sync_client.sse(
            "events-reconnect",
            params={"key": server_key},
            headers={"Last-Event-ID": "stale"},
            into=dict,
            interruptible=interruptible,
        )
    )

    assert [event.data["last"] for event in events] == [["stale"], ["stale"], ["1"], ["1"]]


async def test_sse_honours_the_server_retry_field_for_the_reconnect_delay(
    client: HTTPClient, server_key: str
) -> None:
    # The server sends `retry: 20` (ms) before dropping; the caller's own 5s `reconnect_delay`
    # must be overridden by it, or this test takes 5 seconds.
    start = time.perf_counter()
    events = [
        event
        async for event in client.sse(
            "events-reconnect", params={"key": server_key}, reconnect_delay=5.0
        )
    ]

    assert len(events) == 4
    assert time.perf_counter() - start < 2.0


async def test_sse_max_reconnects_zero_raises_the_transport_error(
    client: HTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        [
            event
            async for event in client.sse(
                "events-reconnect", params={"key": server_key}, max_reconnects=0
            )
        ]


async def test_sse_reconnect_on_close_reconnects_until_the_budget_is_spent(
    client: HTTPClient, server_key: str
) -> None:
    # 3 connections each yield one event then close; each event resets the consecutive-reconnect
    # budget, so `max_reconnects=1` still sees all three — then one empty reconnect spends it.
    events = [
        event
        async for event in client.sse(
            "events-close-count",
            params={"key": server_key, "events": 3},
            into=dict,
            max_reconnects=1,
            reconnect_delay=0.01,
            reconnect_on_close=True,
        )
    ]

    assert [event.id for event in events] == ["1", "2", "3"]
    assert [event.data["last"] for event in events] == [None, "1", "2"]


def test_sync_sse_reconnect_on_close_reconnects_until_the_budget_is_spent(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events = list(
        sync_client.sse(
            "events-close-count",
            params={"key": server_key, "events": 3},
            into=dict,
            max_reconnects=1,
            reconnect_delay=0.01,
            reconnect_on_close=True,
        )
    )

    assert [event.id for event in events] == ["1", "2", "3"]
    assert [event.data["last"] for event in events] == [None, "1", "2"]


async def test_sse_clean_close_ends_the_stream_by_default(
    client: HTTPClient, server_key: str
) -> None:
    events = [
        event
        async for event in client.sse(
            "events-close-count", params={"key": server_key}, reconnect_delay=0.01
        )
    ]

    assert [event.id for event in events] == ["1"]


async def test_sse_204_ends_the_stream_even_with_reconnect_on_close(client: HTTPClient) -> None:
    events = [
        event
        async for event in client.sse(
            "events-no-content", reconnect_on_close=True, reconnect_delay=0.01
        )
    ]

    assert events == []


def test_sync_sse_204_ends_the_stream_even_with_reconnect_on_close(
    sync_client: SyncHTTPClient,
) -> None:
    events = list(
        sync_client.sse("events-no-content", reconnect_on_close=True, reconnect_delay=0.01)
    )

    assert events == []


async def test_sse_rejects_a_non_event_stream_content_type(client: HTTPClient) -> None:
    with pytest.raises(ValueError, match="text/event-stream"):
        [event async for event in client.sse("events-wrong-content-type")]


def test_sync_sse_rejects_a_non_event_stream_content_type(sync_client: SyncHTTPClient) -> None:
    with pytest.raises(ValueError, match="text/event-stream"):
        list(sync_client.sse("events-wrong-content-type"))


async def test_sse_spec_edge_cases_bom_bare_cr_and_persisted_id(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events-spec-edge-cases")]

    # `id: 7` arrived on a data-less record and must persist onto the next two events; the
    # bare `id` line then resets the buffer, so the last event has no id.
    assert [(event.id, event.data) for event in events] == [("7", "a"), ("7", "b"), ("", "c")]


def test_sync_sse_spec_edge_cases_bom_bare_cr_and_persisted_id(
    sync_client: SyncHTTPClient,
) -> None:
    events = list(sync_client.sse("events-spec-edge-cases"))

    assert [(event.id, event.data) for event in events] == [("7", "a"), ("7", "b"), ("", "c")]


async def test_sse_finds_record_boundaries_split_across_single_byte_chunks(
    client: HTTPClient,
) -> None:
    events = [event async for event in client.sse("events-byte-by-byte", max_reconnects=0)]

    assert [event.data for event in events] == ["a", "b", "c"]


def test_sync_sse_finds_record_boundaries_split_across_single_byte_chunks(
    sync_client: SyncHTTPClient,
) -> None:
    events = list(sync_client.sse("events-byte-by-byte", max_reconnects=0))

    assert [event.data for event in events] == ["a", "b", "c"]


async def test_sse_empty_event_field_dispatches_as_message(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events-lenient", max_reconnects=0)]

    assert events[0].event == "message"


async def test_sse_invalid_utf8_is_replaced_not_raised(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events-lenient", max_reconnects=0)]

    assert events[1].data == "bad-�-byte"


def test_sse_events_compare_and_print_by_value() -> None:
    event = SSEEvent(id="1", event="tick", data="payload")
    same = SSEEvent(id="1", event="tick", data="payload")

    assert event == same
    assert event != SSEEvent(id="2", event="tick", data="payload")
    assert event != "not-an-event"
    assert repr(event) == "SSEEvent(id='1', event='tick', data='payload')"


def _fields_events() -> list[SSEEvent[str]]:
    # What `/events-fields` must parse to: see its comment in `_server.py`.
    return [
        SSEEvent(id="", event="message", data="line-1\nline-2"),
        SSEEvent(id="", event="message", data="no-space"),
        SSEEvent(id="", event="message", data=" two-spaces"),
        SSEEvent(id="", event="message", data=""),
        SSEEvent(id="", event="message", data="bad-retry"),
        SSEEvent(id="", event="message", data="nul-id"),
        SSEEvent(id="5", event="message", data="after-id"),
    ]


async def test_sse_parses_every_field_rule_of_the_event_stream_format(
    client: HTTPClient,
) -> None:
    events = [event async for event in client.sse("events-fields", max_reconnects=0)]

    assert events == _fields_events()


def test_sync_sse_parses_every_field_rule_of_the_event_stream_format(
    sync_client: SyncHTTPClient,
) -> None:
    events = list(sync_client.sse("events-fields", max_reconnects=0))

    assert events == _fields_events()


async def test_sse_asks_for_an_event_stream(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events-echo-accept", into=list[str])]

    assert [event.data for event in events] == [["text/event-stream"]]


def test_sync_sse_asks_for_an_event_stream(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events-echo-accept", into=list[str]))

    assert [event.data for event in events] == [["text/event-stream"]]


async def test_sse_max_reconnects_none_never_gives_up(client: HTTPClient, server_key: str) -> None:
    # Six event-less drops in a row, one more than the default budget of five.
    events = [
        event.data
        async for event in client.sse(
            "events-drops",
            params={"key": server_key, "drops": 6},
            max_reconnects=None,
            reconnect_delay=0.001,
        )
    ]

    assert events == ["done"]


def test_sync_sse_max_reconnects_none_never_gives_up(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events = [
        event.data
        for event in sync_client.sse(
            "events-drops",
            params={"key": server_key, "drops": 6},
            max_reconnects=None,
            reconnect_delay=0.001,
        )
    ]

    assert events == ["done"]


async def test_sse_reconnect_budget_counts_only_consecutive_event_less_reconnects(
    client: HTTPClient, server_key: str
) -> None:
    # Three drops against a budget of one: each connection delivered an event first, which
    # resets the budget, so the stream gets through to the end.
    events = [
        event.data
        async for event in client.sse(
            "events-drops",
            params={"key": server_key, "drops": 3, "with_event": 1},
            max_reconnects=1,
            reconnect_delay=0.001,
        )
    ]

    assert events == ["dropped-1", "dropped-2", "dropped-3", "done"]


def test_sync_sse_reconnect_budget_counts_only_consecutive_event_less_reconnects(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events = [
        event.data
        for event in sync_client.sse(
            "events-drops",
            params={"key": server_key, "drops": 3, "with_event": 1},
            max_reconnects=1,
            reconnect_delay=0.001,
        )
    ]

    assert events == ["dropped-1", "dropped-2", "dropped-3", "done"]


async def test_sse_gives_up_after_max_reconnects_event_less_reconnects(
    client: HTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        [
            event
            async for event in client.sse(
                "events-drops",
                params={"key": server_key, "drops": 2},
                max_reconnects=1,
                reconnect_delay=0.001,
            )
        ]


def test_sync_sse_gives_up_after_max_reconnects_event_less_reconnects(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        list(
            sync_client.sse(
                "events-drops",
                params={"key": server_key, "drops": 2},
                max_reconnects=1,
                reconnect_delay=0.001,
            )
        )


async def _collect_events_then_status(
    client: HTTPClient, server_key: str, events: list[str]
) -> None:
    async for event in client.sse(
        "events-then-status", params={"key": server_key, "status": 503}, reconnect_delay=0.001
    ):
        events.append(event.data)


def _collect_events_then_status_sync(
    client: SyncHTTPClient, server_key: str, events: list[str]
) -> None:
    events.extend(
        event.data
        for event in client.sse(
            "events-then-status", params={"key": server_key, "status": 503}, reconnect_delay=0.001
        )
    )


async def test_sse_raises_an_error_status_on_a_reconnect_rather_than_reconnecting(
    client: HTTPClient, server_key: str
) -> None:
    events: list[str] = []
    with pytest.raises(HTTPResponseError) as exc_info:
        await _collect_events_then_status(client, server_key, events)

    assert events == ["first"]
    assert exc_info.value.status == 503


def test_sync_sse_raises_an_error_status_on_a_reconnect_rather_than_reconnecting(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events: list[str] = []
    with pytest.raises(HTTPResponseError) as exc_info:
        _collect_events_then_status_sync(sync_client, server_key, events)

    assert events == ["first"]
    assert exc_info.value.status == 503


async def test_sse_reconnects_after_a_redirect_loop(base_url: str, server_key: str) -> None:
    # Unlike a plain verb's retries, `sse()` treats a redirect loop as possibly transient: two
    # whole chains (a request plus its two hops each) before the budget of one runs out.
    async with HTTPClient(base_url=base_url, max_redirects=2) as client:
        with pytest.raises(HTTPTransportError):
            [
                event
                async for event in client.sse(
                    "redirect-loop-counted",
                    params={"key": server_key},
                    max_reconnects=1,
                    reconnect_delay=0.001,
                )
            ]
        hits = (await client.get("hits", params={"key": server_key}, into=dict)).data

    assert hits == {"hits": 6}


def test_sync_sse_reconnects_after_a_redirect_loop(base_url: str, server_key: str) -> None:
    with SyncHTTPClient(base_url=base_url, max_redirects=2) as client:
        with pytest.raises(HTTPTransportError):
            list(
                client.sse(
                    "redirect-loop-counted",
                    params={"key": server_key},
                    max_reconnects=1,
                    reconnect_delay=0.001,
                )
            )
        hits = client.get("hits", params={"key": server_key}, into=dict).data

    assert hits == {"hits": 6}


def test_sync_sse_honours_the_server_retry_field_for_the_reconnect_delay(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    start = time.perf_counter()
    events = list(
        sync_client.sse("events-reconnect", params={"key": server_key}, reconnect_delay=5.0)
    )

    assert len(events) == 4
    assert time.perf_counter() - start < 2.0


def test_sync_sse_max_reconnects_zero_raises_the_transport_error(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    with pytest.raises(HTTPConnectionError):
        list(sync_client.sse("events-reconnect", params={"key": server_key}, max_reconnects=0))


def test_sync_sse_clean_close_ends_the_stream_by_default(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events = list(
        sync_client.sse("events-close-count", params={"key": server_key}, reconnect_delay=0.01)
    )

    assert [event.id for event in events] == ["1"]


def test_sync_sse_empty_event_field_dispatches_as_message(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events-lenient", max_reconnects=0))

    assert events[0].event == "message"


def test_sync_sse_invalid_utf8_is_replaced_not_raised(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events-lenient", max_reconnects=0))

    assert events[1].data == "bad-�-byte"


class EchoedPost(Struct):
    method: str
    body: str
    content_type: str | None
    last: list[str]


async def _collect_echoed_content_post(
    client: HTTPClient, server_key: str, events: list[EchoedPost]
) -> None:
    async for event in client.sse_post(
        "events-echo-body", params={"key": server_key}, content="content", into=EchoedPost
    ):
        events.append(event.data)


def _collect_echoed_data_post_sync(
    client: SyncHTTPClient, server_key: str, events: list[EchoedPost]
) -> None:
    events.extend(
        event.data
        for event in client.sse_post(
            "events-echo-body", params={"key": server_key}, data={"data": "data"}, into=EchoedPost
        )
    )


async def test_sse_post_reconnects_re_sending_the_json_body_when_opted_in(
    client: HTTPClient, server_key: str
) -> None:
    events = [
        event.data
        async for event in client.sse_post(
            "events-echo-body",
            params={"key": server_key},
            json={"prompt": "prompt"},
            into=EchoedPost,
            max_reconnects=1,
            reconnect_delay=0.001,
        )
    ]

    assert events == [
        EchoedPost("POST", '{"prompt":"prompt"}', "application/json", []),
        EchoedPost("POST", '{"prompt":"prompt"}', "application/json", ["1"]),
    ]


def test_sync_sse_post_reconnects_re_sending_the_json_body_when_opted_in(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events = [
        event.data
        for event in sync_client.sse_post(
            "events-echo-body",
            params={"key": server_key},
            json={"prompt": "prompt"},
            into=EchoedPost,
            max_reconnects=1,
            reconnect_delay=0.001,
        )
    ]

    assert events == [
        EchoedPost("POST", '{"prompt":"prompt"}', "application/json", []),
        EchoedPost("POST", '{"prompt":"prompt"}', "application/json", ["1"]),
    ]


async def test_sse_post_raises_a_dropped_stream_instead_of_reconnecting_by_default(
    client: HTTPClient, server_key: str
) -> None:
    events: list[EchoedPost] = []
    with pytest.raises(HTTPConnectionError):
        await _collect_echoed_content_post(client, server_key, events)

    hits = (await client.get("hits", params={"key": server_key}, into=dict)).data["hits"]
    assert events == [EchoedPost("POST", "content", None, [])]
    assert hits == 1


def test_sync_sse_post_raises_a_dropped_stream_instead_of_reconnecting_by_default(
    sync_client: SyncHTTPClient, server_key: str
) -> None:
    events: list[EchoedPost] = []
    with pytest.raises(HTTPConnectionError):
        _collect_echoed_data_post_sync(sync_client, server_key, events)

    hits = sync_client.get("hits", params={"key": server_key}, into=dict).data["hits"]
    assert events == [EchoedPost("POST", "data=data", "application/x-www-form-urlencoded", [])]
    assert hits == 1


async def test_sse_post_raises_on_an_error_status(client: HTTPClient) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        _ = [event async for event in client.sse_post("missing", json={"prompt": "prompt"})]

    assert exc_info.value.status == 404


def test_sync_sse_post_raises_on_an_error_status(sync_client: SyncHTTPClient) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        _ = list(sync_client.sse_post("missing", json={"prompt": "prompt"}))

    assert exc_info.value.status == 404


class ChatChunk(Struct):
    text: str


def _parse_chunk(data: str) -> ChatChunk | None:
    return None if data == "[DONE]" else msgspec.json.decode(data, type=ChatChunk)


def _reject(data: str) -> str:
    raise LookupError(data)


def _add_chat_stream(lothc_mocker: LOTHCMocker, method: str) -> None:
    lothc_mocker.mock(method, path="/chat").with_data(
        b'data: {"text": "text"}\n\ndata: [DONE]\n\n'
    ).with_headers({"Content-Type": "text/event-stream"})


async def test_sse_post_parser_skips_the_events_it_returns_none_for(
    client: HTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    _add_chat_stream(lothc_mocker, "POST")

    events = [
        event
        async for event in client.sse_post("chat", json={"prompt": "prompt"}, parser=_parse_chunk)
    ]

    assert_type(events, list[SSEEvent[ChatChunk]])
    assert events == [SSEEvent(data=ChatChunk("text"))]


def test_sync_sse_post_parser_skips_the_events_it_returns_none_for(
    sync_client: SyncHTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    _add_chat_stream(lothc_mocker, "POST")

    events = list(sync_client.sse_post("chat", json={"prompt": "prompt"}, parser=_parse_chunk))

    assert_type(events, list[SSEEvent[ChatChunk]])
    assert events == [SSEEvent(data=ChatChunk("text"))]


async def test_sse_parser_skips_the_events_it_returns_none_for(
    client: HTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    _add_chat_stream(lothc_mocker, "GET")

    events = [event async for event in client.sse("chat", parser=_parse_chunk)]

    assert_type(events, list[SSEEvent[ChatChunk]])
    assert events == [SSEEvent(data=ChatChunk("text"))]


def test_sync_sse_parser_skips_the_events_it_returns_none_for(
    sync_client: SyncHTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    _add_chat_stream(lothc_mocker, "GET")

    events = list(sync_client.sse("chat", parser=_parse_chunk))

    assert_type(events, list[SSEEvent[ChatChunk]])
    assert events == [SSEEvent(data=ChatChunk("text"))]


async def test_sse_post_parser_error_is_a_decode_error(
    client: HTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    _add_chat_stream(lothc_mocker, "POST")

    with pytest.raises(HTTPDecodeError) as exc_info:
        _ = [event async for event in client.sse_post("chat", parser=_reject)]

    parse_error = exc_info.value.parse_error
    assert exc_info.value.body == b'{"text": "text"}'
    assert isinstance(parse_error, ValueError)
    assert isinstance(parse_error.__cause__, LookupError)


def test_sync_sse_post_parser_error_is_a_decode_error(
    sync_client: SyncHTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    _add_chat_stream(lothc_mocker, "POST")

    with pytest.raises(HTTPDecodeError) as exc_info:
        _ = list(sync_client.sse_post("chat", parser=_reject))

    parse_error = exc_info.value.parse_error
    assert exc_info.value.body == b'{"text": "text"}'
    assert isinstance(parse_error, ValueError)
    assert isinstance(parse_error.__cause__, LookupError)


async def test_sse_post_refuses_parser_with_into(
    client: HTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    with pytest.raises(TypeError, match="at most one of 'into' or 'parser'"):
        client.sse_post("chat", into=cast(Any, str), parser=_parse_chunk)

    assert lothc_mocker.get_call_count() == 0


def test_sync_sse_post_refuses_parser_with_into(
    sync_client: SyncHTTPClient, lothc_mocker: LOTHCMocker
) -> None:
    with pytest.raises(TypeError, match="at most one of 'into' or 'parser'"):
        sync_client.sse_post("chat", into=cast(Any, str), parser=_parse_chunk)

    assert lothc_mocker.get_call_count() == 0
