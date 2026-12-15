"""`into=` targets that need neither decode extra: this module deliberately never names either
library, so `task test-no-extras` runs it with both uninstalled."""

import json
import typing
from collections import OrderedDict, defaultdict
from collections.abc import Mapping
from typing import Any, assert_type

import pytest

from lothc import HTTPClient, HTTPDecodeError, HTTPResponseError, SyncHTTPClient


class ItemDict(dict[str, Any]):
    pass


class TextError(HTTPResponseError[str]):
    pass


async def test_get_into_bytes_returns_the_raw_body(client: HTTPClient) -> None:
    body = (await client.get("items/7", into=bytes)).data

    assert json.loads(body) == {"id": 7, "name": "item-7"}


def test_sync_get_into_bytes_returns_the_raw_body(sync_client: SyncHTTPClient) -> None:
    body = sync_client.get("items/7", into=bytes).data

    assert json.loads(body) == {"id": 7, "name": "item-7"}


async def test_get_into_dict_decodes_a_json_object(client: HTTPClient) -> None:
    item = (await client.get("items/7", into=dict)).data

    assert item == {"id": 7, "name": "item-7"}


async def test_get_into_dict_str_any_decodes_a_json_object(client: HTTPClient) -> None:
    item = (await client.get("items/7", into=dict[str, Any])).data

    assert item == {"id": 7, "name": "item-7"}


def test_sync_get_into_dict_str_any_decodes_a_json_object(sync_client: SyncHTTPClient) -> None:
    item = sync_client.get("items/7", into=dict[str, Any]).data

    assert item == {"id": 7, "name": "item-7"}


async def test_stream_get_into_bytes_yields_raw_chunks(client: HTTPClient) -> None:
    chunks = [chunk async for chunk in client.stream_get("binary", into=bytes)]

    assert b"".join(chunks) == b"AAA\nBBB\x00\nCCC"


def test_sync_stream_get_into_dict_str_any_decodes_each_line(sync_client: SyncHTTPClient) -> None:
    lines = list(sync_client.stream_get("ndjson", params={"count": 2}, into=dict[str, Any]))

    assert lines == [{"i": 0}, {"i": 1}]


async def test_sse_into_bytes_keeps_data_raw(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events", params={"count": 1}, into=bytes)]

    assert events[0].data == b'{"msg": "hello 0", "now": 0}'


@pytest.mark.parametrize("form", [OrderedDict, defaultdict, ItemDict])
async def test_get_into_a_dict_subclass_builds_that_subclass(
    client: HTTPClient,
    form: type[dict[Any, Any]],
) -> None:
    item = (await client.get("items/7", into=form)).data

    assert type(item) is form
    assert item == {"id": 7, "name": "item-7"}


@pytest.mark.parametrize("form", [OrderedDict, defaultdict, ItemDict])
def test_sync_get_into_a_dict_subclass_builds_that_subclass(
    sync_client: SyncHTTPClient,
    form: type[dict[Any, Any]],
) -> None:
    item = sync_client.get("items/7", into=form).data

    assert type(item) is form
    assert item == {"id": 7, "name": "item-7"}


async def test_get_into_a_defaultdict_has_no_default_factory(client: HTTPClient) -> None:
    item = (await client.get("items/7", into=defaultdict)).data

    assert isinstance(item, defaultdict)
    assert item.default_factory is None


async def test_stream_get_into_a_dict_subclass_builds_it_per_line(client: HTTPClient) -> None:
    lines = [line async for line in client.stream_get("ndjson", params={"count": 2}, into=ItemDict)]

    assert [type(line) for line in lines] == [ItemDict, ItemDict]
    assert lines == [{"i": 0}, {"i": 1}]


def test_sync_stream_get_into_a_dict_subclass_builds_it_per_line(
    sync_client: SyncHTTPClient,
) -> None:
    lines = list(sync_client.stream_get("ndjson", params={"count": 2}, into=OrderedDict))

    assert [type(line) for line in lines] == [OrderedDict, OrderedDict]


async def test_get_into_str_returns_the_body_text_unparsed(client: HTTPClient) -> None:
    text = (await client.get("json-literal", params={"value": "hello"}, into=str)).data

    assert_type(text, str)
    assert text == "hello"


def test_sync_get_into_str_returns_the_body_text_unparsed(sync_client: SyncHTTPClient) -> None:
    text = sync_client.get("json-literal", params={"value": '"a"'}, into=str).data

    assert_type(text, str)
    assert text == '"a"'


async def test_get_into_str_rejects_invalid_utf8(client: HTTPClient) -> None:
    with pytest.raises(HTTPDecodeError) as exc_info:
        await client.get("invalid-utf8", into=str)

    assert isinstance(exc_info.value.parse_error, UnicodeDecodeError)
    assert exc_info.value.body == b"\xff\xfe"


async def test_sse_into_str_matches_the_default(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events-weird", into=str)]

    assert_type(events[0].data, str)
    assert [event.data for event in events] == ["hello"]


def test_sync_sse_into_str_matches_the_default(sync_client: SyncHTTPClient) -> None:
    default = [event.data for event in sync_client.sse("events", params={"count": 2})]
    as_str = [event.data for event in sync_client.sse("events", params={"count": 2}, into=str)]

    assert as_str == default


async def test_stream_get_into_str_yields_each_raw_line(client: HTTPClient) -> None:
    lines = [line async for line in client.stream_get("binary", into=str)]

    assert_type(lines, list[str])
    assert lines == ["AAA", "BBB\x00", "CCC"]


def test_sync_stream_post_into_str_yields_each_raw_line(sync_client: SyncHTTPClient) -> None:
    lines = list(sync_client.stream_post("ndjson-echo", json={"n": 2}, into=str))

    assert_type(lines, list[str])
    assert lines == ['{"i": 0}', '{"i": 1}']


async def test_a_str_pinned_error_is_the_body_text(client: HTTPClient) -> None:
    with pytest.raises(TextError) as exc_info:
        await client.get("invalid-json-error", raises=TextError)

    assert exc_info.value.problem == "<html><body>502 Bad Gateway</body></html>"
    assert exc_info.value.parse_error is None


def test_sync_a_str_pinned_error_is_the_body_text(sync_client: SyncHTTPClient) -> None:
    with pytest.raises(TextError) as exc_info:
        sync_client.get("invalid-json-error", raises=TextError)

    assert exc_info.value.problem == "<html><body>502 Bad Gateway</body></html>"


class DeepDict(dict[str, Any]):
    pass


class DeepDictError(HTTPResponseError[DeepDict]):
    pass


class RejectingDict(dict[str, Any]):
    def __init__(self, *args: object) -> None:
        raise TypeError(f"rejected {args!r}")


class RejectingDictError(HTTPResponseError[RejectingDict]):
    pass


async def test_a_deeply_nested_error_body_gives_no_error(client: HTTPClient) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        await client.get("deeply-nested-error")

    assert exc_info.value.status == 500
    assert exc_info.value.problem is None


def test_sync_a_deeply_nested_error_body_gives_no_error(sync_client: SyncHTTPClient) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        sync_client.get("deeply-nested-error")

    assert exc_info.value.status == 500
    assert exc_info.value.problem is None


async def test_a_deeply_nested_body_for_a_pinned_error_sets_parse_error(
    client: HTTPClient,
) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        await client.get("deeply-nested-error", raises=DeepDictError)

    # A pinned type that doesn't decode the body doesn't match: plain `HTTPResponseError`.
    assert type(exc_info.value) is HTTPResponseError
    assert exc_info.value.problem is None
    assert isinstance(exc_info.value.parse_error, ValueError)
    assert isinstance(exc_info.value.parse_error.__cause__, RecursionError)


def test_sync_a_deeply_nested_body_for_a_pinned_error_sets_parse_error(
    sync_client: SyncHTTPClient,
) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        sync_client.get("deeply-nested-error", raises=DeepDictError)

    # A pinned type that doesn't decode the body doesn't match: plain `HTTPResponseError`.
    assert type(exc_info.value) is HTTPResponseError
    assert exc_info.value.problem is None
    assert isinstance(exc_info.value.parse_error, ValueError)
    assert isinstance(exc_info.value.parse_error.__cause__, RecursionError)


async def test_a_pinned_dict_subclass_rejecting_the_body_sets_parse_error(
    client: HTTPClient,
) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        await client.get("boom", raises=RejectingDictError)

    # A pinned type that doesn't decode the body doesn't match: plain `HTTPResponseError`.
    assert type(exc_info.value) is HTTPResponseError
    assert exc_info.value.status == 500
    assert type(exc_info.value.problem) is dict
    assert isinstance(exc_info.value.parse_error, ValueError)
    assert isinstance(exc_info.value.parse_error.__cause__, TypeError)


def test_sync_a_pinned_dict_subclass_rejecting_the_body_sets_parse_error(
    sync_client: SyncHTTPClient,
) -> None:
    with pytest.raises(HTTPResponseError) as exc_info:
        sync_client.get("boom", raises=RejectingDictError)

    # A pinned type that doesn't decode the body doesn't match: plain `HTTPResponseError`.
    assert type(exc_info.value) is HTTPResponseError
    assert exc_info.value.status == 500
    assert type(exc_info.value.problem) is dict
    assert isinstance(exc_info.value.parse_error, ValueError)
    assert isinstance(exc_info.value.parse_error.__cause__, TypeError)


async def test_a_deeply_nested_body_is_a_decode_error_chained_to_the_recursion_error(
    client: HTTPClient,
) -> None:
    with pytest.raises(HTTPDecodeError) as exc_info:
        await client.get("deeply-nested", into=dict)

    assert exc_info.value.status == 200
    assert exc_info.value.body_start == b"[" * 100
    assert isinstance(exc_info.value.__cause__, RecursionError)
    assert exc_info.value.parse_error.__cause__ is exc_info.value.__cause__


def test_sync_a_deeply_nested_body_is_a_decode_error_chained_to_the_recursion_error(
    sync_client: SyncHTTPClient,
) -> None:
    with pytest.raises(HTTPDecodeError) as exc_info:
        sync_client.get("deeply-nested", into=dict)

    assert isinstance(exc_info.value.__cause__, RecursionError)
    assert exc_info.value.parse_error.__cause__ is exc_info.value.__cause__


async def test_a_dict_subclass_rejecting_a_successful_body_raises_its_own_error(
    client: HTTPClient,
) -> None:
    # The caller's own constructor raised it: not a decode failure lothc wraps.
    with pytest.raises(TypeError, match="rejected"):
        await client.get("items/7", into=RejectingDict)


def test_sync_a_dict_subclass_rejecting_a_successful_body_raises_its_own_error(
    sync_client: SyncHTTPClient,
) -> None:
    with pytest.raises(TypeError, match="rejected"):
        sync_client.get("items/7", into=RejectingDict)


def test_sync_get_into_str_rejects_invalid_utf8(sync_client: SyncHTTPClient) -> None:
    with pytest.raises(HTTPDecodeError) as exc_info:
        sync_client.get("invalid-utf8", into=str)

    assert isinstance(exc_info.value.parse_error, UnicodeDecodeError)


async def test_get_into_dict_rejects_invalid_json(client: HTTPClient) -> None:
    with pytest.raises(HTTPDecodeError) as exc_info:
        await client.get("invalid-json", into=dict)

    assert isinstance(exc_info.value.parse_error, json.JSONDecodeError)
    assert exc_info.value.body == b"{not json"


async def test_stream_get_into_str_keeps_blank_lines_and_strips_crlf(client: HTTPClient) -> None:
    lines = [line async for line in client.stream_get("crlf-text", into=str)]

    assert lines == ["a", "b", "", "c"]


def test_sync_stream_get_into_str_keeps_blank_lines_and_strips_crlf(
    sync_client: SyncHTTPClient,
) -> None:
    lines = list(sync_client.stream_get("crlf-text", into=str))

    assert lines == ["a", "b", "", "c"]


async def test_stream_get_into_dict_still_skips_blank_crlf_lines(client: HTTPClient) -> None:
    lines = [
        line
        async for line in client.stream_get(
            "ndjson-blank-line", params={"count": 2, "newline": "crlf"}, into=dict
        )
    ]

    assert lines == [{"i": 0}, {"i": 1}]


async def test_get_into_typing_dict_str_any_decodes_a_json_object(client: HTTPClient) -> None:
    item = (await client.get("items/7", into=typing.Dict[str, Any])).data  # noqa: UP006

    assert item == {"id": 7, "name": "item-7"}


def test_sync_get_into_typing_dict_str_any_decodes_a_json_object(
    sync_client: SyncHTTPClient,
) -> None:
    item = sync_client.get("items/7", into=typing.Dict[str, Any]).data  # noqa: UP006

    assert item == {"id": 7, "name": "item-7"}


async def test_get_into_mapping_str_any_decodes_a_json_object(client: HTTPClient) -> None:
    item = (await client.get("items/7", into=Mapping[str, Any])).data

    assert item == {"id": 7, "name": "item-7"}


def test_sync_get_into_mapping_str_any_decodes_a_json_object(sync_client: SyncHTTPClient) -> None:
    item = sync_client.get("items/7", into=Mapping[str, Any]).data

    assert item == {"id": 7, "name": "item-7"}


async def test_get_into_mapping_str_any_rejects_a_json_array(client: HTTPClient) -> None:
    with pytest.raises(HTTPDecodeError, match="Expected a JSON object"):
        await client.get("json-array", into=Mapping[str, Any])


def test_sync_sse_into_bytes_keeps_data_raw(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events", params={"count": 1}, into=bytes))

    assert_type(events[0].data, bytes)
    assert events[0].data == b'{"msg": "hello 0", "now": 0}'


async def test_sse_default_data_is_the_raw_text(client: HTTPClient) -> None:
    events = [event async for event in client.sse("events", params={"count": 1})]

    assert_type(events[0].data, str)
    assert events[0].data == '{"msg": "hello 0", "now": 0}'


def test_sync_sse_default_data_is_the_raw_text(sync_client: SyncHTTPClient) -> None:
    events = list(sync_client.sse("events", params={"count": 1}))

    assert_type(events[0].data, str)
    assert events[0].data == '{"msg": "hello 0", "now": 0}'


@pytest.fixture(
    name="accepted_json_body",
    params=[
        pytest.param(b'{"a":1,"b":2,"a":3}', id="duplicate-keys"),
        pytest.param(b'{"a":18446744073709551616,"b":-9223372036854775809}', id="int-past-64-bits"),
        pytest.param(b'{"a":' + b"9" * 1000 + b"}", id="int-of-1000-digits"),
        pytest.param(b'{"a":1e400,"b":-1e400}', id="float-overflow"),
        pytest.param(b'{"a":1e-400}', id="float-underflow"),
        pytest.param(b'{"a":-0,"b":-0.0}', id="minus-zero"),
        pytest.param(
            b'{"a":0.1,"b":0.30000000000000004,"c":1.7976931348623157e308,"d":5e-324}',
            id="float-round-trip",
        ),
        pytest.param(
            b'{"a":1.00000000000000011102230246251565404236316680908203125}', id="long-float"
        ),
        pytest.param(b'{"a":NaN,"b":Infinity,"c":-Infinity}', id="nan-and-infinity"),
        pytest.param(rb'{"a":"\ud800","b":"\udc00"}', id="lone-surrogate-escapes"),
        pytest.param(b'{"a":"\\ud83d\\ude00","b":"\\u0000"}', id="surrogate-pair-and-nul-escapes"),
        pytest.param(b'{"a":"\xed\xa0\x80"}', id="utf8-encoded-surrogate"),
        pytest.param(b'\xef\xbb\xbf{"a":1}', id="utf8-bom"),
        pytest.param('{"a":1}'.encode("utf-16"), id="utf16"),
        pytest.param('{"a":1}'.encode("utf-32-le"), id="utf32"),
        pytest.param(b' \n\t{"a":1}\r\n ', id="surrounding-whitespace"),
        pytest.param('{"é":"😀"}'.encode(), id="non-ascii"),
    ],
)
def _accepted_json_body(request: pytest.FixtureRequest) -> bytes:
    return request.param


@pytest.fixture(
    name="rejected_json_body",
    params=[
        pytest.param(b"", id="empty"),
        pytest.param(b"  ", id="whitespace-only"),
        pytest.param(b'{"a":1} x', id="trailing-data"),
        pytest.param(b'{"a":1,}', id="trailing-comma"),
        pytest.param(b'{"a":"\x01"}', id="control-character"),
        pytest.param(b'{"a":"\xff"}', id="invalid-utf8"),
        pytest.param(b'{"a":' + b"1" * 5000 + b"}", id="int-past-digit-limit"),
    ],
)
def _rejected_json_body(request: pytest.FixtureRequest) -> bytes:
    return request.param


async def test_put_into_dict_decodes_like_stdlib_json(
    client: HTTPClient, accepted_json_body: bytes
) -> None:
    item = (await client.put("echo-raw-body", content=accepted_json_body, into=dict)).data
    ordered = (await client.put("echo-raw-body", content=accepted_json_body, into=OrderedDict)).data

    # `repr`, so `-0.0` and `0`, `1` and `1.0`, and `nan` (never equal to itself) all count.
    assert repr(item) == repr(json.loads(accepted_json_body))
    assert repr(ordered) == repr(OrderedDict(json.loads(accepted_json_body)))


def test_sync_put_into_dict_decodes_like_stdlib_json(
    sync_client: SyncHTTPClient, accepted_json_body: bytes
) -> None:
    item = sync_client.put("echo-raw-body", content=accepted_json_body, into=dict).data
    ordered = sync_client.put("echo-raw-body", content=accepted_json_body, into=OrderedDict).data

    assert repr(item) == repr(json.loads(accepted_json_body))
    assert repr(ordered) == repr(OrderedDict(json.loads(accepted_json_body)))


async def test_put_into_dict_fails_like_stdlib_json(
    client: HTTPClient, rejected_json_body: bytes
) -> None:
    with pytest.raises(ValueError) as stdlib_info:  # noqa: PT011
        json.loads(rejected_json_body)
    with pytest.raises(HTTPDecodeError) as exc_info:
        await client.put("echo-raw-body", content=rejected_json_body, into=dict)

    parse_error = exc_info.value.parse_error
    assert type(parse_error) is type(stdlib_info.value)
    assert str(parse_error) == str(stdlib_info.value)
    assert repr(parse_error.__context__) == repr(stdlib_info.value.__context__)


def test_sync_put_into_dict_fails_like_stdlib_json(
    sync_client: SyncHTTPClient, rejected_json_body: bytes
) -> None:
    with pytest.raises(ValueError) as stdlib_info:  # noqa: PT011
        json.loads(rejected_json_body)
    with pytest.raises(HTTPDecodeError) as exc_info:
        sync_client.put("echo-raw-body", content=rejected_json_body, into=dict)

    parse_error = exc_info.value.parse_error
    assert type(parse_error) is type(stdlib_info.value)
    assert str(parse_error) == str(stdlib_info.value)
    assert repr(parse_error.__context__) == repr(stdlib_info.value.__context__)


async def test_put_into_dict_nested_as_deep_as_stdlib_json_allows(client: HTTPClient) -> None:
    body = b'{"a":' + b"[" * 40000 + b"]" * 40000 + b"}"
    try:
        json.loads(body)
    except RecursionError:
        pytest.skip("too deep for stdlib json on this Python and platform")

    item = (await client.put("echo-raw-body", content=body, into=dict)).data

    assert list(item) == ["a"]


def test_sync_put_into_dict_nested_as_deep_as_stdlib_json_allows(
    sync_client: SyncHTTPClient,
) -> None:
    body = b'{"a":' + b"[" * 40000 + b"]" * 40000 + b"}"
    try:
        json.loads(body)
    except RecursionError:
        pytest.skip("too deep for stdlib json on this Python and platform")

    item = sync_client.put("echo-raw-body", content=body, into=dict).data

    assert list(item) == ["a"]


@pytest.mark.parametrize(
    ("body", "kind"),
    [(b"null", "null"), (b'"string"', "string"), (b"1.5", "number"), (b"true", "boolean")],
)
async def test_put_into_dict_names_the_non_object_body(
    client: HTTPClient, body: bytes, kind: str
) -> None:
    with pytest.raises(
        HTTPDecodeError, match=rf"Expected a JSON object for a `dict` target, got a JSON {kind}\."
    ):
        await client.put("echo-raw-body", content=body, into=dict)


@pytest.mark.parametrize(
    ("body", "kind"),
    [(b"null", "null"), (b'"string"', "string"), (b"1.5", "number"), (b"true", "boolean")],
)
def test_sync_put_into_dict_names_the_non_object_body(
    sync_client: SyncHTTPClient, body: bytes, kind: str
) -> None:
    with pytest.raises(
        HTTPDecodeError, match=rf"Expected a JSON object for a `dict` target, got a JSON {kind}\."
    ):
        sync_client.put("echo-raw-body", content=body, into=dict)
