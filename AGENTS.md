# lothc — agent reference

Typed HTTP client on its own Rust transport (`lothc._core`), on Linux, macOS and Windows.
`HTTPClient` (async) / `SyncHTTPClient` (sync) — identical API, mirror methods 1:1 (drop `await`,
`async with` → `with`, async iterators → sync iterators).

## Design rule: every public type is lothc's own

lothc's public API (including `lothc.testing`) never hands a caller a `lothc._core` type to
construct or receive: every user-facing type is lothc's own (`Data`, `Params`, `Headers`,
`CaseInsensitiveDict`, `TlsVersion`, `MockResponse`, `MockRequest`, ...), and nothing has a
builder pattern.

## Construct and open

```python
async with HTTPClient(
    base_url=None,
    bearer_token=None,  # at most one of bearer_token / bearer_auth / basic_auth
    bearer_auth=None,
    basic_auth=None,  # (username, password | None)
    default_headers=None,  # Headers: a Mapping or BaseModel/Struct, encoded like headers=
    user_agent=None,  # default "python-lothc/<version>"; a per-request headers= overrides it
    timeout=30.0,  # total cap, except a gap limit for stream_get/stream_post/download (below)
    cookie_store=False,
    follow_redirects=True,
    max_redirects=None,
    proxy=None,
    no_proxy=None,  # list/tuple of hosts that skip proxy (NO_PROXY format); needs proxy
    max_retries=0,
    retry_methods=None,  # set/frozenset/list/tuple of str, case-insensitive; empty = retry nothing
    backoff_base=0.1,
    max_retry_after=60.0,
    retry_statuses=None,  # set/tuple/range of 4xx/5xx; None = 429, 500, 502, 503, 504
    retry=None,  # Callable[[RetryAttempt], float | None], not async (see Retries)
    connect_timeout=None,
    read_timeout=None,
    root_certificates=None,
    identity_pem=None,
    min_tls_version=None,  # TlsVersion: "TLSv1.0" | "TLSv1.1" | "TLSv1.2" | "TLSv1.3"
    max_tls_version=None,
    danger_accept_invalid_certs=False,
    https_only=False,
    http2=False,  # HTTPClient only: HTTP/2 via TLS ALPN, else HTTP/1.1; SyncHTTPClient raises
    resolve=None,  # {hostname: ip}: skip DNS for these hosts (the URL's port still applies)
    local_address=None,  # source IP to connect from
    tcp_keepalive=None,  # seconds; TCP keepalive probes on idle connections
    max_connections=None,
    pool_idle_timeout=None,
    pool_max_idle_per_host=None,
    pool_timeout=None,
) as client:
    ...
```

The constructor only validates and stores settings (conflicting auth, or `no_proxy` without `proxy`, raises `ValueError` here);
entering opens the connection pool. A client can be entered again after it exits (a
module-level client works across separate `asyncio.run()` calls); entering an already-open one, or
using one that isn't open, raises `RuntimeError`. `bearer_auth` is `Callable[[], Awaitable[str]]`
(sync client: `Callable[[], str]`), resolved fresh per request.

## OAuth 2 client credentials (`lothc/_oauth.py`)

`OAuthProvider` (async) / `SyncOAuthProvider` (sync) are ready-made `bearer_auth` providers —
pass an instance as `bearer_auth=`, no new client parameter. All keyword-only:

```python
OAuthProvider(
    token_url=...,
    client_id=...,
    client_secret=...,
    scope=None,  # RFC path only
    client_auth="basic",  # "basic" (HTTP Basic header, RFC default) | "body" (form fields)
    token_request=None,  # non-RFC APIs: class constructible as Cls(client_id=, client_secret=)
    token_refresh_request=None,  # optional, Cls(refresh_token=); without it renewal always mints
    token_response=None,  # class with .access_token / .expires_in; .refresh_token read if present, not required
    refresh_leeway=300.0,  # renew once fewer than this many seconds remain (clamped to expires_in / 2)
    default_expires_in=None,  # lifetime to assume when the response has no expires_in; else error
    token_cache_dir=None,  # Path: one JSON file per token_url + client_id + scope, named
    # "<host>-<client_id>-<hash>.json"; atomic replace, 0600; the dir must exist at construction
    # (FileNotFoundError); a failed write warns, never raises
    client_factory=HTTPClient,  # called with NO args per token request; partial(...) for
    # timeout/proxy/TLS. Sync: SyncHTTPClient
)
```

RFC path (no models): form-encoded `grant_type=client_credentials`/`grant_type=refresh_token`,
Basic header built by lothc with each half `quote(..., safe="")`-encoded (RFC 6749 §2.3.1).
Model path: request instance sent as `json=`, `client_auth` ignored, `token_request` +
`token_response` both or neither; `token_response` needs `.access_token: str`,
`.expires_in: int | None` — `.refresh_token` is read via `getattr(..., "refresh_token", None)`
if the model declares it. Aliased pydantic request models need `ConfigDict(validate_by_name=True)`
so lothc can construct them by field name; they encode by alias automatically (below). Renewal:
refresh if a `refresh_token` is held (a refresh response without one keeps the old one), 400 on
refresh → mint; anything else → `OAuthTokenError` (`.token_url`, original as `__cause__`) from the
user's API call. One renewal under concurrency (lock; the async lock is per-event-loop).

Revoked tokens: on a 401, the client calls `provider.invalidate(rejected_token)` and, for an
idempotent verb (GET/PUT/DELETE/HEAD), retries once with a fresh token; a POST/PATCH is never
replayed but the next call gets a fresh token; a second 401 is raised. `invalidate()` is public
and a no-op if the provider has already renewed. Any `bearer_auth` with an
`invalidate(stale_access_token=None)` method gets this; the client knows nothing about OAuth.

## Decode targets (`into`, default `None` = raw `bytes`)

- `None`/`bytes` — raw, default
- `str` — raw text (UTF-8, never JSON-parsed): the body, each SSE `data`, each streamed line, or a
  pinned `HTTPResponseError[str]`'s body
- `dict` / `dict[str, Any]` — plain `dict[str, Any]` for a JSON *object* (stdlib `json`, no extra
  needed); any other JSON value raises `HTTPDecodeError` (a `ValueError`). A bare `dict` subclass
  (`OrderedDict`, `defaultdict`, your own) decodes the same way and is built as that subclass
- any type expression (PEP 747 `TypeForm`): a `BaseModel`/`Struct` subclass, `list[Item]` for a
  top-level array, `Item | None`, a union, a `type` alias, a TypedDict/dataclass/NamedTuple (its
  fields are walked too). A `Struct` inside → msgspec; a `BaseModel`, pydantic `Annotated`
  metadata (`Field(...)`, validators), `annotated_types` constraints, a pydantic dataclass or
  pydantic type → pydantic (`TypeError` if pydantic isn't installed); both → `TypeError`; neither
  (`list[int]`) → msgspec, else pydantic, else `TypeError` naming the extra to install. One decoder
  is built per type and reused (cache capped at 4096 types), except a type whose `Annotated`
  metadata compares by identity (`Field(...)` inline): rebuilt per call, so hoist it into a `type`
  alias. `AfterValidator(module_function)` inline is cached fine.
- a pre-built pydantic `TypeAdapter` / msgspec `Decoder` instance — used as-is

## Verbs

Every body verb returns a `Response[TData]`: `.data` (the body decoded as `into`),
`.status`, `.headers`, `.typed_headers` (set with `response_headers_type=`), `.request`,
`.http_version` (e.g. `"HTTP/1.1"`), `.elapsed` (seconds, including retries) and `.error` (see
`raise_for_status` below).

- `get(path, *, params=None, headers=None, into=None, response_headers_type=None, raise_for_status=None, raises=None, max_retries=None) -> Response[Data]`
- `post/put/patch(path, *, params=None, headers=None, json=None, data=None, form=None, content=None, into=None, response_headers_type=None, raise_for_status=None, raises=None, max_retries=None) -> Response[Data]` —
  at most one of `json`/`data`/`form`/`content`, else `ValueError`
- `delete(path, *, params=None, headers=None, json=None, data=None, form=None, content=None, into=None, ...) -> Response[Data]` — a body is optional
- `head(path, *, params=None, headers=None, response_headers_type=None, raise_for_status=None, max_retries=None) -> Response[None]`
- `sse(path, *, params=None, headers=None, into=None, parser=None) -> Generator[SSEEvent[TData]]` —
  yields `SSEEvent(id=, event=, data=)` (kw-only dataclass, `SSEEvent[TData]`).
  `into` controls `.data` only (default `str`); any type expression | `TypeAdapter` | `Decoder`.
  `.event` and `.id` are always `str`, defaulting to `"message"` and `""` as the spec does.
  `parser` (`Callable[[str], TData | None]`, not with `into`, else `TypeError`) turns each
  event's data text into `.data`; its `None` skips the event; anything it raises is `HTTPDecodeError`
- `sse_post(path, *, ..., json=None, data=None, content=None, into=None, parser=None, max_reconnects=0, ...) -> Generator[SSEEvent[TData]]` —
  `sse` over a POST with a body (at most one of `json`/`data`/`content`, no `form`); doesn't
  reconnect unless `max_reconnects` is set, since a reconnect re-sends the POST
- `stream_get(path, *, params=None, headers=None, into=None, parser=None) -> Generator[bytes | TLine]` —
  raw unbuffered bytes by default; `into` switches to newline-buffered per-line decode;
  `parser` (`Callable[[str], TLine | None]`, not with `into`, else `TypeError`) gets each
  non-blank line as `str` (CRLF's `\r` dropped); its `None` skips the line; anything it raises is `HTTPDecodeError`
- `stream_post(path, *, ..., json=None, data=None, form=None, content=None, into=None, parser=None, ...) -> Generator[bytes | TLine]`
  (async: `AsyncGenerator`). Generators so a caller can `close()`/`aclose()` one it stops reading early.
- `download(path, dest=None, *, params=None, headers=None, raise_for_status=None) -> bytes | None` —
  large bodies: no `dest` returns `bytes` (one pre-grown buffer), `dest` (`str` or
  path-like) streams to a file (O(chunk size) memory), written to a hidden sibling and renamed on
  success, so a failed download never leaves a truncated file or clobbers an existing one

`raise_for_status` (client, default `True`; a verb's `None` keeps the client's): `False` returns a
4xx/5xx as a `Response` whose `.error` is the `HTTPResponseError` the call would have raised (`None`
on any other response) and whose `.data`/`.typed_headers` raise it. `download` then writes nothing
to `dest`. The streaming verbs
(`stream_get`/`stream_post`/`sse`) always raise.

For `stream_get`/`stream_post`/`download` the client `timeout` is the longest gap allowed between
chunks (and before headers), not a total cap; a per-call `timeout=` is a total cap; `read_timeout`
replaces the gap limit. `sse()` has no gap limit unless `read_timeout` is set.

`params`/`headers`: `dict`/`Mapping[str, str]`, or `BaseModel`/`Struct` (`None` fields omitted).
`params`'s value may also be a `list[...]`/`tuple[...]` of `str | int | float | bool` — sends that
key once per element (`{"tag": ["a", "b"]}` → `?tag=a&tag=b`). `json`: `dict` | `list` | `BaseModel`
| `Struct`; pydantic models encode by alias (like msgspec's `rename=`) unless they set
`serialize_by_alias=False`. `data`: urlencoded body, same types as `params`. `form`
(`multipart/form-data`): `dict[str, str | int | float | bool | bytes | list | dict |
model | File | tuple[...]]` — a `tuple` repeats the field and must be homogeneous; a `list` is always
one JSON part; `bool` sends `"true"`/`"false"`. `content`: raw `str | bytes`, no `Content-Type` set.
`Response.headers` / `HTTPResponseError.headers` are a `CaseInsensitiveDict`: case-insensitive
lookups, `get_all(name)` for a repeated header's every value.

## Errors

- `HTTPResponseError[P = object]` — 4xx/5xx when `raise_for_status=True` (default). `.status`,
  `.headers`, `.body` (whole), `.body_start` (first 100 bytes), `.request`, `.problem`,
  `.parse_error`; pickles (as its own subclass). Subclass it per error, pinning the body type and
  statuses: `class QuotaExceededError(HTTPResponseError[QuotaExceededProblem], status=429): ...`
  (`status=`: an int or an iterable, 400-599, inherited; none = every 4xx/5xx). `raises=` (client,
  or a verb's, which replaces the client's) takes one class or a list: a 4xx/5xx is raised as the
  first class for its status whose `P` decodes the body (a class pinning no `P` takes any body),
  else plain `HTTPResponseError`. `.problem` is exactly `P` on a matched class; on one pinning none,
  or plain, the body as a `dict` if a JSON object, else `None`. `.parse_error`: on plain, why the
  first candidate didn't decode, else `None`. An entry that can never match (an earlier one covers
  its statuses and bodies) or a bad class is a `TypeError` when `raises=` is resolved. A generic
  subclass's PEP 696 default counts as pinned (`class Base[T = APIError](HTTPResponseError[T])`).
- `HTTPDecodeError(ValueError)` — a response below 400 whose body doesn't decode into `into`, whose
  headers don't parse into `response_headers_type`, or whose streamed line / SSE event data doesn't
  decode. `.status`, `.headers`, `.body`, `.body_start`, `.request`, `.parse_error` (the decode
  library's own error, also `__cause__`).
- `HTTPTransportError` base; `HTTPTimeoutError`, `HTTPConnectionError` subclasses — no usable
  response (none at all, or the connection failed partway through one)
- Using a closed client → `RuntimeError`

## Retries

`max_retries` (default `0` = off; negative → `ValueError`, non-int → `TypeError`, at construction),
`retry_methods` (default `{GET,PUT,DELETE,HEAD,OPTIONS}` — `POST`/`PATCH` need explicit opt-in).
Backoff `backoff_base * 2 ** attempt`; retries on transport error (a body cut short included) or a
status in `retry_statuses`; honours `Retry-After` up to `max_retry_after` (default 60s), beyond
which retrying stops and the 429/503 is raised. A verb's `max_retries=` (all but `sse`) replaces the
client's for that call (`0` = once) and opts in a verb outside `retry_methods`. Never retried: a
request that can't be built (e.g. `https_only` against `http://`), a redirect loop, a corrupt body,
a multipart `form=` request.

`retry=rule` is asked about each failure that would be retried, with a `RetryAttempt(attempt,
error, delay, method, elapsed)` (`error`: the `HTTPResponseError`/`raises=` class or
`HTTPTransportError` the call would raise; `delay`: lothc's own wait); it returns seconds to wait or
`None` to stop. Its wait is capped by `max_retry_after` (above → stop); non-finite/non-number →
`ValueError`/`TypeError`. `sse()` asks it only when opening a connection.

## Testing (`lothc[testing]`, `lothc/testing.py`)

`lothc_mocker: LOTHCMocker` pytest fixture (auto-registered `pytest11` entry point — no
`conftest.py` wiring, works identically for `HTTPClient`/`SyncHTTPClient`). Each request goes
through the transport's own request code and is answered from the mocks instead of the network,
so a mock sees exactly what would be sent.

- `add_get_response`/`add_post_response`/`add_put_response`/`add_patch_response`/
  `add_delete_response`/`add_head_response(*, path=None, url=None, params=None, data=b"",
  headers=None, status=200) -> LOTHCMock` — `params`/`data`/`headers` are lothc's own
  `Params`/`Data`/`Headers` types, encoded exactly the way a real request would be (a model in
  `data=` encodes by alias, as a real `json=` does). `params=`'s match values come from
  the transport's own query encoder, so a `bool` becomes lowercase `true`/`false` and an invalid value
  (e.g. `None`) raises the same `ValueError` a real request would. `params=` narrows by exact
  query-param match — a `list[...]`/`tuple[...]` value narrows on the full, order-sensitive list of
  values for that key; no `data=` on `add_head_response`. `url=` is `str | re.Pattern[str]` only.
- `LOTHCMock`: `.match_query`/`.match_query_param`/`.match_header`/`.match_body_json`/
  `.match_request(predicate)` narrow further (chainable); `.assert_called(count=/min_count=/
  max_count=)`, `.get_requests() -> list[MockRequest]`, `.get_call_count()`, `.reset_requests()`.
- `LOTHCMocker.mock(method=None, *, path=None, url=None) -> LOTHCMock` — bare rule, no canned
  response yet; the only way to reach `.match_request_with_response(handler)` (a canned response
  and a custom handler are mutually exclusive on one rule — raises `ValueError` either order).
  `handler`: `async def` (for `HTTPClient`) or plain `def` (for `SyncHTTPClient`), taking
  `MockRequest`, returning `MockResponse | None` (`None` = decline, fall through to the next
  mock). `match_request`'s predicate takes `MockRequest` too, same async/plain split.
- `MockRequest` (slotted, **not** frozen — its mutable `headers` field means `frozen=True`
  couldn't deliver real immutability anyway): `.method`/`.path`/`.query_string`/`.query`/
  `.headers` (a `CaseInsensitiveDict`, like `Response.headers`: case-insensitive, `get_all` for a
  repeated header)/`.body` (`bytes | None`).
- `LOTHCMocker.strict(enabled=True)` raises `AssertionError` on an unmatched request — this is the
  fixture's *default*. Opt out
  per-test with `@pytest.mark.lothc_mocker(strict=False)` or call `.strict(enabled=False)`
  mid-test. `.clear()`, `.get_requests() -> list[MockRequest]`, `.get_call_count()`,
  `.reset_requests()`.
