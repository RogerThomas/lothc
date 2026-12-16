//! The wire request, built exactly as pyreqwest 0.15 has reqwest 0.13 build it, so lothc puts the
//! same bytes on the wire as they do. The order of operations is theirs:
//!
//! 1. the URL: `base_url.join(path)` (RFC 3986, the `url` crate), else `Url::parse(path)`, then
//!    any `user:pass@` taken out of it as a basic-auth header (reqwest's `RequestBuilder::new`);
//! 2. the query: appended through `Url::query_pairs_mut` (reqwest's `.query()`, which drops a
//!    `?` left empty), values written as serde_urlencoded writes them;
//! 3. headers, in pyreqwest's two maps: the client's `default_headers` and the request's own.
//!    Setting a header on the request (auth first, then `headers=`) removes it from the defaults,
//!    and the request's headers are appended to reqwest's own (which only a URL's userinfo, a
//!    `data=` body's content type, or a `form=` body's content type and length put there):
//!    `reqwest, then defaults, then the request`;
//! 4. a `json=` dict/list's content type, then reqwest's client defaults (`accept`, `user-agent`)
//!    where absent, then an HTTP proxy's `proxy-authorization` where absent (reqwest's
//!    `proxy_auth`, for an `http://` target only), then `accept-encoding` where absent
//!    (tower-http's `Decompression`), then the cookie jar's `cookie` where absent, with
//!    `cookie_store=True` (reqwest's `CookieService`, `cookie.rs`), then `host` where absent
//!    (hyper-util's). hyper adds
//!    `content-length` last. The request target is origin-form, or the whole URI when the
//!    request goes to an HTTP proxy (`proxy.rs`). Over HTTP/2 there's no `host`, and the whole
//!    URI goes out as pseudo-headers, so an `http2=True` client makes those last two touches
//!    only once a request starts on an HTTP/1 connection (`H1Touches`), as hyper-util makes them.
//!
//! A redirect's hop (`redirect.rs`) starts from step 4's headers before the jar's `cookie` and
//! `host`, as reqwest's redirect layer copies them, and gets its own of both, and its own request
//! target.
//!
//! `prepare` is `stage` (what pyreqwest's builder does, through step 4's `json=` content type),
//! then `finish` (what reqwest does while sending). A request `lothc.testing` mocks stops between
//! the two (`mock.rs`), where pyreqwest's mock middleware sees one.
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::prelude::BASE64_STANDARD;
use base64::write::EncoderWriter;
use bytes::Bytes;
use form_urlencoded::{Serializer, Target};
use http::header::{
    Entry, HeaderMap, HeaderName, HeaderValue, ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE,
    HOST, PROXY_AUTHORIZATION, USER_AGENT,
};
use http::{Method, Request, Uri};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PySequence, PyString, PyTuple};
use rustls::pki_types::ServerName;
use url::{Host, Url};

use crate::body::RequestBody;
use crate::cookie::{Cookies, Jar};
use crate::decompress;
use crate::error::ClientBuildError;
use crate::multipart::Form;
use crate::proxy::{Proxies, Route};
use crate::redirect::{Hop, Policy, Redirect};
use crate::response::Glue;

/// `body` is raw `bytes`/`str` (`content=`): no content type.
pub(crate) const BODY_RAW: u8 = 0;
/// `body` is a model's or Struct's JSON, already encoded: content type set like `headers=`.
pub(crate) const BODY_ENCODED_JSON: u8 = 1;
/// `body` is a `dict`/`list` to serialize here (pyreqwest's `body_json`).
pub(crate) const BODY_JSON: u8 = 2;
/// `body` is `data=` (a `dict`, or `(name, value)` pairs) to urlencode (reqwest's `.form()`).
pub(crate) const BODY_FORM: u8 = 3;
/// `body` is `form=` as `_NativeForm` describes it, a multipart body (`multipart.rs`).
pub(crate) const BODY_MULTIPART: u8 = 4;

/// Far below `HeaderMap`'s own limit, which panics rather than erroring in `extend`.
const MAX_HEADERS: usize = 8192;

/// Requests' deadlines as reqwest's timer sets them. A request's total `timeout` arrives as the
/// `Duration` pyo3 makes of a `timedelta`, as pyreqwest's builder takes it. tokio rounds each
/// deadline up to the end of its millisecond, counted from when its clock started, so a zero or
/// sub-millisecond timeout still leaves an exchange until that millisecond ends: on pyreqwest a
/// `timeout=0` request to a quick server usually succeeds, and to a slower one always times out.
#[derive(Clone, Copy)]
pub(crate) struct DeadlineClock {
    epoch: Instant,
}

impl DeadlineClock {
    pub(crate) fn new() -> Self {
        Self { epoch: Instant::now() }
    }

    /// When a request started at `started` with total `timeout` times out; `None` (no deadline)
    /// beyond what `Instant` can hold.
    pub(crate) fn deadline(self, started: Instant, timeout: Duration) -> Option<Instant> {
        let since = started.checked_add(timeout)?.saturating_duration_since(self.epoch);
        let millis = since.checked_add(Duration::from_nanos(999_999))?.as_millis();
        self.epoch.checked_add(Duration::from_millis(u64::try_from(millis).ok()?))
    }
}

/// Where a request's connection goes: pooled per scheme, host and port.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct OriginKey {
    pub(crate) https: bool,
    /// As the URL serializes it (an IPv6 address in brackets).
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl OriginKey {
    pub(crate) fn matches(&self, url: &Url) -> bool {
        self.port == url.port_or_known_default().unwrap_or(0)
            && (self.https == (url.scheme() == "https"))
            && Some(self.host.as_str()) == url.host_str()
    }

    pub(crate) fn of(url: &Url) -> Self {
        Self {
            https: url.scheme() == "https",
            host: url.host_str().unwrap_or_default().to_owned(),
            port: url.port_or_known_default().unwrap_or(0),
        }
    }
}

/// The host to connect to (an IPv6 address without brackets) and the port.
pub(crate) fn connect_address(url: &Url) -> (String, u16) {
    let host = match url.host() {
        Some(Host::Domain(domain)) => domain.to_owned(),
        Some(Host::Ipv4(address)) => address.to_string(),
        Some(Host::Ipv6(address)) => address.to_string(),
        None => String::new(),
    };
    (host, url.port_or_known_default().unwrap_or(0))
}

/// The name an https origin's certificate is verified against (SNI too, for a domain).
pub(crate) fn server_name(url: &Url) -> Result<ServerName<'static>, String> {
    match url.host() {
        Some(Host::Domain(domain)) => ServerName::try_from(domain.to_owned()).map_err(|e| format!("invalid DNS name {domain:?}: {e}")),
        Some(Host::Ipv4(address)) => Ok(ServerName::IpAddress(IpAddr::V4(address).into())),
        Some(Host::Ipv6(address)) => Ok(ServerName::IpAddress(IpAddr::V6(address).into())),
        None => Err("the URL has no host".to_owned()),
    }
}

/// Headers a verb sets itself, each dropped from the defaults first: `before` ahead of the auth
/// and `headers=` (`sse()`'s `accept`), appended as pyreqwest's `.header()` does; `after` behind
/// them (its `last-event-id`), replacing a same-named `headers=` value as `.headers()` does.
/// `overrides` are a `request_hook=`'s, set on the request once it's built, as the pyreqwest
/// transport sets them on its built request (`HeaderMap::insert`): a header of the same name is
/// replaced where it stands, wherever it came from, and any other is appended. They're a `dict`,
/// or a callable returning one, called only once the request has been built (`stage`), so a
/// request that can't be built never enters the hook, as on pyreqwest.
#[derive(Default)]
pub(crate) struct VerbHeaders {
    pub(crate) before: Option<(HeaderName, HeaderValue)>,
    pub(crate) after: Option<(HeaderName, HeaderValue)>,
    pub(crate) overrides: Option<Py<PyAny>>,
}

impl VerbHeaders {
    /// `sse()`'s: an `accept` first, a `last-event-id` last (each only when given).
    pub(crate) fn sse(accept: Option<&str>, last_event_id: Option<&str>) -> PyResult<Self> {
        let value = |value: &str| HeaderValue::from_str(value).map_err(|e| PyValueError::new_err(e.to_string()));
        Ok(Self {
            before: accept.map(value).transpose()?.map(|value| (ACCEPT, value)),
            after: last_event_id.map(value).transpose()?.map(|value| (HeaderName::from_static("last-event-id"), value)),
            overrides: None,
        })
    }

    /// These, plus a `request_hook=`'s headers, if any (`overrides`).
    pub(crate) fn with_overrides(mut self, hook_headers: Option<&Bound<'_, PyAny>>) -> Self {
        self.overrides = hook_headers.map(|headers| headers.clone().unbind());
        self
    }
}

/// `overrides` (`VerbHeaders`) set on `headers`, calling them first if they're a callable; a bad
/// name or value is refused with the `ValueError` pyreqwest's `HeaderMap` raises for it.
fn set_overrides(py: Python<'_>, headers: &mut HeaderMap, overrides: &Py<PyAny>) -> PyResult<()> {
    let overrides = overrides.bind(py);
    let resolved = if overrides.is_callable() { overrides.call0()? } else { overrides.clone() };
    let dict = resolved.cast::<PyDict>().map_err(|_| PyTypeError::new_err("headers must be a dict of str to str"))?;
    for (key, value) in dict.iter() {
        let name = HeaderName::from_bytes(key.extract::<String>()?.as_bytes())
            .map_err(|_| PyValueError::new_err("invalid HTTP header name"))?;
        let value = HeaderValue::from_str(&value.extract::<String>()?)
            .map_err(|_| PyValueError::new_err("failed to parse header value"))?;
        headers.try_insert(name, value).map_err(too_many_headers)?;
    }
    Ok(())
}

/// A request built as far as pyreqwest's middleware sees one (`ClientConfig::stage`), which is
/// where `lothc.testing`'s mocker takes over (`mock.rs`): steps 1-3 above and a `json=` body's
/// content type, before anything reqwest checks or adds while sending it (`finish`).
pub(crate) struct Staged {
    method: Method,
    pub(crate) url: Url,
    pub(crate) headers: HeaderMap,
    body: RequestBody,
    /// The copy reqwest's redirect layer keeps of the body (`copyable`).
    copy: Option<Bytes>,
    /// The body as pyreqwest's middleware shows it, when `stage` was asked to keep it: a raw or
    /// JSON body's bytes, but none for `data=` or `form=`, which pyreqwest hands reqwest unseen.
    pub(crate) seen_body: Option<Bytes>,
}

pub(crate) struct Prepared {
    pub(crate) request: Request<RequestBody>,
    pub(crate) url: Url,
    /// How its connection is made: direct, or through which proxy.
    pub(crate) route: Route,
    /// What a redirect is followed from, when the client follows them (`None` for a hop, whose
    /// request keeps the state it came from).
    pub(crate) redirect: Option<Box<Redirect>>,
    /// Where its response's cookies go, with `cookie_store=True`.
    pub(crate) cookies: Option<Cookies>,
}

/// A client's request-building settings, fixed when it is opened.
pub(crate) struct ClientConfig {
    base_url: Option<Url>,
    /// pyreqwest's per-client `default_headers` (lothc's `default_headers=`).
    default_headers: Option<HeaderMap>,
    /// reqwest's own client defaults: `accept: */*`, then the user agent.
    client_headers: HeaderMap,
    https_only: bool,
    proxies: Proxies,
    /// `None` when redirects aren't followed.
    redirects: Option<Policy>,
    /// `cookie_store=True`'s jar (`cookie.rs`).
    cookies: Option<Arc<Jar>>,
    /// An async pool's own `wake`, which a `form=` part streamed from an async iterable runs it
    /// with once a chunk has been pulled (`chunks.rs`); `None` on a sync pool.
    stream_wake: Option<Py<PyAny>>,
    /// `http2=True`: a request's HTTP/1 touches wait until it starts (`H1Touches`).
    pub(crate) http2: bool,
}

/// hyper-util's HTTP/1-only touches to a request (`host` where absent, and its request target),
/// made only once an `http2=True` client's request starts on an HTTP/1 connection: an HTTP/2 one
/// takes the absolute URI and no `host`. Kept in the request's extensions, with that URI, so a
/// request handed back unsent from one kind of connection can start on the other.
#[derive(Clone)]
struct H1Touches {
    host: Option<HeaderValue>,
    target: Uri,
    absolute: Uri,
}

/// An `http2=True` client's request starting on an HTTP/1 connection: its touches made.
pub(crate) fn as_h1(request: &mut Request<RequestBody>) {
    let Some(touches) = request.extensions().get::<H1Touches>().cloned() else { return };
    if let Some(host) = touches.host {
        if let Ok(Entry::Vacant(entry)) = request.headers_mut().try_entry(HOST) {
            let _ = entry.try_insert(host);
        }
    }
    *request.uri_mut() = touches.target;
}

/// An `http2=True` client's request starting on an HTTP/2 connection: its absolute URI, should an
/// HTTP/1 one have handed it back unsent (whose `host` stays, as with hyper-util).
pub(crate) fn as_h2(request: &mut Request<RequestBody>) {
    if let Some(touches) = request.extensions().get::<H1Touches>() {
        *request.uri_mut() = touches.absolute.clone();
    }
}

enum QueryFailure {
    /// A value pyreqwest's extraction refuses: a `ValueError` naming it.
    Invalid(PyErr),
    /// A sequence where serde_urlencoded wants a scalar: reqwest's builder error.
    Unsupported,
}

impl From<PyErr> for QueryFailure {
    fn from(error: PyErr) -> Self {
        Self::Invalid(error)
    }
}

enum Scalar<'a, 'py> {
    Str(&'a str),
    Bool(bool),
    Int(i64),
    /// An `int` outside i64, sent as its own `str()`, as `_exact_query_value` writes it.
    Digits(&'a Bound<'py, PyAny>),
    Float(f64),
}

/// A query value as pyreqwest's `QueryVal` extracts one: `bool`, then an `i64`, then an `f64`,
/// then `str`, except that an `int` beyond i64 goes out as its digits, not a float, as
/// `_exact_query_value` (`_encode.py`) makes it. The common types are checked directly
/// first; the fallbacks are pyo3's own extractions, so `__index__`/`__float__` objects behave as
/// they do there (only a real `int` gets the exact digits, as in `_exact_query_value`).
fn scalar<'a, 'py>(value: &'a Bound<'py, PyAny>) -> Option<Scalar<'a, 'py>> {
    if let Ok(text) = value.cast::<PyString>() {
        return text.to_str().ok().map(Scalar::Str);
    }
    if let Ok(flag) = value.cast::<PyBool>() {
        return Some(Scalar::Bool(flag.is_true()));
    }
    if value.is_instance_of::<PyInt>() {
        return match value.extract::<i64>() {
            Ok(number) => Some(Scalar::Int(number)),
            Err(_) => Some(Scalar::Digits(value)),
        };
    }
    if let Ok(number) = value.cast::<PyFloat>() {
        return Some(Scalar::Float(number.value()));
    }
    if let Ok(flag) = value.extract::<bool>() {
        return Some(Scalar::Bool(flag));
    }
    if let Ok(number) = value.extract::<i64>() {
        return Some(Scalar::Int(number));
    }
    value.extract::<f64>().ok().map(Scalar::Float)
}

/// Fails only for `Scalar::Digits`, with `str()`'s own error (an `int` past
/// `sys.get_int_max_str_digits()`), as `_exact_query_value` would raise it.
fn append_scalar<T: Target>(serializer: &mut Serializer<'_, T>, name: &str, value: Scalar<'_, '_>) -> PyResult<()> {
    match value {
        Scalar::Str(text) => serializer.append_pair(name, text),
        Scalar::Bool(flag) => serializer.append_pair(name, if flag { "true" } else { "false" }),
        Scalar::Int(number) => serializer.append_pair(name, itoa::Buffer::new().format(number)),
        Scalar::Digits(number) => serializer.append_pair(name, number.str()?.to_str()?),
        Scalar::Float(number) => serializer.append_pair(name, ryu::Buffer::new().format(number)),
    };
    Ok(())
}

/// One `(name, value)` pair. A sequence of scalars is pyreqwest's `QueryValue::Array`, which
/// extracts fine and then fails in serde_urlencoded; anything else is refused at extraction, with
/// pyreqwest's message (`context` is "query" or "form").
fn append_query_value<T: Target>(
    serializer: &mut Serializer<'_, T>,
    name: &str,
    value: &Bound<'_, PyAny>,
    context: &str,
) -> Result<(), QueryFailure> {
    if let Some(scalar) = scalar(value) {
        append_scalar(serializer, name, scalar)?;
        return Ok(());
    }
    if !value.is_instance_of::<PyString>() {
        if let Ok(sequence) = value.cast::<PySequence>() {
            let mut all_scalars = true;
            for item in sequence.try_iter()? {
                all_scalars &= scalar(&item?).is_some();
            }
            if all_scalars {
                return Err(QueryFailure::Unsupported);
            }
        }
    }
    Err(QueryFailure::Invalid(PyValueError::new_err(format!("Invalid {context} value: {value}"))))
}

fn query_key<'a>(key: &'a Bound<'_, PyAny>, context: &str) -> Result<&'a str, QueryFailure> {
    key.cast::<PyString>()
        .ok()
        .and_then(|text| text.to_str().ok())
        .ok_or_else(|| QueryFailure::Invalid(PyValueError::new_err(format!("Invalid {context} key: {key}"))))
}

/// `pairs` is a plain `dict` (lothc's `Params` mapping, whose `list`/`tuple` values repeat the
/// key, as `_query_pairs` expands them) or the `(name, value)` pairs `_query_pairs` produced.
fn append_pairs<T: Target>(
    serializer: &mut Serializer<'_, T>,
    pairs: &Bound<'_, PyAny>,
    context: &str,
) -> Result<(), QueryFailure> {
    if let Ok(dict) = pairs.cast::<PyDict>() {
        for (key, value) in dict.iter() {
            let name = query_key(&key, context)?;
            if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
                for item in value.try_iter()? {
                    append_query_value(serializer, name, &item?, context)?;
                }
            } else {
                append_query_value(serializer, name, &value, context)?;
            }
        }
        return Ok(());
    }
    for pair in pairs.try_iter()? {
        let pair = pair?;
        let (key, value) = pair.extract::<(Bound<'_, PyAny>, Bound<'_, PyAny>)>()?;
        append_query_value(serializer, query_key(&key, context)?, &value, context)?;
    }
    Ok(())
}

/// `query` as a request's URL would carry it (`append_pairs`), for `lothc.testing`'s `params=`;
/// a value a request's builder would refuse is a `ValueError` here too.
pub(crate) fn query_string(query: &Bound<'_, PyAny>) -> PyResult<String> {
    let mut serializer = Serializer::new(String::new());
    match append_pairs(&mut serializer, query, "query") {
        Ok(()) => Ok(serializer.finish()),
        Err(QueryFailure::Invalid(error)) => Err(error),
        Err(QueryFailure::Unsupported) => Err(PyValueError::new_err(format!("Invalid query value: {query}"))),
    }
}

fn header_name(key: &Bound<'_, PyAny>) -> PyResult<HeaderName> {
    key.cast::<PyString>()
        .ok()
        .and_then(|text| text.to_str().ok())
        .and_then(|text| HeaderName::from_bytes(text.as_bytes()).ok())
        .ok_or_else(|| PyValueError::new_err(format!("Invalid header key: {key}")))
}

fn header_value(value: &Bound<'_, PyAny>) -> PyResult<HeaderValue> {
    value
        .cast::<PyString>()
        .ok()
        .and_then(|text| text.to_str().ok())
        .and_then(|text| HeaderValue::from_str(text).ok())
        .ok_or_else(|| PyValueError::new_err(format!("Invalid header value: {value}")))
}

fn too_many_headers<E>(_error: E) -> PyErr {
    PyValueError::new_err("too many headers")
}

/// A `dict` of headers as pyreqwest's `HeaderMap` extracts one: every pair appended, so two keys
/// differing only in case both go out.
pub(crate) fn header_map(headers: &Bound<'_, PyAny>) -> PyResult<HeaderMap> {
    let dict = headers.cast::<PyDict>().map_err(|_| PyTypeError::new_err("headers must be a dict of str to str"))?;
    let mut map = HeaderMap::try_with_capacity(dict.len()).map_err(too_many_headers)?;
    for (key, value) in dict.iter() {
        map.try_append(header_name(&key)?, header_value(&value)?).map_err(too_many_headers)?;
    }
    Ok(map)
}

/// `HeaderMap::extend` (the first value of each name replaces, the rest append), guarded so its
/// size limit can't be reached.
fn extend_headers(dst: &mut HeaderMap, src: HeaderMap) -> PyResult<()> {
    if dst.len() + src.len() > MAX_HEADERS {
        return Err(too_many_headers(()));
    }
    dst.extend(src);
    Ok(())
}

/// pyreqwest's `RequestBuilderHeaders::header`/`headers`: setting a name drops it from the
/// defaults (`remove_entry_mult`, a swap-remove, which is why order shifts).
fn remove_default(defaults: &mut Option<HeaderMap>, name: &HeaderName) -> PyResult<()> {
    if let Some(defaults) = defaults {
        if let Entry::Occupied(entry) = defaults.try_entry(name).map_err(too_many_headers)? {
            entry.remove_entry_mult();
        }
    }
    Ok(())
}

/// pyreqwest's `RequestBuilderHeaders::header`: drop `name` from the defaults, then append it to
/// the request's own headers.
fn set_header(defaults: &mut Option<HeaderMap>, own: &mut Option<HeaderMap>, name: HeaderName, value: HeaderValue) -> PyResult<()> {
    remove_default(defaults, &name)?;
    match own {
        Some(map) => {
            map.try_append(name, value).map_err(too_many_headers)?;
        }
        None => {
            let mut map = HeaderMap::new();
            map.insert(name, value);
            *own = Some(map);
        }
    }
    Ok(())
}

fn set_request_headers(defaults: &mut Option<HeaderMap>, own: &mut Option<HeaderMap>, headers: HeaderMap) -> PyResult<()> {
    for name in headers.keys() {
        remove_default(defaults, name)?;
    }
    match own {
        Some(existing) => extend_headers(existing, headers),
        None => {
            *own = Some(headers);
            Ok(())
        }
    }
}

/// reqwest's (and pyreqwest's) `basic_auth`: `user:` then the password if there is one.
fn basic_auth(username: &str, password: Option<&str>) -> PyResult<HeaderValue> {
    let mut buf = b"Basic ".to_vec();
    {
        let mut encoder = EncoderWriter::new(&mut buf, &BASE64_STANDARD);
        let _ = std::io::Write::write_all(&mut encoder, username.as_bytes());
        let _ = std::io::Write::write_all(&mut encoder, b":");
        if let Some(password) = password {
            let _ = std::io::Write::write_all(&mut encoder, password.as_bytes());
        }
    }
    let mut value = HeaderValue::from_maybe_shared(Bytes::from(buf)).map_err(|e| PyValueError::new_err(e.to_string()))?;
    value.set_sensitive(true);
    Ok(value)
}

/// reqwest's `extract_authority`: a URL's `user:pass@` becomes a basic-auth header.
fn authority_auth(url: &mut Url) -> PyResult<Option<HeaderValue>> {
    if !url.has_authority() {
        return Ok(None);
    }
    let Ok(username) = percent_encoding::percent_decode(url.username().as_bytes()).decode_utf8() else {
        return Ok(None);
    };
    let username = username.into_owned();
    let password = url
        .password()
        .and_then(|password| percent_encoding::percent_decode(password.as_bytes()).decode_utf8().ok().map(|p| p.into_owned()));
    if username.is_empty() && password.is_none() {
        return Ok(None);
    }
    // Neither fails on a URL with an authority.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    basic_auth(&username, password.as_deref()).map(Some)
}

fn method(method: &str) -> PyResult<Method> {
    Ok(match method {
        "GET" => Method::GET,
        "POST" => Method::POST,
        "PUT" => Method::PUT,
        "PATCH" => Method::PATCH,
        "DELETE" => Method::DELETE,
        "HEAD" => Method::HEAD,
        "OPTIONS" => Method::OPTIONS,
        other => Method::from_bytes(other.as_bytes()).map_err(|e| PyValueError::new_err(e.to_string()))?,
    })
}

/// hyper-util's `get_non_default_port`.
fn non_default_port(uri: &Uri) -> Option<u16> {
    match (uri.port_u16(), uri.scheme_str() == Some("https")) {
        (Some(443), true) | (Some(80), false) => None,
        (port, _) => port,
    }
}

impl ClientConfig {
    pub(crate) fn new(
        base_url: Option<&str>,
        default_headers: Option<&Bound<'_, PyAny>>,
        user_agent: &str,
        https_only: bool,
    ) -> PyResult<Self> {
        let base_url = match base_url {
            Some(base) => {
                let url = Url::parse(base).map_err(|e| PyValueError::new_err(e.to_string()))?;
                if !url.as_str().ends_with('/') {
                    return Err(PyValueError::new_err("base_url must end with a trailing slash '/'"));
                }
                Some(url)
            }
            None => None,
        };
        let default_headers = match default_headers {
            Some(headers) => Some(header_map(headers)?).filter(|map| !map.is_empty()),
            None => None,
        };
        let mut client_headers = HeaderMap::with_capacity(2);
        client_headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
        // reqwest's `user_agent()` keeps the error for `build()`, which raises it as its own.
        let user_agent = HeaderValue::from_str(user_agent).map_err(|e| ClientBuildError::new_err(format!("builder error: {e}")))?;
        client_headers.insert(USER_AGENT, user_agent);
        Ok(Self {
            base_url,
            default_headers,
            client_headers,
            https_only,
            proxies: Proxies::none(),
            redirects: None,
            cookies: None,
            stream_wake: None,
            http2: false,
        })
    }

    /// `http2=True` (an async pool only): touches deferred (`H1Touches`).
    pub(crate) fn with_http2(self, http2: bool) -> Self {
        Self { http2, ..self }
    }

    /// An async pool's own `wake` (see `stream_wake`), handed over once it exists.
    pub(crate) fn set_stream_wake(&mut self, wake: Py<PyAny>) {
        self.stream_wake = Some(wake);
    }

    /// The client's proxies (`proxy.rs`), which `prepare` routes every request by.
    pub(crate) fn with_proxies(self, proxies: Proxies) -> Self {
        Self { proxies, ..self }
    }

    /// The client's redirect policy (`redirect.rs`): `follow_redirects` and `max_redirects`, which
    /// reqwest's builder takes, validated as pyo3 extracts them there.
    pub(crate) fn with_redirects(self, follow: bool, max: Option<usize>) -> Self {
        let redirects = Policy::new(follow, max, self.https_only);
        Self { redirects, ..self }
    }

    /// `cookie_store`, as reqwest's builder takes it: a new, empty jar when enabled.
    pub(crate) fn with_cookies(self, enabled: bool) -> Self {
        let cookies = enabled.then(Arc::default);
        Self { cookies, ..self }
    }

    /// The user agent reqwest's connector also sends on a `CONNECT`.
    pub(crate) fn user_agent(&self) -> Option<&HeaderValue> {
        self.client_headers.get(USER_AGENT)
    }

    fn url(&self, path: &str) -> PyResult<Url> {
        let url = match &self.base_url {
            Some(base) => base.join(path),
            None => Url::parse(path),
        };
        url.map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// A body that's only bytes, the copy reqwest's redirect layer keeps of it (made only when the
    /// client follows redirects), and, if `seen`, the bytes a mock sees (`Staged::seen_body`).
    fn copyable(&self, bytes: Bytes, seen: bool) -> (RequestBody, Option<Bytes>, Option<Bytes>) {
        let copy = self.redirects.is_some().then(|| bytes.clone());
        let seen = seen.then(|| bytes.clone());
        (RequestBody::full(bytes), copy, seen)
    }

    /// Everything about a request but the connection, with the headers a verb sets itself
    /// (`VerbHeaders`). Fails before any I/O: a `ValueError` for what pyreqwest rejects while
    /// building (an unparseable URL, an invalid header or query value), `HTTPTransportError` for
    /// what reqwest rejects when sending (a scheme other than http(s), plain http under
    /// `https_only`, a sequence as a query value).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare(
        &self,
        py: Python<'_>,
        glue: &Glue,
        method_name: &str,
        path: &str,
        query: Option<&Bound<'_, PyAny>>,
        headers: Option<&Bound<'_, PyAny>>,
        auth: Option<&str>,
        body: Option<&Bound<'_, PyAny>>,
        body_kind: u8,
        verb_headers: VerbHeaders,
    ) -> PyResult<Prepared> {
        let staged = self.stage(py, glue, method_name, path, query, headers, auth, body, body_kind, verb_headers, false)?;
        self.finish(py, glue, staged)
    }

    /// The request as pyreqwest's builder makes it, failing as its `build()` does (everything
    /// `prepare` raises but the scheme checks, which reqwest makes while sending); with
    /// `keep_seen`, keeping the body a mock sees.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stage(
        &self,
        py: Python<'_>,
        glue: &Glue,
        method_name: &str,
        path: &str,
        query: Option<&Bound<'_, PyAny>>,
        headers: Option<&Bound<'_, PyAny>>,
        auth: Option<&str>,
        body: Option<&Bound<'_, PyAny>>,
        body_kind: u8,
        verb_headers: VerbHeaders,
        keep_seen: bool,
    ) -> PyResult<Staged> {
        let method = method(method_name)?;
        let (url, userinfo, mut unsupported) = self.staged_url(path, query)?;
        let mut reqwest_headers = HeaderMap::new();
        if let Some(value) = userinfo {
            reqwest_headers.append(AUTHORIZATION, value);
        }

        let mut defaults = self.default_headers.clone();
        let mut own: Option<HeaderMap> = None;
        let VerbHeaders { before, after, overrides } = verb_headers;
        if let Some((name, value)) = before {
            set_header(&mut defaults, &mut own, name, value)?;
        }
        if let Some(auth) = auth {
            let mut value = HeaderValue::from_str(auth).map_err(|e| PyValueError::new_err(e.to_string()))?;
            value.set_sensitive(true);
            set_header(&mut defaults, &mut own, AUTHORIZATION, value)?;
        }
        if let Some(headers) = headers {
            set_request_headers(&mut defaults, &mut own, header_map(headers)?)?;
        }
        if let Some((name, value)) = after {
            // `.headers()`, not `.header()`: a caller's own `Last-Event-ID` gives way to the
            // tracked one instead of going out beside it.
            let mut replacement = HeaderMap::with_capacity(1);
            replacement.insert(name, value);
            set_request_headers(&mut defaults, &mut own, replacement)?;
        }
        // The body as sent, a copy for a redirect's next hop (`None` for a multipart body with
        // parts, which reqwest streams, so its redirect layer can't copy it), and what a mock sees.
        let (body, copy, seen_body) = match body {
            None => self.copyable(Bytes::new(), false),
            Some(body) => match body_kind {
                BODY_RAW => match body.cast::<PyBytes>() {
                    Ok(bytes) => self.copyable(Bytes::copy_from_slice(bytes.as_bytes()), keep_seen),
                    Err(_) => self.copyable(Bytes::from(body.extract::<String>()?), keep_seen),
                },
                BODY_ENCODED_JSON => {
                    let mut content_type = HeaderMap::with_capacity(1);
                    content_type.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                    set_request_headers(&mut defaults, &mut own, content_type)?;
                    self.copyable(Bytes::copy_from_slice(body.cast::<PyBytes>()?.as_bytes()), keep_seen)
                }
                BODY_JSON => self.copyable(Bytes::from(crate::json::body(body)?), keep_seen),
                BODY_FORM => {
                    let mut serializer = Serializer::new(String::new());
                    match append_pairs(&mut serializer, body, "form") {
                        Ok(()) => {}
                        Err(QueryFailure::Invalid(error)) => return Err(error),
                        Err(QueryFailure::Unsupported) => unsupported = true,
                    }
                    if let Entry::Vacant(entry) = reqwest_headers.try_entry(CONTENT_TYPE).map_err(too_many_headers)? {
                        entry.insert(HeaderValue::from_static("application/x-www-form-urlencoded"));
                    }
                    self.copyable(Bytes::from(serializer.finish()), false)
                }
                BODY_MULTIPART => {
                    let (body, copy) = multipart_body(body, self.stream_wake.as_ref(), &mut reqwest_headers)?;
                    (body, copy, None)
                }
                other => return Err(PyValueError::new_err(format!("unknown body kind {other}"))),
            },
        };
        if unsupported {
            return Err(glue.builder_error(py, "builder error: unsupported value".to_owned()));
        }
        // reqwest's `IntoUrl` check, made as the request is built: a URL without a host.
        if !url.has_host() {
            return Err(glue.builder_error(py, format!("builder error for url ({url}): URL scheme is not allowed")));
        }

        let mut headers = reqwest_headers;
        if let Some(defaults) = defaults {
            extend_headers(&mut headers, defaults)?;
        }
        if let Some(own) = own {
            extend_headers(&mut headers, own)?;
        }
        if body_kind == BODY_JSON {
            headers.try_insert(CONTENT_TYPE, HeaderValue::from_static("application/json")).map_err(too_many_headers)?;
        }
        if let Some(overrides) = &overrides {
            set_overrides(py, &mut headers, overrides)?;
        }
        Ok(Staged { method, url, headers, body, copy, seen_body })
    }

    /// Steps 1 and 2: the URL, the basic-auth header its `user:pass@` became (if any), and
    /// whether `query` held a value reqwest's builder refuses (raised by `stage` only after the
    /// headers, as pyreqwest raises it).
    fn staged_url(&self, path: &str, query: Option<&Bound<'_, PyAny>>) -> PyResult<(Url, Option<HeaderValue>, bool)> {
        let mut url = self.url(path)?;
        let userinfo = authority_auth(&mut url)?;
        let mut unsupported = false;
        if let Some(query) = query {
            let result = {
                let mut serializer = url.query_pairs_mut();
                append_pairs(&mut serializer, query, "query")
            };
            match result {
                Ok(()) => {}
                Err(QueryFailure::Invalid(error)) => return Err(error),
                Err(QueryFailure::Unsupported) => unsupported = true,
            }
            if url.query() == Some("") {
                url.set_query(None);
            }
        }
        Ok((url, userinfo, unsupported))
    }

    /// The URL a request goes to, as `stage` builds it, before anything else is: what its
    /// `RequestInfo` carries, for a `request_hook=` to see before the hook's headers are added.
    /// Fails only where `stage` fails first (the method, then the URL and query); an unsupported
    /// query value or a URL without a host is left for `stage` to raise after the headers and
    /// body, as it does without a hook, and the scheme for `finish`, inside the hook.
    pub(crate) fn request_url(&self, method_name: &str, path: &str, query: Option<&Bound<'_, PyAny>>) -> PyResult<Url> {
        method(method_name)?;
        let (url, _, _) = self.staged_url(path, query)?;
        Ok(url)
    }

    /// Step 4 for a staged request: what reqwest checks and adds while sending it, from its
    /// `execute_request` (the scheme, then its client defaults and proxy credentials) inward.
    pub(crate) fn finish(&self, py: Python<'_>, glue: &Glue, staged: Staged) -> PyResult<Prepared> {
        let Staged { method, url, mut headers, body, copy, .. } = staged;
        let scheme = url.scheme();
        if scheme != "https" && (self.https_only || scheme != "http") {
            return Err(glue.builder_error(py, format!("builder error for url ({url}): URL scheme is not allowed")));
        }
        for (name, value) in &self.client_headers {
            if let Entry::Vacant(entry) = headers.try_entry(name).map_err(too_many_headers)? {
                entry.try_insert(value.clone()).map_err(too_many_headers)?;
            }
        }
        let invalid_uri = || glue.builder_error(py, format!("builder error for url ({url}): Parsed Url is not a valid Uri"));
        let uri: Uri = url.as_str().parse().map_err(|_| invalid_uri())?;
        let route = self.proxies.route(&uri)?;
        if let Route::Forward { auth: Some(auth), .. } = &route {
            if let Entry::Vacant(entry) = headers.try_entry(PROXY_AUTHORIZATION).map_err(too_many_headers)? {
                entry.try_insert(auth.clone()).map_err(too_many_headers)?;
            }
        }
        // tower-http's `Decompression`, reqwest's outermost layer: after reqwest's defaults and
        // the proxy credentials `execute_request` adds before calling it.
        if let Entry::Vacant(entry) = headers.try_entry(ACCEPT_ENCODING).map_err(too_many_headers)? {
            entry.try_insert(decompress::accept_encoding()).map_err(too_many_headers)?;
        }
        // What reqwest's redirect layer copies, between `Decompression` and hyper-util.
        let redirect = self
            .redirects
            .map(|policy| Box::new(Redirect::new(policy, method.clone(), uri.clone(), headers.clone(), copy)));
        // reqwest's `CookieService`, inside the redirect layer.
        let cookies = self.cookies.as_ref().and_then(|jar| Cookies::add(jar, &uri, &mut headers));
        let request = sendable(method, &uri, &route, headers, body, invalid_uri, self.http2)?;
        Ok(Prepared { request, url, route, redirect, cookies })
    }

    /// The request a redirect's `hop` makes from `redirect` (`redirect.rs`), routed and given the
    /// jar's cookies for its URL, its `host` and its target as any request, but not the proxy
    /// credentials reqwest adds only for a first request (`execute_request`), which the hop
    /// already carries if any.
    pub(crate) fn hop(&self, py: Python<'_>, glue: &Glue, redirect: &Redirect, hop: Hop) -> PyResult<Prepared> {
        let Hop { url, mut headers, body } = hop;
        let route = self.proxies.route(&redirect.uri)?;
        let invalid_uri = || glue.builder_error(py, format!("builder error for url ({url}): Parsed Url is not a valid Uri"));
        let cookies = self.cookies.as_ref().and_then(|jar| Cookies::add(jar, &redirect.uri, &mut headers));
        let request = sendable(redirect.method.clone(), &redirect.uri, &route, headers, RequestBody::full(body), invalid_uri, self.http2)?;
        Ok(Prepared { request, url, route, redirect: None, cookies })
    }
}

/// reqwest's `RequestBuilder::multipart`: the form's parts built (`multipart.rs`, with an async
/// pool's `wake`), its `Content-Type`, then its `Content-Length` when every part's length is
/// known, appended to reqwest's own headers; the body, and its copy for a redirect (an empty
/// form's only).
fn multipart_body(form: &Bound<'_, PyAny>, wake: Option<&Py<PyAny>>, reqwest_headers: &mut HeaderMap) -> PyResult<(RequestBody, Option<Bytes>)> {
    let form = Form::extract(form, wake)?;
    let copy = form.is_empty().then(Bytes::new);
    let encoded = form.encode();
    let content_type = HeaderValue::from_str(&encoded.content_type).map_err(|e| PyValueError::new_err(e.to_string()))?;
    reqwest_headers.try_append(CONTENT_TYPE, content_type).map_err(too_many_headers)?;
    if let Some(length) = encoded.length {
        reqwest_headers.try_append(CONTENT_LENGTH, HeaderValue::from(length)).map_err(too_many_headers)?;
    }
    Ok((encoded.body, copy))
}

/// hyper-util's last touches to a request for `uri` (absolute) along `route`: `host` where absent,
/// then `absolute_form` to an HTTP proxy (the URI as is), else `origin_form` (the path and query
/// alone) as the request target; `invalid_uri` if the URI can't be written that way. With
/// `defer` (`http2=True`), they're checked here, but made only once the request starts
/// (`H1Touches`).
fn sendable(
    method: Method,
    uri: &Uri,
    route: &Route,
    mut headers: HeaderMap,
    body: RequestBody,
    invalid_uri: impl Fn() -> PyErr,
    defer: bool,
) -> PyResult<Request<RequestBody>> {
    let mut host = None;
    if let Entry::Vacant(entry) = headers.try_entry(HOST).map_err(too_many_headers)? {
        let name = uri.host().ok_or_else(&invalid_uri)?;
        let name = match non_default_port(uri) {
            Some(port) => format!("{name}:{port}"),
            None => name.to_owned(),
        };
        let value = HeaderValue::from_str(&name).map_err(|_| invalid_uri())?;
        if defer {
            host = Some(value);
        } else {
            entry.try_insert(value).map_err(too_many_headers)?;
        }
    }
    let target = match uri.path_and_query() {
        _ if route.is_forward() => uri.clone(),
        Some(path_and_query) if path_and_query.as_str() != "/" => {
            let mut parts = http::uri::Parts::default();
            parts.path_and_query = Some(path_and_query.clone());
            Uri::from_parts(parts).map_err(|_| invalid_uri())?
        }
        _ => Uri::default(),
    };
    let mut request = Request::new(body);
    *request.method_mut() = method;
    *request.headers_mut() = headers;
    if defer {
        *request.uri_mut() = uri.clone();
        request.extensions_mut().insert(H1Touches { host, target, absolute: uri.clone() });
    } else {
        *request.uri_mut() = target;
    }
    Ok(request)
}
