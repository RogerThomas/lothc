//! What a finished exchange becomes: exactly what lothc's pyreqwest path returns or raises, built
//! in one pass from lothc's own classes and helpers (handed over as `glue`).
use std::cell::Cell;
use std::rc::Rc;
use std::time::Instant;

use bytes::{Buf, Bytes};
use http::{HeaderMap, Response, Version};
use http_body_util::{BodyExt, Collected};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use pyo3::exceptions::PyRuntimeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString, PyTuple};
use url::Url;

use crate::body::RequestBody;
use crate::cookie::Cookies;
use crate::decompress;
use crate::error::Failure;
use crate::h2conn::{self, H2Sender, Stamped};
use crate::headers::RawHeaders;
use crate::redirect::{Hop, Redirect};

pub(crate) type Sender = SendRequest<RequestBody>;

/// A response's whole body: the chunks it was read in, or one buffer (a decompressed or mocked
/// body). The chunks are only ever put together in the `bytes` Python gets, so a large body is
/// copied once on its way there, not twice.
pub(crate) enum WholeBody {
    Chunks(Collected<Bytes>),
    Buffer(Bytes),
}

impl WholeBody {
    fn into_py(self, py: Python<'_>) -> PyResult<Bound<'_, PyBytes>> {
        let mut chunks = match self {
            Self::Buffer(buffer) => return Ok(PyBytes::new(py, &buffer)),
            Self::Chunks(collected) => collected.aggregate(),
        };
        PyBytes::new_with(py, chunks.remaining(), |destination| {
            chunks.copy_to_slice(destination);
            Ok(())
        })
    }
}

/// The status line, headers and whole body of a response.
pub(crate) struct Head {
    pub(crate) status: u16,
    pub(crate) version: Version,
    pub(crate) headers: HeaderMap,
    pub(crate) body: WholeBody,
}

/// Send one request on a ready connection and wait for the response's head. A request hyper
/// hands back unsent (the connection was already closing) comes back as `Failure::Unsent`.
pub(crate) async fn send(sender: &mut Sender, request: http::Request<RequestBody>) -> Result<Response<Incoming>, Failure> {
    if sender.ready().await.is_err() {
        return Err(Failure::Unsent(Box::new(request)));
    }
    match sender.try_send_request(request).await {
        Ok(response) => Ok(response),
        Err(mut error) => Err(match error.take_message() {
            Some(request) => Failure::Unsent(Box::new(request)),
            None => Failure::of_hyper(&error.into_error()),
        }),
    }
}

/// What one exchange of a request came to: its final response, or a redirect to follow.
pub(crate) enum Fetched {
    Head(Head),
    /// `redirect` now describes the hop's request; the redirect response went unread.
    Hop(Hop),
}

/// A response's head has arrived: its cookies go into the jar (`cookies`, with
/// `cookie_store=True`), a redirect's included, then the hop to follow, if `redirect` (the
/// request's redirect state, when the client follows redirects) says to follow it.
fn arrived(response: &Response<Incoming>, redirect: Option<&mut Redirect>, cookies: Option<&Cookies>) -> Result<Option<Hop>, Failure> {
    if let Some(cookies) = cookies {
        cookies.store(response.headers());
    }
    match redirect {
        Some(redirect) => redirect.next(response.status().as_u16(), response.headers()),
        None => Ok(None),
    }
}

/// Send one request on a ready connection and read the whole response (see `send`), decoded if
/// its headers say so, unless `redirect` says to follow it (`arrived`).
/// `head`, if given, is told when the final response's head arrived (for `read_timeout`).
pub(crate) async fn fetch(
    sender: &mut Sender,
    request: http::Request<RequestBody>,
    redirect: Option<&mut Redirect>,
    cookies: Option<&Cookies>,
    head: Option<&Cell<Option<Instant>>>,
) -> Result<Fetched, Failure> {
    let response = send(sender, request).await?;
    if let Some(hop) = arrived(&response, redirect, cookies)? {
        return Ok(Fetched::Hop(hop));
    }
    if let Some(head) = head {
        head.set(Some(Instant::now()));
    }
    // Read here rather than in a shared async helper: that extra layer moved the response's head
    // in and out of its future, ~200 instructions on every request.
    let (mut parts, body) = response.into_parts();
    let body = match decompress::coding(&parts.headers) {
        None => WholeBody::Chunks(body.collect().await.map_err(|e| Failure::of_read(&e))?),
        Some(coding) => WholeBody::Buffer(decompress::read(coding, &mut parts.headers, body).await?),
    };
    Ok(Fetched::Head(Head { status: parts.status.as_u16(), version: parts.version, headers: parts.headers, body }))
}

/// `fetch` over an HTTP/2 connection (`h2conn::send`, with `resend`, the request's copy to send again
/// if the server refuses it). `head` is also told of each frame of the body read (`Stamped`).
pub(crate) async fn fetch_h2(
    sender: H2Sender,
    request: http::Request<RequestBody>,
    resend: Option<http::Request<RequestBody>>,
    redirect: Option<&mut Redirect>,
    cookies: Option<&Cookies>,
    head: Option<Rc<Cell<Option<Instant>>>>,
) -> Result<Fetched, Failure> {
    let response = h2conn::send(sender, request, resend).await?;
    if let Some(hop) = arrived(&response, redirect, cookies)? {
        return Ok(Fetched::Hop(hop));
    }
    if let Some(head) = &head {
        head.set(Some(Instant::now()));
    }
    let (mut parts, body) = response.into_parts();
    let body = Stamped { body, at: head };
    let body = match decompress::coding(&parts.headers) {
        None => WholeBody::Chunks(body.collect().await.map_err(|e| Failure::of_read(&e))?),
        Some(coding) => WholeBody::Buffer(decompress::read(coding, &mut parts.headers, body).await?),
    };
    Ok(Fetched::Head(Head { status: parts.status.as_u16(), version: parts.version, headers: parts.headers, body }))
}

/// One request's Python-facing settings, carried from `request()` to its completion.
pub(crate) struct Exchange {
    pub(crate) method: Py<PyString>,
    pub(crate) url: Url,
    pub(crate) decode: Option<Py<PyAny>>,
    pub(crate) raises: Option<Py<PyAny>>,
    /// With `raises`, a 4xx/5xx comes back as a deferred error response (`raise_for_status=False`)
    /// instead of raising; without `raises` nothing is checked either way.
    pub(crate) defer_error: bool,
    pub(crate) typed_headers: Option<Py<PyAny>>,
    pub(crate) headers_only: bool,
    pub(crate) started: Instant,
}

/// lothc's own classes and helpers, read once from the `glue` object the client passes in.
pub(crate) struct Glue {
    response: Py<PyAny>,
    request_info: Py<PyAny>,
    lazy_headers: Py<PyAny>,
    eager_headers: Py<PyAny>,
    status_error: Py<PyAny>,
    error_response: Py<PyAny>,
    parse_typed_headers: Py<PyAny>,
    connection_error: Py<PyAny>,
    timeout_error: Py<PyAny>,
    transport_error: Py<PyAny>,
    builder_error: Py<PyAny>,
    decode_error: Py<PyAny>,
    request_error: Py<PyAny>,
    decode_failure: Py<PyAny>,
    http_10: Py<PyString>,
    http_11: Py<PyString>,
    http_2: Py<PyString>,
}

impl Glue {
    pub(crate) fn new(py: Python<'_>, glue: &Bound<'_, PyAny>) -> PyResult<Self> {
        let get = |name: &str| glue.getattr(name).map(Bound::unbind);
        Ok(Self {
            response: get("response")?,
            request_info: get("request_info")?,
            lazy_headers: get("lazy_headers")?,
            eager_headers: get("eager_headers")?,
            status_error: get("status_error")?,
            error_response: get("error_response")?,
            parse_typed_headers: get("parse_typed_headers")?,
            connection_error: get("connection_error")?,
            timeout_error: get("timeout_error")?,
            transport_error: get("transport_error")?,
            builder_error: get("builder_error")?,
            decode_error: get("decode_error")?,
            request_error: get("request_error")?,
            decode_failure: get("decode_failure")?,
            http_10: PyString::intern(py, "HTTP/1.0").unbind(),
            http_11: PyString::intern(py, "HTTP/1.1").unbind(),
            http_2: PyString::intern(py, "HTTP/2.0").unbind(),
        })
    }

    /// A response's `http_version`, as pyreqwest writes it; HTTP/1.1, the common one, is one
    /// comparison.
    fn version(&self, version: Version) -> &Py<PyString> {
        if version == Version::HTTP_11 {
            &self.http_11
        } else if version == Version::HTTP_2 {
            &self.http_2
        } else {
            &self.http_10
        }
    }

    fn error(py: Python<'_>, class: &Py<PyAny>, message: String) -> PyErr {
        match class.bind(py).call1((message,)) {
            Ok(error) => PyErr::from_value(error),
            Err(error) => error,
        }
    }

    /// `HTTPTransportError`: no usable response (a redirect that can't be followed).
    pub(crate) fn transport_error(&self, py: Python<'_>, message: String) -> PyErr {
        Self::error(py, &self.transport_error, message)
    }

    /// `HTTPTransportError` for a request that can never be sent (reqwest's builder error),
    /// marked so neither a retry nor `sse()` tries it again.
    pub(crate) fn builder_error(&self, py: Python<'_>, message: String) -> PyErr {
        Self::error(py, &self.builder_error, message)
    }

    /// `HTTPConnectionError`: the connection failed, or was lost mid-request.
    pub(crate) fn connection_error(&self, py: Python<'_>, message: String) -> PyErr {
        Self::error(py, &self.connection_error, message)
    }

    /// `HTTPTimeoutError`: the request's total timeout elapsed.
    pub(crate) fn timeout_error(&self, py: Python<'_>) -> PyErr {
        Self::error(py, &self.timeout_error, "request timed out".to_owned())
    }

    /// The `RuntimeError` a request still in flight gets when its client closes.
    pub(crate) fn closed_error() -> PyErr {
        PyRuntimeError::new_err("The client is closed; it was used after its context exited")
    }

    /// lothc's `RequestInfo` for a request of `method` to `url`.
    pub(crate) fn request_info_of<'py>(&self, py: Python<'py>, method: &Bound<'py, PyString>, url: &Url) -> PyResult<Bound<'py, PyAny>> {
        self.request_info.bind(py).call1((method, url.as_str(), url.path(), url.host_str()))
    }

    fn request_info<'py>(&self, py: Python<'py>, exchange: &Exchange) -> PyResult<Bound<'py, PyAny>> {
        self.request_info_of(py, exchange.method.bind(py), &exchange.url)
    }

    /// The exception a failed exchange raises.
    pub(crate) fn failure(&self, py: Python<'_>, failure: Failure) -> PyErr {
        match failure {
            Failure::Timeout => self.timeout_error(py),
            Failure::Transport(message) => self.connection_error(py, message),
            // Marked, since the retry middleware doesn't retry it.
            Failure::Decode(message) => Self::error(py, &self.decode_error, message),
            Failure::Redirect(message) => self.transport_error(py, message),
            Failure::Builder(message) => self.builder_error(py, message),
            Failure::Unsent(_) | Failure::Refused { .. } => {
                self.connection_error(py, "connection closed before the request could be sent".to_owned())
            }
            Failure::Closed => Self::closed_error(),
            Failure::Raised(error) => error,
            Failure::TimedOut(message) => Self::error(py, &self.timeout_error, message),
            // Marked, since the retry loop doesn't retry it.
            Failure::Request(message) => Self::error(py, &self.request_error, message),
        }
    }

    /// What a successful response raises when decoding its body (or its headers, for
    /// `response_headers_type`) raised `error`: `HTTPDecodeError` for a decode failure, chained to
    /// it, and anything else as it was. Only a failed decode pays for this.
    fn decode_failure(
        &self,
        py: Python<'_>,
        error: PyErr,
        status: u16,
        body: &Bound<'_, PyBytes>,
        request_info: &Bound<'_, PyAny>,
        headers: &Bound<'_, PyAny>,
    ) -> PyErr {
        match self.decode_failure.bind(py).call1((error.into_value(py), status, body, request_info, headers)) {
            Ok(failure) => PyErr::from_value(failure),
            Err(error) => error,
        }
    }

    /// A streamed response's head as `(status, RawHeaders, http_version)`.
    pub(crate) fn stream_head<'py>(&self, py: Python<'py>, status: u16, version: Version, headers: HeaderMap) -> PyResult<Bound<'py, PyTuple>> {
        let version = self.version(version);
        let headers = Bound::new(py, RawHeaders::new(headers))?;
        PyTuple::new(py, [status.into_pyobject(py)?.into_any(), headers.into_any(), version.bind(py).clone().into_any()])
    }

    /// What lothc's pyreqwest path returns (a `Response`, or a deferred error response for a
    /// 4xx/5xx with `defer_error`) or raises for this exchange.
    pub(crate) fn outcome<'py>(
        &self,
        py: Python<'py>,
        exchange: &Exchange,
        result: Result<Head, Failure>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let head = match result {
            Ok(head) => head,
            Err(failure) => return Err(self.failure(py, failure)),
        };
        let elapsed = exchange.started.elapsed().as_secs_f64();
        let request_info = self.request_info(py, exchange)?;
        let body = head.body.into_py(py)?;
        let version = self.version(head.version);
        if head.status >= 400 {
            if let Some(raises) = &exchange.raises {
                if exchange.defer_error {
                    let headers = self.lazy_headers.bind(py).call1((RawHeaders::new(head.headers),))?;
                    return self.error_response.bind(py).call1((
                        raises.bind(py),
                        head.status,
                        headers,
                        request_info,
                        version.bind(py),
                        elapsed,
                        body,
                    ));
                }
                let headers = self.eager_headers.bind(py).call1((RawHeaders::new(head.headers),))?;
                let error = self.status_error.bind(py).call1((raises.bind(py), head.status, body, request_info, headers))?;
                return Err(PyErr::from_value(error));
            }
        }
        let headers = self.lazy_headers.bind(py).call1((RawHeaders::new(head.headers),))?;
        let data = if exchange.headers_only {
            py.None().into_bound(py)
        } else {
            match &exchange.decode {
                Some(decode) => match decode.bind(py).call1((&body,)) {
                    Ok(data) => data,
                    Err(error) => return Err(self.decode_failure(py, error, head.status, &body, &request_info, &headers)),
                },
                None => body.clone().into_any(),
            }
        };
        let typed_headers = match &exchange.typed_headers {
            Some(header_type) => match self.parse_typed_headers.bind(py).call1((&headers, header_type.bind(py))) {
                Ok(typed_headers) => typed_headers,
                Err(error) => {
                    // As on pyreqwest, which never reads a `head`/`options` body: none to carry.
                    let body = if exchange.headers_only { PyBytes::new(py, b"") } else { body };
                    return Err(self.decode_failure(py, error, head.status, &body, &request_info, &headers));
                }
            },
            None => py.None().into_bound(py),
        };
        self.response
            .bind(py)
            .call1((data, head.status, headers, typed_headers, request_info, version.bind(py), elapsed))
    }

    /// Resolve `fut` with `outcome`, unless its caller already gave up on it (cancelled).
    pub(crate) fn settle(py: Python<'_>, fut: &Py<PyAny>, outcome: PyResult<Bound<'_, PyAny>>) -> PyResult<()> {
        let fut = fut.bind(py);
        if fut.call_method0(intern!(py, "done"))?.is_truthy()? {
            return Ok(());
        }
        match outcome {
            Ok(value) => fut.call_method1(intern!(py, "set_result"), (value,))?,
            Err(error) => fut.call_method1(intern!(py, "set_exception"), (error.into_value(py),))?,
        };
        Ok(())
    }
}
