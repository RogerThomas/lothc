//! HTTP/2 for an async `Pool` with `http2=True`, as reqwest runs it under pyreqwest: hyper's own
//! `client::conn::http2` over a connection whose TLS handshake chose `h2` (ALPN), with hyper's
//! default settings, its tasks spawned on the pool's single-thread executor (`LocalExec`), so it
//! all runs on the loop's thread, as HTTP/1.1 does.
//!
//! One connection per origin carries every request at once, each a task of its own that the pool
//! can abort (a timeout, a cancel, a stream closed early), which resets just that stream. The
//! socket is closed only once hyper has dropped it (`Io`), never while a stream still runs on it.
//!
//! A request the server refused without processing it (GOAWAY `NO_ERROR` or `REFUSED_STREAM`) is
//! sent again, at most twice per request (per redirect hop), if its body can be copied, as
//! reqwest's default retry policy does (`retry.rs`: its `ProtocolNacks` classifier, with no
//! budget). That sits below lothc's own retries and doesn't count toward `max_retries`.
use std::cell::Cell;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_executor::LocalSpawner;
use futures_util::task::LocalSpawnExt;
use http::{Request, Response};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::client::conn::http2;

use crate::body::RequestBody;
use crate::error::Failure;
use crate::io::{LoopReady, Stream};

pub(crate) type H2Sender = http2::SendRequest<H2Body>;

/// A request's body as an HTTP/2 connection takes it: a type of its own, so hyper's request
/// channel is compiled separately for HTTP/2. Sharing HTTP/1's copy cost every HTTP/1 request,
/// sync ones included, ~370 instructions: with a second caller, LLVM stopped inlining it.
pub(crate) struct H2Body(RequestBody);

impl Body for H2Body {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        Pin::new(&mut self.get_mut().0).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

/// hyper's executor for an HTTP/2 connection's tasks: the pool's own, on the loop's thread.
#[derive(Clone)]
pub(crate) struct LocalExec(pub(crate) LocalSpawner);

impl<F: Future<Output = ()> + 'static> hyper::rt::Executor<F> for LocalExec {
    fn execute(&self, fut: F) {
        // Fails only once the pool has closed, when nothing is left to run it.
        let _ = self.0.spawn_local(fut);
    }
}

/// An HTTP/2 connection's stream, which says when hyper has let go of it, connection `conn` of
/// that `generation` pushed to `closed`: only then may its socket be closed.
pub(crate) struct Io {
    pub(crate) stream: Stream<LoopReady>,
    pub(crate) closed: Rc<Cell<Vec<(usize, u32)>>>,
    pub(crate) conn: usize,
    pub(crate) generation: u32,
}

impl Drop for Io {
    fn drop(&mut self) {
        let mut closed = self.closed.take();
        closed.push((self.conn, self.generation));
        self.closed.set(closed);
    }
}

impl hyper::rt::Read for Io {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: hyper::rt::ReadBufCursor<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl hyper::rt::Write for Io {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

/// The connection's sender and the future that dispatches its requests (to spawn), with hyper's
/// default settings, as reqwest leaves them. Its handshake only queues the preface (the stream's
/// TLS handshake is over), so it is ready at once.
pub(crate) fn handshake(exec: LocalExec, io: Io) -> Result<(H2Sender, impl Future<Output = ()>), String> {
    let handshake = http2::Builder::new(exec).handshake::<_, H2Body>(io);
    match futures_util::FutureExt::now_or_never(handshake) {
        Some(Ok((sender, connection))) => Ok((sender, async move {
            let _ = connection.await;
        })),
        Some(Err(error)) => Err(crate::error::error_chain(&error)),
        None => Err("internal error: the HTTP/2 handshake would block".to_owned()),
    }
}

/// A copy of `request` to send again if the server refuses it, as reqwest's retry policy makes one
/// (`clone_request`): `None` once it has been resent twice, or if its body can't be copied (a
/// multipart body with parts, which reqwest always streams).
pub(crate) fn resend_copy(request: &Request<RequestBody>, resent: u8) -> Option<Request<RequestBody>> {
    if resent >= 2 {
        return None;
    }
    let RequestBody::Full(body) = request.body() else { return None };
    let mut copy = Request::new(RequestBody::Full(body.clone()));
    *copy.method_mut() = request.method().clone();
    *copy.uri_mut() = request.uri().clone();
    *copy.version_mut() = request.version();
    *copy.headers_mut() = request.headers().clone();
    *copy.extensions_mut() = request.extensions().clone();
    Some(copy)
}

/// Whether the server refused the request without processing it, and on a connection going away
/// (reqwest's `is_retryable_error`): GOAWAY `NO_ERROR` or `REFUSED_STREAM`, sent by the server.
fn refusal(error: &hyper::Error) -> Option<bool> {
    let h2 = std::error::Error::source(error)?.downcast_ref::<h2::Error>()?;
    if !h2.is_remote() {
        return None;
    }
    if h2.is_go_away() && h2.reason() == Some(h2::Reason::NO_ERROR) {
        return Some(true);
    }
    (h2.is_reset() && h2.reason() == Some(h2::Reason::REFUSED_STREAM)).then_some(false)
}

/// Send `request` and wait for its response's head. The connection's sender is let go once the
/// request is handed over, so a connection that is expiring isn't held open by it. A refused
/// request comes back as `Failure::Refused` with `resend` (its copy), if there is one.
pub(crate) async fn send(mut sender: H2Sender, request: Request<RequestBody>, resend: Option<Request<RequestBody>>) -> Result<Response<Incoming>, Failure> {
    if sender.ready().await.is_err() {
        return Err(Failure::Unsent(Box::new(request)));
    }
    let response = sender.try_send_request(request.map(H2Body));
    drop(sender);
    match response.await {
        Ok(response) => Ok(response),
        Err(mut error) => Err(match error.take_message() {
            Some(request) => Failure::Unsent(Box::new(request.map(|body| body.0))),
            None => {
                let error = error.into_error();
                match (refusal(&error), resend) {
                    (Some(goaway), Some(request)) => Failure::Refused { request: Box::new(request), goaway },
                    _ => Failure::of_hyper(&error),
                }
            }
        }),
    }
}

/// A response body that stamps `at` with the time of each frame it reads: an HTTP/2 stream's own
/// read clock for `read_timeout`, since its socket's carries every other stream's frames too.
pub(crate) struct Stamped {
    pub(crate) body: Incoming,
    pub(crate) at: Option<Rc<Cell<Option<Instant>>>>,
}

impl Body for Stamped {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.body).poll_frame(cx);
        if let (Poll::Ready(Some(_)), Some(at)) = (&polled, &this.at) {
            at.set(Some(Instant::now()));
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}
