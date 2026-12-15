//! `lothc._native`: lothc's own HTTP transport, selected with `native=` (see
//! `lothc/_transport_native.py`'s `_NativeTransport`). hyper's low-level `client::conn::http1` (and
//! `http2`, for an async client with `http2=True`), after fastpg's design: no tokio and no I/O thread. The async `Pool` runs on the asyncio loop's thread
//! over sockets the loop watches; the `SyncPool` drives the same futures on the calling thread.
//!
//! Requests are built exactly as lothc's pyreqwest path builds them (`request.rs`), and what a
//! caller gets back is built from lothc's own classes (`response.rs`), so the two transports agree
//! on the wire and in Python.
//!
//! - `connect`: how a connection's socket is set up (`resolve`, `local_address`, keepalive), and
//!   `connect_timeout`/`read_timeout`, as reqwest's connector does it;
//! - `io`: non-blocking sockets for hyper, and where their readiness comes from;
//! - `tls`: rustls over those sockets, configured as reqwest 0.13 configures it;
//! - `request`: URL joining, query/form/JSON encoding, header order;
//! - `response`: one exchange (`fetch`) and its result as lothc's `Response` or exception;
//! - `decompress`: `Accept-Encoding` and gzip/deflate/br/zstd response bodies, as reqwest's;
//! - `stream`: a streamed response body, read (and decoded) as it arrives;
//! - `h2conn`: HTTP/2 for an async pool with `http2=True`, as hyper runs it for reqwest;
//! - `pool`/`sync_pool`: connection pooling, timeouts and cancellation;
//! - `idle`: when an idle connection may be reused, as reqwest's pool decides it;
//! - `limit`: `max_connections`/`pool_timeout`, the slots pyreqwest gives a client's requests;
//! - `proxy`: which proxy a request goes through, and the proxy handshakes, as reqwest's;
//! - `redirect`: following redirects, as reqwest's default policy does;
//! - `cookie`: `cookie_store=True`'s cookie jar, as reqwest's;
//! - `mock`: how `lothc.testing`'s mocker answers a request a pool built, instead of the network;
//! - `headers`: `RawHeaders`, a response's headers until `_LazyHeaders` reads them.
//!
//! Windows runs the same code over Winsock: each module with a POSIX-only part keeps its Windows
//! twin in a `windows` child module (`io/windows.rs` and so on), so POSIX source lines never move.
mod body;
mod chunks;
mod connect;
mod cookie;
mod decompress;
mod error;
mod h2conn;
mod headers;
mod idle;
mod io;
mod json;
mod limit;
mod mock;
mod multipart;
mod pool;
mod proxy;
mod redirect;
mod request;
mod response;
mod stream;
mod sync_pool;
mod tls;

use pyo3::prelude::*;

// Free-threading safe without the GIL: `Pool` keeps its state in a `ThreadBound`, usable only on
// the thread that created it (another thread gets a `RuntimeError`), and a `Stream` and an
// `Intercepted` reach only that state; `SyncPool` is frozen, with its mutable state (idle
// connections, the lazily built TLS config, the cookie jar) behind locks and atomics, and so are
// a `SyncStream`, whose state no call holds locked while it waits, and a `SyncIntercepted`;
// `RawHeaders` is frozen and immutable, and the mock hook sits behind a lock and an atomic.
#[pymodule(gil_used = false)]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<pool::Pool>()?;
    m.add_class::<pool::AsyncStream>()?;
    m.add_class::<sync_pool::SyncPool>()?;
    m.add_class::<sync_pool::SyncStream>()?;
    m.add_class::<headers::RawHeaders>()?;
    m.add_class::<connect::ConnectOptions>()?;
    m.add_class::<pool::Intercepted>()?;
    m.add_class::<sync_pool::SyncIntercepted>()?;
    m.add_function(wrap_pyfunction!(mock::set_mock_hook, m)?)?;
    m.add("ClientBuildError", m.py().get_type::<error::ClientBuildError>())
}
