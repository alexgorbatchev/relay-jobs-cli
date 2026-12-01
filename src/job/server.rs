//! The HTTP server for private Unix sockets.
//!
//! Handlers are blocking functions. Each runs on its own thread with a context
//! that ends when the client disconnects, so an abandoned request stops waiting
//! but still records its outcome.

use super::store::Lock;
use crate::{
    context::{Context, block_on, runtime},
    error::{Error, Kind, Result},
    json::{self, Shaped},
    paths,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, header, service::service_fn};
use hyper_util::{rt::TokioIo, server::graceful::GracefulShutdown};
use serde::Serialize;
use std::{
    fs::{self, Permissions},
    io,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio_util::task::TaskTracker;

const BODY_LIMIT: usize = 1 << 20;
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(5);

pub struct Request {
    pub method: Method,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub body_too_large: bool,
    pub context: Context,
}

impl Request {
    /// The first value of a query parameter, or empty.
    pub fn parameter(&self, name: &str) -> &str {
        self.query
            .iter()
            .find(|(key, _)| key == name)
            .map_or("", |(_, value)| value)
    }

    pub fn parameters<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.query
            .iter()
            .filter(move |(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    pub fn decode<T: Shaped>(&self) -> Result<T, Response> {
        let failed = |reason: String| Response::failure(400, &reason);
        if self.body_too_large {
            return Err(failed("http: request body too large".into()));
        }
        json::decode_strict(&self.body).map_err(failed)
    }

    /// The path's segments, decoded.
    pub fn segments(&self) -> Vec<String> {
        let path = self.path.strip_prefix('/').unwrap_or(&self.path);
        path.split('/')
            .map(|segment| {
                percent_encoding::percent_decode_str(segment)
                    .decode_utf8_lossy()
                    .into_owned()
            })
            .collect()
    }

    pub fn is_read(&self) -> bool {
        self.method == Method::GET || self.method == Method::HEAD
    }
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
    /// Close the connection instead of replying.
    pub hang_up: bool,
}

impl Response {
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
            hang_up: false,
        }
    }

    pub fn failure(status: u16, message: &str) -> Self {
        Self {
            status,
            headers: vec![
                ("Content-Type", "text/plain; charset=utf-8".into()),
                ("X-Content-Type-Options", "nosniff".into()),
            ],
            body: format!("{message}\n").into_bytes(),
            hang_up: false,
        }
    }

    pub fn json<T: Serialize + ?Sized>(value: &T) -> Self {
        match json::encode(value) {
            Ok(text) => Self {
                status: 200,
                headers: vec![("Content-Type", "application/json".into())],
                body: format!("{text}\n").into_bytes(),
                hang_up: false,
            },
            Err(error) => Self::failure(500, error.message()),
        }
    }

    /// Replies with a value, or with the status its error calls for.
    pub fn result<T: Serialize>(result: Result<T>) -> Self {
        match result {
            Ok(value) => Self::json(&value),
            Err(error) => Self::error(&error),
        }
    }

    pub fn error(error: &Error) -> Self {
        let status = match error.kind() {
            Kind::Api(status) => status,
            Kind::NotFound => 404,
            _ => 500,
        };
        Self::failure(status, error.message())
    }

    pub fn not_found() -> Self {
        Self::failure(404, "404 page not found")
    }

    pub fn method_not_allowed(allowed: &str) -> Self {
        let mut response = Self::failure(405, "Method Not Allowed");
        response.headers.push(("Allow", allowed.into()));
        response
    }
}

pub type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

/// Serves until the context ends, then lets open requests finish for a bounded
/// time. `start` runs once the socket exists and before any request is served.
pub fn serve(
    context: &Context,
    socket: &Path,
    handler: &Handler,
    start: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let mut lock_path = socket.as_os_str().to_owned();
    lock_path.push(".lock");
    let _lock = Lock::try_acquire(Path::new(&lock_path))
        .map_err(|error| error.context("service already running or lock unavailable"))?;
    if let Some(directory) = socket.parent() {
        paths::create_directories(directory, 0o700)?;
    }
    match paths::remove(socket) {
        Err(error) if !error.is(Kind::NotFound) => return Err(error),
        _ => {}
    }
    let (listener, _bound) = bind(socket)?;
    start()?;
    block_on(accept(context, socket, listener, handler))
}

/// Removes the socket when the service stops.
struct Bound(PathBuf);

impl Drop for Bound {
    fn drop(&mut self) {
        // A failure leaves a stale socket, which the next start replaces.
        let _ = fs::remove_file(&self.0);
    }
}

fn bind(socket: &Path) -> Result<(UnixListener, Bound)> {
    let listener = UnixListener::bind(socket).map_err(|error| {
        let why = match (error.raw_os_error(), error.kind()) {
            (None, io::ErrorKind::InvalidInput) => "invalid argument".to_owned(),
            _ => crate::error::reason(&error),
        };
        Error::new(format!("listen unix {}: bind: {why}", socket.display()))
    })?;
    let bound = Bound(socket.to_owned());
    fs::set_permissions(socket, Permissions::from_mode(0o600))
        .map_err(|error| Error::path("chmod", socket, &error))?;
    listener
        .set_nonblocking(true)
        .map_err(|error| Error::system(&error))?;
    Ok((listener, bound))
}

async fn accept(
    context: &Context,
    socket: &Path,
    listener: UnixListener,
    handler: &Handler,
) -> Result<()> {
    let accept_error = |error: io::Error| {
        Error::system(&error).context(format!("accept unix {}: accept", socket.display()))
    };
    let listener = tokio::net::UnixListener::from_std(listener).map_err(accept_error)?;
    let graceful = GracefulShutdown::new();
    let open = TaskTracker::new();
    let mut builder = hyper::server::conn::http1::Builder::new();
    // Clients keep idle connections between polls, so idling is not an error.
    builder.header_read_timeout(None);
    loop {
        let accepted = match context.run(listener.accept()).await {
            Err(_) => break,
            Ok(accepted) => accepted,
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(error) if transient(&error) => {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
            Err(error) => return Err(accept_error(error)),
        };
        let (handler, open) = (handler.clone(), open.clone());
        let service = service_fn(move |request| respond(handler.clone(), open.clone(), request));
        let connection = builder.serve_connection(TokioIo::new(stream), service);
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            // A failed connection concerns only its client, which sees it too.
            let _ = connection.await;
        });
    }
    drop(listener);
    open.close();
    let finished = async { tokio::join!(graceful.shutdown(), open.wait()) };
    // Requests still open after the limit end with the process.
    let _ = tokio::time::timeout(SHUTDOWN_LIMIT, finished).await;
    Ok(())
}

/// Accept failures that concern one connection or pass on their own.
fn transient(error: &io::Error) -> bool {
    let exhausted = [
        rustix::io::Errno::MFILE,
        rustix::io::Errno::NFILE,
        rustix::io::Errno::NOBUFS,
        rustix::io::Errno::NOMEM,
    ]
    .iter()
    .any(|errno| error.raw_os_error() == Some(errno.raw_os_error()));
    exhausted
        || matches!(
            error.kind(),
            io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted
        )
}

async fn respond(
    handler: Handler,
    open: TaskTracker,
    request: hyper::Request<hyper::body::Incoming>,
) -> Result<hyper::Response<Full<Bytes>>, io::Error> {
    let (parts, body) = request.into_parts();
    let (body, body_too_large) = match http_body_util::Limited::new(body, BODY_LIMIT)
        .collect()
        .await
    {
        Ok(body) => (body.to_bytes().to_vec(), false),
        Err(_) => (Vec::new(), true),
    };
    let query = parts.uri.query().unwrap_or_default();
    let head = parts.method == Method::HEAD;
    let context = Context::background();
    // Dropping this future, as a disconnected client causes, ends the context.
    let _disconnected = context.token().clone().drop_guard();
    let request = Request {
        method: parts.method,
        path: parts.uri.path().to_owned(),
        query: form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect(),
        body,
        body_too_large,
        context,
    };
    // A handler whose client has gone still finishes before the service stops.
    let response = open
        .spawn_blocking_on(move || handler(&request), runtime().handle())
        .await
        .map_err(io::Error::other)?;
    if response.hang_up {
        return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
    }
    let mut reply = hyper::Response::builder().status(response.status);
    for (name, value) in &response.headers {
        reply = reply.header(*name, value);
    }
    let sized = response
        .headers
        .iter()
        .any(|(name, _)| *name == "Content-Length");
    if head && !sized && !response.body.is_empty() {
        reply = reply.header(header::CONTENT_LENGTH, response.body.len());
    }
    let body = if head { Vec::new() } else { response.body };
    reply
        .body(Full::new(Bytes::from(body)))
        .map_err(io::Error::other)
}
