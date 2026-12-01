//! The HTTP server for private Unix sockets.
//!
//! Handlers are tasks or blocking functions. Each gets a context that ends when
//! the client disconnects, so an abandoned request stops waiting but still
//! records its outcome.

use super::store::Lock;
use crate::{
    context::{Context, block_on, runtime},
    error::{Error, Kind, Result, exhausted},
    json::{self, Shaped},
    paths, process,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, body::Incoming, header, service::service_fn};
use hyper_util::{rt::TokioIo, server::graceful::GracefulShutdown};
use serde::Serialize;
use std::{
    fs::{self, Permissions},
    future::Future,
    io,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio_util::task::TaskTracker;

const BODY_LIMIT: usize = 1 << 20;
/// What remains of an oversized body is read up to here, and then only for the
/// delay that lets its sender notice the reply.
const DISCARD_LIMIT: usize = 256 << 10;
const DISCARD_DELAY: Duration = Duration::from_millis(500);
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

/// A handler that runs on a blocking thread.
pub type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

type Reply = Pin<Box<dyn Future<Output = Response> + Send>>;

/// A handler that runs as a task and never blocks.
pub type TaskHandler = Arc<dyn Fn(Request) -> Reply + Send + Sync>;

#[derive(Clone)]
pub enum Service {
    Blocking(Handler),
    Task(TaskHandler),
}

impl From<Handler> for Service {
    fn from(handler: Handler) -> Self {
        Self::Blocking(handler)
    }
}

impl From<TaskHandler> for Service {
    fn from(handler: TaskHandler) -> Self {
        Self::Task(handler)
    }
}

/// Serves until the context ends, then lets open requests finish for a bounded
/// time. `start` runs once the socket exists and before any request is served.
pub fn serve(
    context: &Context,
    socket: &Path,
    service: &Service,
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
    block_on(accept(context, socket, listener, service))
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
    let bound = process::creating(|| UnixListener::bind(socket));
    let listener = bound.map_err(|error| {
        let why = match (error.raw_os_error(), error.kind()) {
            (None, io::ErrorKind::InvalidInput) => "invalid argument".to_owned(),
            _ => crate::error::reason(&error),
        };
        Error::new(format!("listen unix {}: bind: {why}", socket.display()))
    })?;
    let bound = Bound(socket.to_owned());
    // Systems shorten it to the longest queue they allow, which may be more
    // than the standard library asks for.
    rustix::net::listen(&listener, i32::MAX).map_err(|error| {
        let why = crate::error::reason(&error.into());
        Error::new(format!("listen unix {}: listen: {why}", socket.display()))
    })?;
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
    service: &Service,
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
        let accepted = match context.run(accept_next(&listener)).await {
            Err(_) => break,
            Ok(accepted) => accepted,
        };
        let stream = match accepted {
            Ok(stream) => stream,
            Err(error) if transient(&error) => {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
            Err(error) => return Err(accept_error(error)),
        };
        let (service, open) = (service.clone(), open.clone());
        let serving = service_fn(move |request| respond(service.clone(), open.clone(), request));
        let connection = builder.serve_connection(TokioIo::new(stream), serving);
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

async fn accept_next(listener: &tokio::net::UnixListener) -> io::Result<tokio::net::UnixStream> {
    let accepted = std::future::poll_fn(|context| {
        process::poll_creating(context, |context| listener.poll_accept(context))
    });
    accepted.await.map(|(stream, _)| stream)
}

/// Accept failures that concern one connection or pass on their own.
fn transient(error: &io::Error) -> bool {
    exhausted(error)
        || matches!(
            error.kind(),
            io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted
        )
}

/// Reads a request body. An oversized one is discarded up to a bound, so its
/// sender gets to read the refusal instead of a broken connection.
async fn read_body(mut body: Incoming) -> io::Result<(Vec<u8>, bool)> {
    let mut data = Vec::new();
    let mut discarded = 0;
    let mut deadline = None;
    loop {
        let frame = match deadline {
            None => body.frame().await,
            Some(at) => match tokio::time::timeout_at(at, body.frame()).await {
                Ok(frame) => frame,
                Err(_) => return Ok((Vec::new(), true)),
            },
        };
        let Some(frame) = frame else {
            return Ok(match discarded {
                0 => (data, false),
                _ => (Vec::new(), true),
            });
        };
        let frame = frame.map_err(io::Error::other)?;
        let Some(chunk) = frame.data_ref() else {
            continue;
        };
        if discarded == 0 && data.len() + chunk.len() <= BODY_LIMIT {
            data.extend_from_slice(chunk);
            continue;
        }
        discarded += chunk.len();
        data.clear();
        if discarded > DISCARD_LIMIT && deadline.is_none() {
            deadline = Some(tokio::time::Instant::now() + DISCARD_DELAY);
        }
    }
}

async fn respond(
    service: Service,
    open: TaskTracker,
    request: hyper::Request<Incoming>,
) -> Result<hyper::Response<Full<Bytes>>, io::Error> {
    let (parts, body) = request.into_parts();
    let (body, body_too_large) = read_body(body).await?;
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
    let running = match service {
        Service::Blocking(handler) => {
            open.spawn_blocking_on(move || handler(&request), runtime().handle())
        }
        Service::Task(handler) => open.spawn_on(handler(request), runtime().handle()),
    };
    let response = running.await.map_err(io::Error::other)?;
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
