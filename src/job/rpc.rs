//! The HTTP client for private Unix sockets.

use super::model::CONNECT_TIMEOUT;
use crate::{
    context::{Context, block_on},
    error::{Error, Kind, Result, exhausted, reason},
    json::{self, Shaped},
    process,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, StatusCode, Uri, body::Incoming, http::uri};
use hyper_util::{
    client::legacy::{
        Client,
        connect::{Connected, Connection},
    },
    rt::{TokioExecutor, TokioIo},
};
use percent_encoding::{AsciiSet, CONTROLS};
use serde::Serialize;
use std::{
    future::Future,
    io::{self, Write},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::net::UnixStream;

/// The size of one log read, which also bounds how long one stream is served.
pub const LOG_CHUNK: u64 = 1 << 20;

/// The part of an error reply worth showing.
const ERROR_LIMIT: usize = 8192;

const EXPIRED: &str = "job logs expired by retention policy (HTTP 410)";

/// Characters a request target cannot carry as they are.
const TARGET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'<')
    .add(b'>')
    .add(b'\\')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

/// Why the client gives up on a whole request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Limit {
    /// Only the context bounds it.
    None,
    After(Duration),
}

#[derive(Clone, Debug)]
pub struct Rpc {
    client: Client<Connector, Full<Bytes>>,
    socket: Arc<PathBuf>,
    limit: Limit,
}

impl Rpc {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        let socket = Arc::new(socket.into());
        // Connections are kept for the next call: over SSH each new one costs a
        // channel and a round trip.
        let client = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(2)
            .build(Connector(socket.clone()));
        Self {
            client,
            socket,
            limit: Limit::After(CONNECT_TIMEOUT),
        }
    }

    pub fn limited(&self, limit: Duration) -> Self {
        Self {
            limit: Limit::After(limit),
            ..self.clone()
        }
    }

    pub fn unlimited(&self) -> Self {
        Self {
            limit: Limit::None,
            ..self.clone()
        }
    }

    pub fn get<T: Shaped>(&self, context: &Context, target: &str) -> Result<T> {
        block_on(self.fetch(context, Method::GET, target, None::<&()>))
    }

    /// Posts without a request body and ignores the reply's content.
    pub fn post(&self, context: &Context, target: &str) -> Result<()> {
        block_on(self.notify(context, target))
    }

    pub fn call<I: Serialize, T: Shaped>(
        &self,
        context: &Context,
        method: Method,
        target: &str,
        input: Option<&I>,
    ) -> Result<T> {
        block_on(self.fetch(context, method, target, input))
    }

    /// Posts from a task, ignoring the reply's content.
    pub async fn notify(&self, context: &Context, target: &str) -> Result<()> {
        self.exchange(context, Method::POST, target, String::new())
            .await
            .map(drop)
    }

    /// Calls from a task.
    pub async fn fetch<I: Serialize, T: Shaped>(
        &self,
        context: &Context,
        method: Method,
        target: &str,
        input: Option<&I>,
    ) -> Result<T> {
        let body = match input {
            Some(input) => json::encode(input)?,
            None => String::new(),
        };
        let data = self.exchange(context, method, target, body).await?;
        json::decode_reply(&data).map_err(Error::new)
    }

    /// Reads a whole successful reply, or the error a failed one carries.
    async fn exchange(
        &self,
        context: &Context,
        method: Method,
        target: &str,
        body: String,
    ) -> Result<Bytes> {
        let read = async |status: StatusCode, mut reply: Incoming| {
            if status.as_u16() < 300 {
                return Ok(reply.collect().await.map_err(body_error)?.to_bytes());
            }
            let mut data = Vec::new();
            while let Some(frame) = reply.frame().await {
                if let Some(chunk) = frame.map_err(body_error)?.data_ref() {
                    data.extend_from_slice(chunk);
                }
                if data.len() >= ERROR_LIMIT {
                    break;
                }
            }
            data.truncate(ERROR_LIMIT);
            let message = String::from_utf8_lossy(data.trim_ascii()).into_owned();
            Err(Error::api(status.as_u16(), message))
        };
        self.send(context, method, target, body, read).await
    }

    /// Copies one chunk of a log to a writer; reports how much was written even
    /// when the copy fails.
    pub fn log(
        &self,
        context: &Context,
        id: &str,
        stream: &str,
        offset: u64,
        out: &mut dyn Write,
    ) -> (u64, Result<()>) {
        let target = format!("/jobs/{id}/log?stream={stream}&offset={offset}");
        let mut written = 0;
        let result = block_on(self.send(
            context,
            Method::GET,
            &target,
            String::new(),
            async |status: StatusCode, mut reply: Incoming| {
                log_status(status, &format!("read {stream}"))?;
                while let Some(frame) = reply.frame().await {
                    let frame = frame.map_err(body_error)?;
                    if let Some(data) = frame.data_ref() {
                        out.write_all(data).map_err(|error| write_error(&error))?;
                        written += data.len() as u64;
                    }
                }
                Ok(())
            },
        ));
        (written, result)
    }

    /// Reads one chunk of a log from a task; what arrived before a failure is
    /// returned with it.
    pub async fn read_log(
        &self,
        context: &Context,
        id: &str,
        stream: &str,
        offset: u64,
    ) -> (Vec<u8>, Result<()>) {
        let target = format!("/jobs/{id}/log?stream={stream}&offset={offset}");
        let mut data = Vec::new();
        let read = async |status: StatusCode, mut reply: Incoming| {
            log_status(status, &format!("read {stream}"))?;
            while let Some(frame) = reply.frame().await {
                if let Some(chunk) = frame.map_err(body_error)?.data_ref() {
                    data.extend_from_slice(chunk);
                }
            }
            Ok(())
        };
        let result = self
            .send(context, Method::GET, &target, String::new(), read)
            .await;
        (data, result)
    }

    pub fn log_size(&self, context: &Context, id: &str, stream: &str) -> Result<u64> {
        let target = format!("/jobs/{id}/log?stream={stream}&offset=0");
        block_on(self.bounded(context, &Method::HEAD, &target, async {
            let reply = self.request(Method::HEAD, &target, String::new()).await?;
            log_status(reply.status(), &format!("read {stream} size"))?;
            let size = reply
                .headers()
                .get("X-Log-Size")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            size.parse()
                .map_err(|_| Error::new(format!("invalid log size {size:?}")))
        }))
    }

    pub async fn read_artifact(
        &self,
        context: &Context,
        id: &str,
        index: usize,
        offset: u64,
    ) -> Result<Bytes> {
        let target = format!("/jobs/{id}/artifact?index={index}&offset={offset}");
        self.exchange(context, Method::GET, &target, String::new())
            .await
    }

    async fn send<T, F>(
        &self,
        context: &Context,
        method: Method,
        target: &str,
        body: String,
        read: F,
    ) -> Result<T>
    where
        F: AsyncFnOnce(StatusCode, Incoming) -> Result<T>,
    {
        self.bounded(context, &method.clone(), target, async {
            let reply = self.request(method, target, body).await?;
            read(reply.status(), reply.into_body()).await
        })
        .await
    }

    /// Applies the context and this client's own limit to a whole exchange.
    async fn bounded<T>(
        &self,
        context: &Context,
        method: &Method,
        target: &str,
        exchange: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let named = |error: Error| error.context(described(method, target));
        let own = async {
            match self.limit {
                Limit::None => std::future::pending().await,
                Limit::After(limit) => tokio::time::sleep(limit).await,
            }
        };
        tokio::select! {
            biased;
            error = context.done() => Err(named(error)),
            result = exchange => result,
            () = own => Err(named(Error::of(
                Kind::DeadlineExceeded,
                "context deadline exceeded (Client.Timeout exceeded while awaiting headers)",
            ))),
        }
    }

    async fn request(
        &self,
        method: Method,
        target: &str,
        body: String,
    ) -> Result<hyper::Response<Incoming>> {
        if target.bytes().any(|b| b < b' ' || b == 0x7f) {
            return Err(Error::new(format!(
                "parse {:?}: net/url: invalid control character in URL",
                format!("http://unix{target}")
            )));
        }
        let encoded = percent_encoding::utf8_percent_encode(target, TARGET).to_string();
        let named = |error: Error| error.context(described(&method, &encoded));
        let uri = Uri::builder()
            .scheme(uri::Scheme::HTTP)
            .authority("unix")
            .path_and_query(encoded.as_str())
            .build()
            .map_err(|error| named(Error::new(error.to_string())))?;
        let request = hyper::Request::builder()
            .method(method.clone())
            .uri(uri)
            .body(Full::new(Bytes::from(body)))
            .map_err(|error| named(Error::new(error.to_string())))?;
        self.client
            .request(request)
            .await
            .map_err(|error| named(self.transport_error(&error)))
    }

    fn transport_error(&self, error: &hyper_util::client::legacy::Error) -> Error {
        let socket = self.socket.display();
        let system = sources(error).find_map(|source| source.downcast_ref::<io::Error>());
        if error.is_connect() {
            let why = system.map_or_else(|| error.to_string(), connect_reason);
            // A full backlog is the peer's, unlike a missing descriptor.
            let kind = match system {
                Some(error) if exhausted(error) => Kind::Exhausted,
                _ => Kind::Dial,
            };
            return Error::of(kind, format!("dial unix {socket}: connect: {why}"));
        }
        if let Some(system) = system {
            return Error::new(format!("read unix @->{socket}: read: {}", reason(system)));
        }
        let closed = sources(error)
            .filter_map(|source| source.downcast_ref::<hyper::Error>())
            .any(|error| error.is_incomplete_message() || error.is_canceled() || error.is_closed());
        Error::new(if closed {
            "EOF".to_owned()
        } else {
            sources(error)
                .last()
                .map_or_else(|| error.to_string(), ToString::to_string)
        })
    }
}

fn described(method: &Method, target: &str) -> String {
    let name = method.as_str();
    let (first, rest) = name.split_at(1);
    format!(
        "{first}{} {:?}",
        rest.to_ascii_lowercase(),
        format!("http://unix{target}")
    )
}

fn sources<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    std::iter::successors(Some(error), |error| error.source())
}

fn connect_reason(error: &io::Error) -> String {
    match (error.raw_os_error(), error.kind()) {
        // A path too long for a socket address never reaches the system call.
        (None, io::ErrorKind::InvalidInput) => "invalid argument".into(),
        _ => reason(error),
    }
}

fn body_error(error: hyper::Error) -> Error {
    let cut_short = sources(&error)
        .filter_map(|source| source.downcast_ref::<io::Error>())
        .any(|source| source.kind() == io::ErrorKind::UnexpectedEof);
    if cut_short {
        return Error::new("unexpected EOF");
    }
    Error::new(
        sources(&error)
            .last()
            .map_or_else(|| error.to_string(), ToString::to_string),
    )
}

fn write_error(error: &io::Error) -> Error {
    Error::system(error)
}

fn log_status(status: StatusCode, action: &str) -> Result<()> {
    match status {
        StatusCode::OK => Ok(()),
        StatusCode::GONE => Err(Error::new(EXPIRED)),
        status => Err(Error::new(format!("{action}: HTTP {}", status.as_u16()))),
    }
}

#[derive(Clone, Debug)]
struct Connector(Arc<PathBuf>);

impl tower_service::Service<Uri> for Connector {
    type Response = Stream;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Stream>> + Send>>;

    fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let socket = self.0.clone();
        Box::pin(async move {
            let path: &Path = &socket;
            let mut connecting = std::pin::pin!(UnixStream::connect(path));
            let stream = std::future::poll_fn(|context| {
                process::poll_creating(context, |context| connecting.as_mut().poll(context))
            });
            Ok(Stream(TokioIo::new(stream.await?)))
        })
    }
}

/// A connected socket the client's pool can hold.
#[derive(Debug)]
struct Stream(TokioIo<UnixStream>);

impl Connection for Stream {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

impl hyper::rt::Read for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(context, buffer)
    }
}

impl hyper::rt::Write for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(context, data)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(context)
    }
}
