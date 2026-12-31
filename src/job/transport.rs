//! A coordinator's connection to one worker, directly or through SSH.

use super::{
    config::WorkerConfig,
    diagnostic::{OMITTED, Tail},
    model::{CONNECT_TIMEOUT, Health, POLL_INTERVAL, PROTOCOL, Record, Request, WORKER_TIMEOUT},
    rpc::Rpc,
    store::{Lock, Store},
    sync::sync_guard,
};
use crate::{
    context::{Context, block_on, blocking},
    durable::TemporaryDirectory,
    error::{Error, Result},
    json::Shaped,
    paths, process,
};
use hyper::Method;
use rustix::io::FdFlags;
use serde::Serialize;
use std::{
    collections::{HashMap, VecDeque},
    ffi::{OsStr, OsString},
    fs::File,
    os::{fd::AsFd, unix::process::CommandExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Mutex as StdMutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, oneshot, watch};

pub struct Transport {
    pub config: WorkerConfig,
    /// The availability budget of one probe.
    pub timeout: Duration,
    /// How long one request may take, unless its caller says otherwise.
    pub request_limit: Duration,
    /// Where ssh, rsync and the programs they run are found.
    pub search: OsString,
    link: Mutex<Option<Link>>,
    occupancy: StdMutex<Occupancy>,
}

/// What waiting jobs last learned about a worker's slots.
#[derive(Default)]
struct Occupancy {
    /// Jobs waiting to use this worker since its slots filled, priority jobs
    /// first and each kind in its order of arrival.
    waiting: VecDeque<Waiter>,
    /// When this worker began to refuse each waiting priority job.
    refused: HashMap<String, Instant>,
    /// Set while the worker's latest answer was that it is full.
    full_until: Option<Instant>,
}

/// How long a refused priority job stays at the head of the line. A worker shows
/// a free slot shortly before it unlocks the finished job's workspace.
const REFUSAL_GRACE: Duration = Duration::from_secs(1);
/// How long it then leaves the free slot to the jobs behind it, which could not
/// try otherwise. Another job may use its workspace for hours.
const REFUSAL_PAUSE: Duration = Duration::from_secs(1);

struct Waiter {
    id: String,
    priority: bool,
}

impl Occupancy {
    fn is_first(&self, id: &str) -> bool {
        self.waiting.front().is_some_and(|first| first.id == id)
    }

    fn join(&mut self, id: &str, priority: bool) {
        if self.waiting.iter().any(|waiter| waiter.id == id) {
            return;
        }
        let place = if priority {
            self.waiting.partition_point(|waiter| waiter.priority)
        } else {
            self.waiting.len()
        };
        let id = id.to_owned();
        self.waiting.insert(place, Waiter { id, priority });
    }
}

/// How long a stopped tunnel may take to exit and close its diagnostics. A
/// process ssh started may keep them open for as long as it lives.
const STOP_LIMIT: Duration = Duration::from_secs(5);
const DRAIN_LIMIT: Duration = Duration::from_secs(1);

struct Link {
    rpc: Rpc,
    tunnel: Option<Tunnel>,
}

/// A running ssh process that forwards a local socket to the worker's.
struct Tunnel {
    directory: TemporaryDirectory,
    kill: oneshot::Sender<()>,
    /// The diagnostics, once the process has exited and closed them.
    finished: watch::Receiver<Option<String>>,
}

impl Tunnel {
    fn master(&self) -> PathBuf {
        paths::join(self.directory.path(), "ssh")
    }

    fn socket(&self) -> PathBuf {
        paths::join(self.directory.path(), "api")
    }

    async fn exited(&mut self) -> String {
        match self.finished.wait_for(Option::is_some).await {
            Ok(text) => text.clone().unwrap_or_default(),
            Err(_) => String::new(),
        }
    }

    /// Ends the process and removes its sockets.
    async fn stop(mut self) {
        // The process may have exited already.
        let _ = self.kill.send(());
        // Dropping the sender's side ends the wait even if its task failed.
        let ended = self.finished.wait_for(Option::is_some);
        let _ = tokio::time::timeout(STOP_LIMIT, ended).await;
        discard(self.directory).await;
    }
}

/// Drops a value whose removal touches the filesystem.
async fn discard<T: Send + 'static>(value: T) {
    blocking(move || drop(value)).await;
}

impl Transport {
    pub fn new(config: WorkerConfig, timeout: Option<Duration>, search: OsString) -> Self {
        Self {
            config,
            timeout: timeout.unwrap_or(WORKER_TIMEOUT),
            request_limit: CONNECT_TIMEOUT,
            search,
            link: Mutex::new(None),
            occupancy: StdMutex::default(),
        }
    }

    /// How long a job that already matched this worker waits for it to answer again.
    pub(super) fn grace(&self) -> Duration {
        self.timeout * 10
    }

    fn occupancy(&self) -> MutexGuard<'_, Occupancy> {
        self.occupancy
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Checks the waiting order before probing. Other workers have their own
    /// queue and can still accept a job that waits for this one.
    pub(super) fn may_probe(&self, id: &str, priority: bool) -> bool {
        let mut occupancy = self.occupancy();
        if let Some(since) = occupancy.refused.get(id) {
            let elapsed = since.elapsed();
            if elapsed >= REFUSAL_GRACE + REFUSAL_PAUSE {
                occupancy.refused.remove(id);
            } else if elapsed >= REFUSAL_GRACE {
                occupancy.waiting.retain(|waiter| waiter.id != id);
                return false;
            }
        }
        if !occupancy.waiting.is_empty() {
            occupancy.join(id, priority);
            if !occupancy.is_first(id) {
                return false;
            }
        }
        !occupancy
            .full_until
            .is_some_and(|until| Instant::now() < until)
    }

    /// Records usable health results, keeping the head's turn through the
    /// reservation so a second monitor cannot take the newly available slot.
    pub(super) fn note_occupancy(&self, id: &str, priority: bool, full: bool) {
        let mut occupancy = self.occupancy();
        if full || !occupancy.waiting.is_empty() {
            occupancy.join(id, priority);
        }
        occupancy.full_until = full.then(|| Instant::now() + POLL_INTERVAL);
    }

    pub(super) fn has_turn(&self, id: &str) -> bool {
        let occupancy = self.occupancy();
        occupancy.waiting.is_empty() || occupancy.is_first(id)
    }

    pub(super) fn leave_queue(&self, id: &str) {
        let mut occupancy = self.occupancy();
        occupancy.waiting.retain(|waiter| waiter.id != id);
        if occupancy.waiting.is_empty() {
            occupancy.full_until = None;
        }
    }

    /// Keeps a priority job in line although the worker refused it, for a while.
    pub(super) fn note_refusal(&self, id: &str) {
        let mut occupancy = self.occupancy();
        let since = *occupancy
            .refused
            .entry(id.to_owned())
            .or_insert_with(Instant::now);
        if since.elapsed() < REFUSAL_GRACE {
            occupancy.join(id, true);
        }
    }

    /// Forgets a job that no longer waits for any worker.
    pub(super) fn forget(&self, id: &str) {
        self.leave_queue(id);
        self.occupancy().refused.remove(id);
    }

    /// An unreachable worker no longer has known capacity. Let each waiter
    /// establish availability within its own probe budget.
    pub(super) fn forget_occupancy(&self) {
        *self.occupancy() = Occupancy::default();
    }

    /// Connects, or reuses a live connection. Without a deadline of its own the
    /// attempt is bounded by the availability budget.
    pub async fn connected(&self, context: &Context) -> Result<Rpc> {
        let bounded = match context.deadline() {
            Some(_) => context.child(),
            None => context.timeout(self.timeout),
        };
        let mut link = bounded.run(self.link.lock()).await?;
        if let Some(live) = link.as_mut() {
            let dead = live
                .tunnel
                .as_mut()
                .is_some_and(|tunnel| tunnel.finished.borrow().is_some());
            if !dead {
                return Ok(live.rpc.clone());
            }
            discard(link.take()).await;
        }
        let opened = if self.config.host.is_empty() {
            Link {
                rpc: Rpc::new(&self.config.socket).limited(self.request_limit),
                tunnel: None,
            }
        } else {
            self.open_tunnel(&bounded).await?
        };
        Ok(link.insert(opened).rpc.clone())
    }

    async fn open_tunnel(&self, context: &Context) -> Result<Link> {
        let base = ["XDG_RUNTIME_DIR", "TMPDIR"]
            .into_iter()
            .find_map(|name| std::env::var_os(name).filter(|value| !value.is_empty()))
            .unwrap_or_else(|| "/tmp".into());
        let directory =
            blocking(move || TemporaryDirectory::create(Path::new(&base), "rj-")).await?;
        let (kill, killed) = oneshot::channel();
        let (finish, finished) = watch::channel(None);
        let mut tunnel = Tunnel {
            directory,
            kill,
            finished,
        };
        let configuration = |error: Error| Error::api(422, format!("SSH configuration: {error}"));
        let remaining = context.deadline().map_or(self.timeout, |at| {
            at.saturating_duration_since(Instant::now())
        });
        let mut forward = OsString::from(tunnel.socket());
        forward.push(":");
        forward.push(&self.config.socket);
        let args = [
            "-M".into(),
            "-S".into(),
            tunnel.master().into(),
            "-N".into(),
            "-o".into(),
            "BatchMode=yes".into(),
            "-o".into(),
            OsString::from(format!("ConnectTimeout={}", remaining.as_secs() + 1)),
            "-o".into(),
            "ConnectionAttempts=1".into(),
            "-o".into(),
            "ServerAliveInterval=5".into(),
            "-o".into(),
            "ServerAliveCountMax=1".into(),
            "-o".into(),
            "ExitOnForwardFailure=yes".into(),
            "-L".into(),
            forward,
            self.config.host.clone().into(),
        ];
        let search = self.search.clone();
        let mut child = blocking(move || {
            let ssh = OsStr::new("ssh");
            let mut command = process::command(ssh, &search)?;
            command
                .args(args)
                .env("LC_ALL", "C")
                .stdout(Stdio::null())
                .stderr(Stdio::piped());
            process::spawn(&mut command, ssh).map_err(|error| process::start_error(ssh, &error))
        })
        .await
        .map_err(configuration)?;
        let mut diagnostics = child.diagnostics.take();
        tokio::spawn(async move {
            let mut tail = Tail::default();
            {
                let drained = async {
                    if let Some(reader) = diagnostics.as_mut() {
                        tail.drain(reader).await;
                    }
                };
                let exited = async {
                    tokio::select! {
                        _ = child.wait() => {}
                        _ = killed => {
                            // It may have exited between the request and the kill.
                            let _ = child.kill();
                            let _ = child.wait().await;
                        }
                    }
                };
                tokio::pin!(drained, exited);
                let mut complete = false;
                tokio::select! {
                    () = &mut exited => {}
                    () = &mut drained => {
                        complete = true;
                        exited.await;
                    }
                }
                if !complete {
                    let _ = tokio::time::timeout(DRAIN_LIMIT, drained).await;
                }
            }
            // Nobody waits for a connection whose transport is gone.
            let _ = finish.send(Some(tail.text()));
        });
        let socket = tunnel.socket();
        loop {
            tokio::select! {
                biased;
                text = tunnel.exited() => {
                    discard(tunnel).await;
                    return Err(ssh_failure(text.trim()));
                }
                error = context.done() => {
                    tunnel.stop().await;
                    return Err(error);
                }
                () = tokio::time::sleep(Duration::from_millis(10)) => {
                    if blocking({
                        let socket = socket.clone();
                        move || std::fs::exists(socket).unwrap_or(false)
                    })
                    .await {
                        return Ok(Link { rpc: Rpc::new(socket).limited(self.request_limit), tunnel: Some(tunnel) });
                    }
                }
            }
        }
    }

    pub fn close(&self) {
        block_on(async {
            let link = self.link.lock().await.take();
            if let Some(tunnel) = link.and_then(|link| link.tunnel) {
                tunnel.stop().await;
            }
        });
    }

    /// Probes the worker within this transport's availability budget.
    pub async fn health(&self, context: &Context, request: &Request) -> Result<Health> {
        self.health_within(context, request, self.timeout)
            .await
            .map_err(|(_, error)| error)
    }

    /// Probes within a budget that covers connecting and the reply. A worker
    /// that speaks another protocol still reports what it said.
    pub async fn health_within(
        &self,
        context: &Context,
        request: &Request,
        budget: Duration,
    ) -> Result<Health, (Health, Error)> {
        let context = context.timeout(budget);
        let failed = |error| (Health::default(), error);
        let rpc = self.connected(&context).await.map_err(failed)?;
        let target = health_target(request);
        let health: Health = rpc
            .unlimited()
            .fetch(&context, Method::GET, &target, None::<&()>)
            .await
            .map_err(failed)?;
        if health.protocol != PROTOCOL {
            let error = Error::api(422, "worker protocol mismatch");
            return Err((health, error));
        }
        Ok(health)
    }

    /// Calls from a task.
    pub async fn fetch<I: Serialize, T: Shaped>(
        &self,
        context: &Context,
        method: Method,
        target: &str,
        input: Option<&I>,
    ) -> Result<T> {
        let rpc = self.connected(context).await?;
        rpc.fetch(context, method, target, input).await
    }

    /// Posts from a task.
    pub async fn notify(&self, context: &Context, target: &str) -> Result<()> {
        self.connected(context).await?.notify(context, target).await
    }

    /// Copies the source checkout into the reserved workspace.
    pub async fn sync(&self, context: &Context, record: &Record) -> Result<()> {
        let mut args: Vec<OsString> = process::arguments([
            "-a",
            "--checksum",
            "--delete-delay",
            "--protect-args",
            "--exclude=.git/",
        ]);
        for pattern in &record.request.spec.exclude {
            args.push(format!("--exclude={pattern}").into());
        }
        let mut destination = format!("{}/", record.workspace);
        let mut guard = None;
        if self.config.host.is_empty() {
            let store = Store::new(&record.sync_state);
            let id = record.id().to_owned();
            guard = Some(blocking(move || sync_guard(&store, &id)).await?.0);
        } else {
            let remote = [
                record.sync_binary.as_str(),
                "sync",
                "serve",
                "--state",
                &record.sync_state,
                "--id",
                record.id(),
                "--",
            ]
            .map(shell_quote);
            args.push(format!("--rsync-path={}", remote.join(" ")).into());
            let master = {
                let link = context.run(self.link.lock()).await?;
                let tunnel = link.as_ref().and_then(|link| link.tunnel.as_ref());
                tunnel.map(Tunnel::master).unwrap_or_default()
            };
            args.push("-e".into());
            args.push(
                format!(
                    "ssh -o BatchMode=yes -o ConnectTimeout=2 -S {}",
                    shell_quote(&master.to_string_lossy())
                )
                .into(),
            );
            destination = format!("{}:{destination}", self.config.host);
        }
        args.push("--".into());
        args.push(format!("{}/", record.request.source).into());
        args.push(destination.into());
        run_sync(
            context,
            OsStr::new("rsync"),
            &args,
            &self.search,
            guard.as_ref(),
        )
        .await?;
        // A successful rsync has waited for its own processes. After a failure
        // the lock lasts as long as any of them.
        if let Some(guard) = guard {
            guard.release();
        }
        Ok(())
    }
}

fn health_target(request: &Request) -> String {
    let mut query = form_urlencoded::Serializer::new(String::new());
    for tool in &request.spec.requires {
        query.append_pair("requires", tool);
    }
    query.append_pair("source", &request.source);
    format!("/health?{}", query.finish())
}

/// Runs a synchronization in its own process group, which is killed when the
/// context ends. Its child keeps the guard locked even if this process dies.
pub async fn run_sync(
    context: &Context,
    program: &OsStr,
    args: &[OsString],
    search: &OsStr,
    guard: Option<&Lock>,
) -> Result<()> {
    let failed =
        |error: Error, text: &str| error.map(|why| format!("sync failed: {why}: {}", text.trim()));
    let (program, args) = (program.to_owned(), args.to_vec());
    let search = search.to_owned();
    let inherited = match guard {
        Some(guard) => Some(guard.share().map_err(|error| Error::system(&error))?),
        None => None,
    };
    context.check().map_err(|error| failed(error, ""))?;
    let started = blocking(move || {
        let mut command = process::command(&program, &search)?;
        command
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0);
        if let Some(descriptor) = inherited {
            inherit(&mut command, descriptor);
        }
        process::spawn(&mut command, &program)
            .map_err(|error| process::start_error(&program, &error))
    });
    let mut child = started.await.map_err(|error| failed(error, ""))?;
    let group = child.group();
    let mut diagnostics = child.diagnostics.take();
    let mut tail = Tail::default();
    let drained = async {
        if let Some(reader) = diagnostics.as_mut() {
            tail.drain(reader).await;
        }
    };
    let exited = async {
        match context.run(child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                if let Some(group) = group {
                    // The group may have exited already.
                    let _ =
                        rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
                }
                child.wait().await
            }
        }
    };
    let ((), status) = tokio::join!(drained, exited);
    let result = match status {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => Err(Error::exit(status)),
        Err(error) => Err(Error::system(&error)),
    };
    let text = tail.text();
    result.map_err(|error| failed(error, &text))
}

/// Lets a child inherit a held lock.
pub fn share_lock(command: &mut Command, guard: &Lock) -> Result<()> {
    let descriptor = guard.share().map_err(|error| Error::system(&error))?;
    inherit(command, descriptor);
    Ok(())
}

fn inherit(command: &mut Command, descriptor: File) {
    // SAFETY: the closure runs between fork and exec and only makes one
    // fcntl system call on a descriptor it owns, which is async-signal-safe.
    unsafe {
        command.pre_exec(move || {
            rustix::io::fcntl_setfd(descriptor.as_fd(), FdFlags::empty())?;
            Ok(())
        });
    }
}

pub fn shell_quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

/// Separates failures that another attempt may survive from those that need a
/// configuration repair, which must never lead to local fallback.
pub fn ssh_failure(message: &str) -> Error {
    if message.starts_with(OMITTED) {
        return Error::api(
            422,
            format!("SSH startup diagnostics were truncated: {message}"),
        );
    }
    let mentions = |causes: &[&str]| causes.iter().any(|cause| message.contains(cause));
    let configuration = mentions(&[
        "Permission denied",
        "Host key verification",
        "HOST IDENTIFICATION HAS CHANGED",
        "Bad configuration",
        "Could not resolve hostname",
        "Too many authentication failures",
    ]);
    let unavailable = mentions(&[
        "Connection refused",
        "Connection timed out",
        "No route to host",
        "Network is unreachable",
        "Connection reset",
        "Connection closed",
        "Broken pipe",
    ]);
    if unavailable && !configuration {
        return Error::new(format!("worker unavailable: {message}"));
    }
    Error::api(422, format!("SSH configuration: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths;

    #[test]
    fn ssh_failures_are_classified() {
        let truncated = ssh_failure(&format!("{OMITTED}Connection closed by peer"));
        assert_eq!(truncated.api_status(), Some(422));
        for (message, configuration) in [
            ("Connection refused", false),
            ("Connection timed out", false),
            ("No route to host", false),
            ("Network is unreachable", false),
            ("Connection reset by peer", false),
            ("Connection closed by peer", false),
            ("Broken pipe", false),
            (
                "Permission denied (publickey).\nConnection closed by UNKNOWN port 65535",
                true,
            ),
            ("Host key verification failed", true),
            ("Could not resolve hostname", true),
            ("unrecognized SSH failure", true),
        ] {
            let error = ssh_failure(message);
            assert_eq!(error.api_status().is_some(), configuration, "{message}");
        }
        assert_eq!(shell_quote("a'b"), "'a'\\''b'");
    }

    #[test]
    fn sync_diagnostics_are_bounded_and_drained() {
        let search = paths::search_path();
        let context = Context::background();
        let script =
            "i=0; while [ $i -lt 4000 ]; do printf 'diagnostic ' >&2; i=$((i+1)); done; exit 23";
        let error = block_on(run_sync(
            &context,
            OsStr::new("sh"),
            &process::arguments(["-c", script]),
            &search,
            None,
        ))
        .unwrap_err();
        assert!(error.message().starts_with("sync failed: exit status 23: "));
        assert!(error.message().contains("omitted"));
        assert!(error.message().len() < super::super::diagnostic::MAX_BYTES + 200);
        block_on(run_sync(&context, OsStr::new("true"), &[], &search, None)).unwrap();
        let missing = block_on(run_sync(
            &context,
            OsStr::new("/missing/relay-jobs-rsync"),
            &[],
            &search,
            None,
        ));
        assert!(missing.is_err());
        let ended = Context::background();
        ended.cancel();
        assert!(block_on(run_sync(&ended, OsStr::new("true"), &[], &search, None)).is_err());
        let short = context.timeout(Duration::from_millis(50));
        let killed = block_on(run_sync(
            &short,
            OsStr::new("sh"),
            &process::arguments(["-c", "sleep 30 & wait"]),
            &search,
            None,
        ))
        .unwrap_err();
        assert_eq!(killed.message(), "sync failed: signal: killed: ");
    }
}
