//! A coordinator's connection to one worker, directly or through SSH.

use super::{
    config::WorkerConfig,
    diagnostic::{OMITTED, Tail},
    model::{Health, POLL_INTERVAL, PROTOCOL, Record, Request, WORKER_TIMEOUT},
    rpc::Rpc,
    store::{Lock, Store},
    sync::sync_guard,
};
use crate::{
    context::{Context, block_on, blocking},
    durable::TemporaryDirectory,
    error::{Error, Kind, Result},
    json::Shaped,
    paths, process,
};
use hyper::Method;
use rustix::io::FdFlags;
use serde::Serialize;
use std::{
    ffi::{OsStr, OsString},
    os::fd::AsFd,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Mutex as StdMutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore, SemaphorePermit, oneshot, watch};

pub struct Transport {
    pub config: WorkerConfig,
    /// The availability budget of one probe.
    pub timeout: Duration,
    /// Where ssh, rsync and the programs they run are found.
    pub search: OsString,
    link: Mutex<Option<Link>>,
    occupancy: StdMutex<Occupancy>,
    probes: Semaphore,
}

/// What waiting jobs last learned about a worker's slots.
#[derive(Default)]
struct Occupancy {
    full_until: Option<Instant>,
    probing: bool,
}

/// The worker had no free slot a moment ago.
#[derive(Debug)]
pub struct Full;

/// A waiting job's turn to ask a worker that was last found full.
pub struct Probe<'a>(&'a Transport);

impl Drop for Probe<'_> {
    fn drop(&mut self) {
        self.0.occupancy().probing = false;
    }
}

/// How long a stopped tunnel may take to exit and close its diagnostics. A
/// process ssh started may keep them open for as long as it lives.
const STOP_LIMIT: Duration = Duration::from_secs(5);
const DRAIN_LIMIT: Duration = Duration::from_secs(1);

/// Simultaneous availability probes of one worker.
const MAX_PROBES: usize = 64;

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

    async fn stop(mut self) {
        // The process may have exited already.
        let _ = self.kill.send(());
        // Dropping the sender's side ends the wait even if its task failed.
        let ended = self.finished.wait_for(Option::is_some);
        let _ = tokio::time::timeout(STOP_LIMIT, ended).await;
    }
}

impl Transport {
    pub fn new(config: WorkerConfig, timeout: Option<Duration>, search: OsString) -> Self {
        Self {
            config,
            timeout: timeout.unwrap_or(WORKER_TIMEOUT),
            search,
            link: Mutex::new(None),
            occupancy: StdMutex::default(),
            probes: Semaphore::new(MAX_PROBES),
        }
    }

    fn occupancy(&self) -> MutexGuard<'_, Occupancy> {
        self.occupancy
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Records whether the worker had no free slot.
    pub fn note_occupancy(&self, full: bool) {
        self.occupancy().full_until = full.then(|| Instant::now() + POLL_INTERVAL);
    }

    /// Whether a waiting job may ask for a slot. Once the worker was found full,
    /// one job asks per polling interval on behalf of all of them.
    pub fn may_ask(&self) -> Result<Option<Probe<'_>>, Full> {
        let mut occupancy = self.occupancy();
        let Some(until) = occupancy.full_until else {
            return Ok(None);
        };
        if occupancy.probing || Instant::now() < until {
            return Err(Full);
        }
        occupancy.probing = true;
        Ok(Some(Probe(self)))
    }

    /// Waits for a turn to probe, before any availability budget starts.
    pub async fn probe_turn(&self) -> Option<SemaphorePermit<'_>> {
        // The semaphore is never closed.
        self.probes.acquire().await.ok()
    }

    /// Connects, or reuses a live connection. Without a deadline of its own the
    /// attempt is bounded by the availability budget.
    pub fn connect(&self, context: &Context) -> Result<Rpc> {
        block_on(self.connected(context))
    }

    /// Connects from a task.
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
            *link = None;
        }
        let opened = if self.config.host.is_empty() {
            Link {
                rpc: Rpc::new(&self.config.socket),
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
        let directory = TemporaryDirectory::create(Path::new(&base), "rj-")?;
        let (kill, killed) = oneshot::channel();
        let (finish, finished) = watch::channel(None);
        let mut tunnel = Tunnel {
            directory,
            kill,
            finished,
        };
        let configuration = |error: Error| match error.kind() {
            Kind::Exhausted => error,
            _ => Error::api(422, format!("SSH configuration: {error}")),
        };
        let mut command =
            process::command(OsStr::new("ssh"), &self.search).map_err(configuration)?;
        let remaining = context.deadline().map_or(self.timeout, |at| {
            at.saturating_duration_since(Instant::now())
        });
        let mut forward = OsString::from(tunnel.socket());
        forward.push(":");
        forward.push(&self.config.socket);
        command
            .arg("-M")
            .arg("-S")
            .arg(tunnel.master())
            .args(["-N", "-o", "BatchMode=yes", "-o"])
            .arg(format!("ConnectTimeout={}", remaining.as_secs() + 1))
            .args(["-o", "ConnectionAttempts=1"])
            .args(["-o", "ServerAliveInterval=5"])
            .args(["-o", "ServerAliveCountMax=1"])
            .args(["-o", "ExitOnForwardFailure=yes"])
            .arg("-L")
            .arg(forward)
            .arg(&self.config.host)
            .env("LC_ALL", "C")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let ssh = OsStr::new("ssh");
        let mut child = process::spawn(&mut command, ssh)
            .map_err(|error| configuration(process::start_error(ssh, &error)))?;
        let mut diagnostics = child.stderr.take();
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
                            let _ = child.start_kill();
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
                text = tunnel.exited() => return Err(ssh_failure(text.trim())),
                error = context.done() => {
                    tunnel.stop().await;
                    return Err(error);
                }
                () = tokio::time::sleep(Duration::from_millis(10)) => {
                    if std::fs::exists(&socket).unwrap_or(false) {
                        return Ok(Link { rpc: Rpc::new(socket), tunnel: Some(tunnel) });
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

    pub fn call<I: Serialize, T: Shaped>(
        &self,
        context: &Context,
        method: Method,
        target: &str,
        input: Option<&I>,
    ) -> Result<T> {
        block_on(self.fetch(context, method, target, input))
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

    /// Posts without a request body and ignores the reply's content.
    pub fn post(&self, context: &Context, target: &str) -> Result<()> {
        block_on(self.notify(context, target))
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

/// How rsync reports that the system refused it a process or descriptor.
const PRESSURE: [&str; 3] = [
    "Resource temporarily unavailable",
    "Cannot allocate memory",
    "Too many open files",
];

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
    let start = || -> Result<_> {
        let mut command = process::command(program, search)?;
        command
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0);
        if let Some(guard) = guard {
            share_lock(&mut command, guard)?;
        }
        context.check()?;
        Ok(command)
    };
    let mut command = start().map_err(|error| failed(error, ""))?;
    let mut tail = Tail::default();
    let result = async {
        let mut child = process::spawn(&mut command, program)
            .map_err(|error| process::start_error(program, &error))?;
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(rustix::process::Pid::from_raw);
        let mut diagnostics = child.stderr.take();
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
                        let _ = rustix::process::kill_process_group(
                            group,
                            rustix::process::Signal::KILL,
                        );
                    }
                    child.wait().await
                }
            }
        };
        let ((), status) = tokio::join!(drained, exited);
        match status {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(Error::exit(status)),
            Err(error) => Err(Error::system(&error)),
        }
    }
    .await;
    let text = tail.text();
    result.map_err(|error| {
        let error = failed(error, &text);
        if PRESSURE.iter().any(|sign| text.contains(sign)) {
            return error.exhausted();
        }
        error
    })
}

/// Lets a child inherit a held lock.
pub fn share_lock(command: &mut tokio::process::Command, guard: &Lock) -> Result<()> {
    let descriptor = guard.share().map_err(|error| Error::system(&error))?;
    // SAFETY: the closure runs between fork and exec and only makes one
    // fcntl system call on a descriptor it owns, which is async-signal-safe.
    unsafe {
        command.pre_exec(move || {
            rustix::io::fcntl_setfd(descriptor.as_fd(), FdFlags::empty())?;
            Ok(())
        });
    }
    Ok(())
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
        let refused = block_on(run_sync(
            &context,
            OsStr::new("sh"),
            &process::arguments([
                "-c",
                "echo 'rsync: fork: Resource temporarily unavailable (11)' >&2; exit 14",
            ]),
            &search,
            None,
        ))
        .unwrap_err();
        assert!(refused.is(Kind::Exhausted), "{refused}");
    }
}
