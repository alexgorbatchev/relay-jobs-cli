//! A coordinator's connection to one worker, directly or through SSH.

use super::{
    config::WorkerConfig,
    diagnostic::{OMITTED, Tail},
    model::{Health, PROTOCOL, Record, Request, WORKER_TIMEOUT},
    rpc::Rpc,
    store::{Lock, Store},
    sync::sync_guard,
};
use crate::{
    context::{Context, block_on},
    error::{Error, Result},
    json::Shaped,
    process,
};
use hyper::Method;
use rustix::io::FdFlags;
use serde::Serialize;
use std::{
    ffi::{OsStr, OsString},
    os::fd::AsFd,
    path::PathBuf,
    process::Stdio,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::sync::{Mutex, oneshot, watch};

pub struct Transport {
    pub config: WorkerConfig,
    /// The availability budget of one probe.
    pub timeout: Duration,
    /// Where ssh, rsync and the programs they run are found.
    pub search: OsString,
    link: Mutex<Option<Link>>,
}

struct Link {
    rpc: Rpc,
    tunnel: Option<Tunnel>,
}

/// A running ssh process that forwards a local socket to the worker's.
struct Tunnel {
    directory: TempDir,
    kill: oneshot::Sender<()>,
    /// The diagnostics, once the process has exited and closed them.
    finished: watch::Receiver<Option<String>>,
}

impl Tunnel {
    fn master(&self) -> PathBuf {
        self.directory.path().join("ssh")
    }

    fn socket(&self) -> PathBuf {
        self.directory.path().join("api")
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
        let _ = self.finished.wait_for(Option::is_some).await;
    }
}

impl Transport {
    pub fn new(config: WorkerConfig, timeout: Option<Duration>, search: OsString) -> Self {
        Self {
            config,
            timeout: timeout.unwrap_or(WORKER_TIMEOUT),
            search,
            link: Mutex::new(None),
        }
    }

    /// Connects, or reuses a live connection. Without a deadline of its own the
    /// attempt is bounded by the availability budget.
    pub fn connect(&self, context: &Context) -> Result<Rpc> {
        let bounded = match context.deadline() {
            Some(_) => context.child(),
            None => context.timeout(self.timeout),
        };
        block_on(async {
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
        })
    }

    async fn open_tunnel(&self, context: &Context) -> Result<Link> {
        let base = ["XDG_RUNTIME_DIR", "TMPDIR"]
            .into_iter()
            .find_map(|name| std::env::var_os(name).filter(|value| !value.is_empty()))
            .unwrap_or_else(|| "/tmp".into());
        let directory = tempfile::Builder::new()
            .prefix("rj-")
            .tempdir_in(&base)
            .map_err(|error| Error::new(error.to_string()))?;
        let (kill, killed) = oneshot::channel();
        let (finish, finished) = watch::channel(None);
        let mut tunnel = Tunnel {
            directory,
            kill,
            finished,
        };
        let configuration = |error: Error| Error::api(422, format!("SSH configuration: {error}"));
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
        let mut child = command
            .spawn()
            .map_err(|error| configuration(process::start_error(&command, &error)))?;
        let mut diagnostics = child.stderr.take();
        tokio::spawn(async move {
            let mut tail = Tail::default();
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
            tokio::join!(drained, exited);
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
    pub fn health(&self, context: &Context, request: &Request) -> Result<Health> {
        self.health_within(context, request, self.timeout)
            .map_err(|(_, error)| error)
    }

    /// Probes within a budget that covers connecting and the reply. A worker
    /// that speaks another protocol still reports what it said.
    pub fn health_within(
        &self,
        context: &Context,
        request: &Request,
        budget: Duration,
    ) -> Result<Health, (Health, Error)> {
        let context = context.timeout(budget);
        let failed = |error| (Health::default(), error);
        let rpc = self.connect(&context).map_err(failed)?;
        let mut query = form_urlencoded::Serializer::new(String::new());
        for tool in &request.spec.requires {
            query.append_pair("requires", tool);
        }
        query.append_pair("source", &request.source);
        let target = format!("/health?{}", query.finish());
        let health: Health = rpc.unlimited().get(&context, &target).map_err(failed)?;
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
        self.connect(context)?.call(context, method, target, input)
    }

    /// Posts without a request body and ignores the reply's content.
    pub fn post(&self, context: &Context, target: &str) -> Result<()> {
        self.connect(context)?.post(context, target)
    }

    /// Copies the source checkout into the reserved workspace.
    pub fn sync(&self, context: &Context, record: &Record) -> Result<()> {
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
            guard = Some(sync_guard(&store, record.id())?.0);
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
            let master = block_on(async {
                let link = context.run(self.link.lock()).await?;
                let tunnel = link.as_ref().and_then(|link| link.tunnel.as_ref());
                Ok::<_, Error>(tunnel.map(Tunnel::master).unwrap_or_default())
            })?;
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
        )?;
        // A successful rsync has waited for its own processes. After a failure
        // the lock lasts as long as any of them.
        if let Some(guard) = guard {
            guard.release();
        }
        Ok(())
    }
}

/// Runs a synchronization in its own process group, which is killed when the
/// context ends. Its child keeps the guard locked even if this process dies.
pub fn run_sync(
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
    let result = block_on(async {
        let mut child = command
            .spawn()
            .map_err(|error| process::start_error(&command, &error))?;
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
    });
    result.map_err(|error| failed(error, &tail.text()))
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
        let error = run_sync(
            &context,
            OsStr::new("sh"),
            &process::arguments(["-c", script]),
            &search,
            None,
        )
        .unwrap_err();
        assert!(error.message().starts_with("sync failed: exit status 23: "));
        assert!(error.message().contains("omitted"));
        assert!(error.message().len() < super::super::diagnostic::MAX_BYTES + 200);
        run_sync(&context, OsStr::new("true"), &[], &search, None).unwrap();
        let missing = run_sync(
            &context,
            OsStr::new("/missing/relay-jobs-rsync"),
            &[],
            &search,
            None,
        );
        assert!(missing.is_err());
        let ended = Context::background();
        ended.cancel();
        assert!(run_sync(&ended, OsStr::new("true"), &[], &search, None).is_err());
        let short = context.timeout(Duration::from_millis(50));
        let killed = run_sync(
            &short,
            OsStr::new("sh"),
            &process::arguments(["-c", "sleep 30 & wait"]),
            &search,
            None,
        )
        .unwrap_err();
        assert_eq!(killed.message(), "sync failed: signal: killed: ");
    }
}
