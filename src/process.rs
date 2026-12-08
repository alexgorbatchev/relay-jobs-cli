//! Helper processes: bounded by a context, with their output captured.

use crate::{
    context::{Context, block_on, runtime},
    error::{Error, Result},
    paths,
};
use rustix::process::{Pid, Resource, Rlimit, getrlimit, setrlimit};
#[cfg(not(target_os = "linux"))]
use std::sync::{PoisonError, RwLock, TryLockError};
use std::{
    collections::BTreeMap,
    ffi::{CString, OsStr, OsString},
    io,
    os::unix::{ffi::OsStrExt, process::CommandExt},
    path::Path,
    process::{Command, ExitStatus, Stdio},
    sync::{Arc, OnceLock},
    task::Poll,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    net::unix::pipe,
    signal::unix::{Signal, SignalKind, signal},
};

/// Keeps a descriptor that is being created from reaching a child started at
/// the same moment, on systems that mark it close-on-exec only afterwards.
#[cfg(not(target_os = "linux"))]
static DESCRIPTORS: RwLock<()> = RwLock::new(());

/// The limit on open files this process started with.
static ORIGINAL_LIMIT: OnceLock<Rlimit> = OnceLock::new();

/// Creates a descriptor. Linux marks it close-on-exec as it creates it.
#[cfg(target_os = "linux")]
pub fn creating<T>(create: impl FnOnce() -> T) -> T {
    create()
}

/// Creates a descriptor while no child is being started.
#[cfg(not(target_os = "linux"))]
pub fn creating<T>(create: impl FnOnce() -> T) -> T {
    let _creating = DESCRIPTORS.read().unwrap_or_else(PoisonError::into_inner);
    create()
}

/// Polls an operation that creates a descriptor, without ever waiting for a
/// child that is being started.
pub fn poll_creating<T>(
    context: &mut std::task::Context<'_>,
    poll: impl FnOnce(&mut std::task::Context<'_>) -> Poll<T>,
) -> Poll<T> {
    #[cfg(not(target_os = "linux"))]
    let _creating = match DESCRIPTORS.try_read() {
        Ok(creating) => creating,
        Err(TryLockError::Poisoned(creating)) => creating.into_inner(),
        Err(TryLockError::WouldBlock) => {
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
    };
    poll(context)
}

/// Raises the limit on open files as far as this process may. Programs it
/// starts get the original limit back.
pub fn raise_file_limit() {
    let original = getrlimit(Resource::Nofile);
    let maximum = original.maximum.unwrap_or(1 << 20);
    let current = original.current.unwrap_or(u64::MAX);
    let mut wanted = maximum;
    // Some systems refuse their own maximum in favor of a lower kernel limit.
    while wanted > current {
        let raised = Rlimit {
            current: Some(wanted),
            maximum: original.maximum,
        };
        if setrlimit(Resource::Nofile, raised).is_ok() {
            // Only the first call sees the limit the process started with.
            let _ = ORIGINAL_LIMIT.set(original);
            return;
        }
        wanted /= 2;
    }
}

/// Lets this process wait for its children even if its parent ignored theirs.
pub fn observe_children() -> Result<()> {
    signal_hook::flag::register(signal_hook::consts::SIGCHLD, Arc::default())
        .map(drop)
        .map_err(|error| Error::system(&error))
}

/// Everything `execve` needs, prepared before forking.
struct Image {
    path: CString,
    _strings: Vec<CString>,
    argv: Vec<*const libc::c_char>,
    envp: Vec<*const libc::c_char>,
    limit: Option<Rlimit>,
}

// SAFETY: the pointers refer to heap buffers of the strings in the same value,
// which are never changed or moved out of it.
unsafe impl Send for Image {}
// SAFETY: as above; the value is only read.
unsafe impl Sync for Image {}

impl Image {
    fn new(command: &Command, arg0: &OsStr) -> io::Result<Self> {
        let text = |value: &OsStr| {
            CString::new(value.as_bytes()).map_err(|_| io::Error::from(rustix::io::Errno::INVAL))
        };
        let mut environment: BTreeMap<OsString, OsString> = std::env::vars_os().collect();
        for (name, value) in command.get_envs() {
            match value {
                Some(value) => environment.insert(name.to_owned(), value.to_owned()),
                None => environment.remove(name),
            };
        }
        let argv = std::iter::once(arg0)
            .chain(command.get_args())
            .map(text)
            .collect::<io::Result<Vec<_>>>()?;
        let envp = environment
            .iter()
            .map(|(name, value)| {
                let mut entry = name.clone();
                entry.push("=");
                entry.push(value);
                text(&entry)
            })
            .collect::<io::Result<Vec<_>>>()?;
        let pointers = |strings: &[CString]| -> Vec<_> {
            let ends = std::iter::once(std::ptr::null());
            strings
                .iter()
                .map(|text| text.as_ptr())
                .chain(ends)
                .collect()
        };
        Ok(Self {
            path: text(command.get_program())?,
            argv: pointers(&argv),
            envp: pointers(&envp),
            _strings: argv.into_iter().chain(envp).collect(),
            limit: ORIGINAL_LIMIT.get().copied(),
        })
    }

    /// Becomes the program. Runs in a forked child, so it only makes system
    /// calls; it returns only on failure.
    fn exec(&self) -> io::Error {
        for signal in 1..32 {
            if signal != libc::SIGKILL && signal != libc::SIGSTOP {
                // SAFETY: restoring a default disposition has no preconditions
                // and is async-signal-safe.
                unsafe { libc::signal(signal, libc::SIG_DFL) };
            }
        }
        if let Some(limit) = self.limit {
            // A program with a higher limit than asked still runs.
            let _ = setrlimit(Resource::Nofile, limit);
        }
        // SAFETY: the path and both null-terminated arrays outlive the call.
        unsafe { libc::execve(self.path.as_ptr(), self.argv.as_ptr(), self.envp.as_ptr()) };
        io::Error::last_os_error()
    }
}

/// A started program. Failures to watch it are found before it starts, so an
/// error from [`spawn`] means that nothing is running.
pub struct Child {
    inner: std::process::Child,
    exits: Signal,
    /// Its standard error, when that is piped.
    pub diagnostics: Option<pipe::Receiver>,
}

impl Child {
    /// The process group the child leads, if it was started as a leader.
    pub fn group(&self) -> Option<Pid> {
        i32::try_from(self.inner.id()).ok().and_then(Pid::from_raw)
    }

    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        loop {
            if let Some(status) = self.inner.try_wait()? {
                return Ok(status);
            }
            // Signals for several children may arrive as one.
            let _ = tokio::time::timeout(EXIT_CHECK, self.exits.recv()).await;
        }
    }

    pub fn kill(&mut self) -> io::Result<()> {
        self.inner.kill()
    }
}

/// How often a child is checked should its exit go unnoticed.
const EXIT_CHECK: Duration = Duration::from_secs(1);

/// Starts a command with default signal handling and the original limit on open
/// files. A file that is not executable as it is fails to start, rather than
/// being handed to a shell. Starting blocks until the program runs.
pub fn spawn(command: &mut Command, arg0: &OsStr) -> io::Result<Child> {
    let image = Image::new(command, arg0)?;
    // SAFETY: `exec` only makes async-signal-safe system calls on values
    // prepared before the fork.
    unsafe {
        command.pre_exec(move || Err(image.exec()));
    }
    let _runtime = runtime().enter();
    let exits = signal(SignalKind::child())?;
    let started = {
        #[cfg(not(target_os = "linux"))]
        let _alone = DESCRIPTORS.write().unwrap_or_else(PoisonError::into_inner);
        command.spawn()
    };
    let mut inner = started?;
    let piped = inner.stderr.take();
    let diagnostics = match piped.map(|pipe| pipe::Receiver::from_owned_fd(pipe.into())) {
        None => None,
        Some(Ok(diagnostics)) => Some(diagnostics),
        Some(Err(error)) => {
            // It cannot be watched, so it must not run.
            let _ = inner.kill();
            let _ = inner.wait();
            return Err(error);
        }
    };
    Ok(Child {
        inner,
        exits,
        diagnostics,
    })
}

/// Starts building a command that resolves its program, and every program it
/// runs itself, on the given search path.
pub fn command(program: &OsStr, search: &OsStr) -> Result<Command> {
    let path = paths::look_path(program, search)?;
    let mut command = Command::new(&path);
    command.env("PATH", search).stdin(Stdio::null());
    Ok(command)
}

/// Names the program in a failure to start it.
pub fn start_error(program: &OsStr, error: &io::Error) -> Error {
    Error::path("fork/exec", Path::new(program), error)
}

pub struct Output {
    pub data: Vec<u8>,
    pub result: Result<()>,
}

impl Output {
    fn failed(error: Error) -> Self {
        Self {
            data: Vec::new(),
            result: Err(error),
        }
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.data).into_owned()
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Capture {
    /// Standard output only; standard error is discarded.
    Stdout,
    /// Both streams in the order they were written.
    Combined,
}

/// Runs a program until it exits. Once the context ends the program is killed,
/// and the result reports that signal.
pub fn output<S: AsRef<OsStr>>(
    context: &Context,
    program: &str,
    args: &[S],
    search: &OsStr,
    capture: Capture,
) -> Output {
    if let Err(error) = context.check() {
        return Output::failed(error);
    }
    let program = OsStr::new(program);
    let mut command = match command(program, search) {
        Ok(command) => command,
        Err(error) => return Output::failed(error),
    };
    command.args(args);
    captured(context, command, program, capture)
}

pub(crate) fn captured(
    context: &Context,
    mut command: Command,
    program: &OsStr,
    capture: Capture,
) -> Output {
    if let Err(error) = context.check() {
        return Output::failed(error);
    }
    let mut start = || -> Result<_> {
        let system = |error: io::Error| Error::system(&error);
        let (reader, writer) = creating(io::pipe).map_err(system)?;
        if capture == Capture::Combined {
            let copy = creating(|| writer.try_clone()).map_err(system)?;
            command.stderr(copy);
        } else {
            command.stderr(Stdio::null());
        }
        command.stdout(writer);
        let _runtime = runtime().enter();
        let reader = pipe::Receiver::from_owned_fd(reader.into()).map_err(system)?;
        let child = spawn(&mut command, program)
            .map_err(|error| start_error(command.get_program(), &error))?;
        Ok((reader, child))
    };
    let started = start();
    // The command keeps its copies of the pipe's write end until it is dropped.
    drop(command);
    let (mut reader, mut child) = match started {
        Ok(started) => started,
        Err(error) => return Output::failed(error),
    };
    let mut data = Vec::new();
    let status = block_on(async {
        let finished = context.run(async {
            let (read, status) = tokio::join!(read_all(&mut reader, &mut data), child.wait());
            read.and(status)
        });
        match finished.await {
            Ok(status) => status,
            Err(_) => {
                // The child may have exited already; only its status matters.
                let _ = child.kill();
                child.wait().await
            }
        }
    });
    let result = match status {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => Err(Error::exit(status)),
        Err(error) => Err(Error::system(&error)),
    };
    Output { data, result }
}

async fn read_all(reader: &mut (impl AsyncRead + Unpin), data: &mut Vec<u8>) -> io::Result<()> {
    reader.read_to_end(data).await.map(drop)
}

/// Arguments as operating system strings, for callers that mix text and paths.
pub fn arguments<I, S>(values: I) -> Vec<OsString>
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    values.into_iter().map(Into::into).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Kind;
    use std::time::{Duration, Instant};

    #[test]
    fn captures_the_requested_streams() {
        let context = Context::background();
        let search = paths::search_path();
        let script = ["-c", "printf out; printf err >&2; exit 3"];
        let both = output(&context, "sh", &script, &search, Capture::Combined);
        assert_eq!(both.text(), "outerr");
        assert_eq!(both.result.unwrap_err().message(), "exit status 3");
        let only = output(&context, "sh", &script, &search, Capture::Stdout);
        assert_eq!(only.data, b"out");
        let fine = output(&context, "true", &[""; 0], &search, Capture::Stdout);
        assert!(fine.result.is_ok());
    }

    #[test]
    fn missing_and_unrunnable_programs_are_reported() {
        let context = Context::background();
        let missing = output(
            &context,
            "relay-jobs-missing",
            &[""; 0],
            OsStr::new("/missing"),
            Capture::Stdout,
        );
        assert_eq!(
            missing.result.unwrap_err().message(),
            "exec: \"relay-jobs-missing\": executable file not found in $PATH"
        );
        let dir = tempfile::tempdir().unwrap();
        let broken = dir.path().join("broken");
        std::fs::write(&broken, "#!/missing/interpreter\n").unwrap();
        std::fs::set_permissions(&broken, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .unwrap();
        let failed = output(
            &context,
            broken.to_str().unwrap(),
            &[""; 0],
            OsStr::new(""),
            Capture::Stdout,
        );
        let error = failed.result.unwrap_err();
        assert!(error.message().starts_with("fork/exec "), "{error}");
    }

    #[test]
    fn diagnostics_are_readable_and_children_lead_their_group() {
        let search = paths::search_path();
        let mut command = command(OsStr::new("sh"), &search).unwrap();
        command
            .args(["-c", "echo problem >&2; exit 5"])
            .stderr(Stdio::piped())
            .process_group(0);
        let mut child = spawn(&mut command, OsStr::new("sh")).unwrap();
        assert!(child.group().is_some());
        let mut text = String::new();
        let status = block_on(async {
            let mut pipe = child.diagnostics.take().unwrap();
            pipe.read_to_string(&mut text).await.unwrap();
            child.wait().await.unwrap()
        });
        assert_eq!((text.as_str(), status.code()), ("problem\n", Some(5)));
    }

    #[test]
    fn files_without_an_interpreter_do_not_run() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script");
        // Another process writes it: a child this one starts meanwhile would
        // hold the file open and make it busy.
        let write = "echo 'echo ran' > \"$1\" && chmod 755 \"$1\"";
        let mut writer = Command::new("sh");
        let written = writer.args(["-c", write, "sh"]).arg(&script).status();
        assert!(written.unwrap().success());
        let name = script.to_str().unwrap();
        let context = Context::background();
        let refused = output(&context, name, &[""; 0], OsStr::new(""), Capture::Stdout);
        assert_eq!(
            refused.result.unwrap_err().message(),
            format!("fork/exec {name}: exec format error")
        );
    }

    #[test]
    fn programs_see_their_own_name_and_environment() {
        let context = Context::background();
        let search = paths::search_path();
        let script = ["-c", "printf '%s ' \"$0\" \"$@\"", "name", "a b", ""];
        let shown = output(&context, "sh", &script, &search, Capture::Stdout);
        assert_eq!(shown.text(), "name a b  ");
        let mut command = command(OsStr::new("sh"), &search).unwrap();
        command.env_remove("HOME").env("ADDED", "x=y");
        command.args(["-c", "printf '%s:%s' \"${HOME-unset}\" \"$ADDED\""]);
        let shown = captured(&context, command, OsStr::new("sh"), Capture::Stdout);
        assert_eq!(shown.text(), "unset:x=y");
        let invalid = output(&context, "sh", &["a\0b"], &search, Capture::Stdout);
        assert!(invalid.result.is_err());
    }

    #[test]
    fn an_ended_context_kills_the_program() {
        let search = paths::search_path();
        let context = Context::background().timeout(Duration::from_millis(50));
        let started = Instant::now();
        let killed = output(&context, "sleep", &["30"], &search, Capture::Combined);
        assert_eq!(killed.result.unwrap_err().message(), "signal: killed");
        assert!(started.elapsed() < Duration::from_secs(10));
        let refused = output(&context, "sleep", &["30"], &search, Capture::Combined);
        assert!(refused.result.unwrap_err().is(Kind::DeadlineExceeded));
        assert_eq!(arguments(["a", "b"]).len(), 2);
    }
}
