//! Helper processes: bounded by a context, with their output captured.

use crate::{
    context::{Context, block_on},
    error::{Error, Result, exhausted},
    paths,
};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use std::{
    collections::BTreeMap,
    ffi::{CString, OsStr, OsString},
    io,
    os::unix::ffi::OsStrExt,
    path::Path,
    process::Stdio,
    sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard},
};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Keeps a descriptor that is being created from reaching a child started at
/// the same moment: some systems mark it close-on-exec only afterwards.
static DESCRIPTORS: RwLock<()> = RwLock::new(());

/// The limit on open files this process started with.
static ORIGINAL_LIMIT: OnceLock<Rlimit> = OnceLock::new();

/// Held while a descriptor is created and marked close-on-exec.
pub fn creating() -> RwLockReadGuard<'static, ()> {
    DESCRIPTORS.read().unwrap_or_else(PoisonError::into_inner)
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
    fn new(command: &std::process::Command, arg0: &OsStr) -> io::Result<Self> {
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

/// Starts a command with default signal handling and the original limit on open
/// files. A file that is not executable as it is fails to start, rather than
/// being handed to a shell.
pub fn spawn(
    command: &mut tokio::process::Command,
    arg0: &OsStr,
) -> io::Result<tokio::process::Child> {
    let image = Image::new(command.as_std(), arg0)?;
    // SAFETY: `exec` only makes async-signal-safe system calls on values
    // prepared before the fork.
    unsafe {
        command.pre_exec(move || Err(image.exec()));
    }
    let _alone = DESCRIPTORS.write().unwrap_or_else(PoisonError::into_inner);
    command.spawn()
}

/// Starts building a command that resolves its program, and every program it
/// runs itself, on the given search path.
pub fn command(program: &OsStr, search: &OsStr) -> Result<tokio::process::Command> {
    let path = paths::look_path(program, search)?;
    let mut command = tokio::process::Command::new(&path);
    command.env("PATH", search).stdin(Stdio::null());
    Ok(command)
}

/// Names the program in a failure to start it.
pub fn start_error(program: &OsStr, error: &io::Error) -> Error {
    let failure = Error::path("fork/exec", Path::new(program), error);
    if exhausted(error) || error.kind() == io::ErrorKind::WouldBlock {
        return failure.exhausted();
    }
    failure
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
    block_on(captured(context, command, program, capture))
}

async fn captured(
    context: &Context,
    mut command: tokio::process::Command,
    program: &OsStr,
    capture: Capture,
) -> Output {
    let pipe = {
        let _creating = creating();
        io::pipe()
    };
    let spawned = pipe.and_then(|(reader, writer)| {
        if capture == Capture::Combined {
            command.stderr(writer.try_clone()?);
        } else {
            command.stderr(Stdio::null());
        }
        command.stdout(writer);
        let reader = tokio::net::unix::pipe::Receiver::from_owned_fd(reader.into())?;
        Ok((reader, spawn(&mut command, program)))
    });
    let (mut reader, spawned) = match spawned {
        Ok(spawned) => spawned,
        Err(error) => return Output::failed(Error::system(&error)),
    };
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) => {
            return Output::failed(start_error(command.as_std().get_program(), &error));
        }
    };
    // The command keeps its copies of the pipe's write end until it is dropped.
    drop(command);
    let mut data = Vec::new();
    let finished = context
        .run(async {
            let (read, status) = tokio::join!(read_all(&mut reader, &mut data), child.wait());
            read.and(status)
        })
        .await;
    let status = match finished {
        Ok(status) => status,
        Err(_) => {
            // The child may have exited already; only its status matters.
            let _ = child.start_kill();
            child.wait().await
        }
    };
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
    fn files_without_an_interpreter_do_not_run() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script");
        std::fs::write(&script, "echo ran\n").unwrap();
        let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
        std::fs::set_permissions(&script, mode).unwrap();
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
        let shown = block_on(captured(
            &context,
            command,
            OsStr::new("sh"),
            Capture::Stdout,
        ));
        assert_eq!(shown.text(), "unset:x=y");
        let invalid = output(&context, "sh", &["a\0b"], &search, Capture::Stdout);
        assert!(invalid.result.is_err());
        let busy = io::Error::from_raw_os_error(libc::EAGAIN);
        assert!(start_error(OsStr::new("x"), &busy).is(crate::error::Kind::Exhausted));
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
