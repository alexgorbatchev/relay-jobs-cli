//! Helper processes: bounded by a context, with their output captured.

use crate::{
    context::{Context, block_on},
    error::{Error, Result},
    paths,
};
use std::{
    ffi::{OsStr, OsString},
    process::Stdio,
};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Starts building a command that resolves its program, and every program it
/// runs itself, on the given search path.
pub fn command(program: &OsStr, search: &OsStr) -> Result<tokio::process::Command> {
    let path = paths::look_path(program, search)?;
    let mut command = tokio::process::Command::new(&path);
    command
        .arg0(program)
        .env("PATH", search)
        .stdin(Stdio::null());
    Ok(command)
}

/// Names the program in a failure to start it.
pub fn start_error(command: &tokio::process::Command, error: &std::io::Error) -> Error {
    Error::path(
        "fork/exec",
        std::path::Path::new(command.as_std().get_program()),
        error,
    )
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
    let mut command = match command(OsStr::new(program), search) {
        Ok(command) => command,
        Err(error) => return Output::failed(error),
    };
    command.args(args);
    block_on(captured(context, command, capture))
}

async fn captured(
    context: &Context,
    mut command: tokio::process::Command,
    capture: Capture,
) -> Output {
    let spawned = std::io::pipe().and_then(|(reader, writer)| {
        if capture == Capture::Combined {
            command.stderr(writer.try_clone()?);
        } else {
            command.stderr(Stdio::null());
        }
        command.stdout(writer);
        let reader = tokio::net::unix::pipe::Receiver::from_owned_fd(reader.into())?;
        Ok((reader, command.spawn()))
    });
    let (mut reader, spawned) = match spawned {
        Ok(spawned) => spawned,
        Err(error) => return Output::failed(Error::system(&error)),
    };
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) => return Output::failed(start_error(&command, &error)),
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

async fn read_all(
    reader: &mut (impl AsyncRead + Unpin),
    data: &mut Vec<u8>,
) -> std::io::Result<()> {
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
