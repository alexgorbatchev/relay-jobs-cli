//! Errors with the classification callers act on and the text users see.
//!
//! Messages are part of the interface: receipts persist them, and worker and
//! coordinator versions exchange them. Filesystem and process errors therefore
//! name the operation and path before the operating system's reason.

use std::{fmt, io, path::Path, process::ExitStatus};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Other,
    /// An HTTP API failure with its status code.
    Api(u16),
    NotFound,
    AlreadyExists,
    PermissionDenied,
    /// The system is out of descriptors, processes or memory. What failed did
    /// not happen and can be tried again.
    Exhausted,
    /// A nonblocking lock is held elsewhere.
    LockBusy,
    Canceled,
    DeadlineExceeded,
    /// Job output is still being collected.
    LogsPending,
    /// A socket connection was never established, so nothing was sent.
    Dial,
    /// The command line client ends with the job's own status.
    JobExit(i32),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Error {
    kind: Kind,
    message: String,
}

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self::of(Kind::Other, message)
    }

    pub fn of(kind: Kind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn api(status: u16, message: impl Into<String>) -> Self {
        Self::of(Kind::Api(status), message)
    }

    pub fn canceled() -> Self {
        Self::of(Kind::Canceled, "context canceled")
    }

    pub fn deadline_exceeded() -> Self {
        Self::of(Kind::DeadlineExceeded, "context deadline exceeded")
    }

    pub fn logs_pending() -> Self {
        Self::of(Kind::LogsPending, "job output is still being collected")
    }

    pub fn job_exit(code: i32) -> Self {
        Self::of(Kind::JobExit(code), format!("job exited {code}"))
    }

    /// An operating system error without an operation or path.
    pub fn system(error: &io::Error) -> Self {
        Self::of(kind_of(error), reason(error))
    }

    /// A failed filesystem operation: `open /path: no such file or directory`.
    pub fn path(operation: &str, path: &Path, error: &io::Error) -> Self {
        Self::of(
            kind_of(error),
            format!("{operation} {}: {}", path.display(), reason(error)),
        )
    }

    /// A failed two-path operation, such as a rename.
    pub fn link(operation: &str, from: &Path, to: &Path, error: &io::Error) -> Self {
        Self::of(
            kind_of(error),
            format!(
                "{operation} {} {}: {}",
                from.display(),
                to.display(),
                reason(error)
            ),
        )
    }

    /// An unsuccessful process exit.
    pub fn exit(status: ExitStatus) -> Self {
        Self::new(exit_text(status))
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn is(&self, kind: Kind) -> bool {
        self.kind == kind
    }

    pub fn api_status(&self) -> Option<u16> {
        match self.kind {
            Kind::Api(status) => Some(status),
            _ => None,
        }
    }

    /// Says that a failed attempt can be repeated once resources are available.
    pub fn exhausted(self) -> Self {
        Self {
            kind: Kind::Exhausted,
            ..self
        }
    }

    /// Adds context before the message. A wrapped filesystem error no longer
    /// says that the caller's own resource is missing or taken, so those kinds
    /// do not survive; API, cancellation, lock and connection kinds do.
    pub fn context(self, prefix: impl fmt::Display) -> Self {
        self.map(|message| format!("{prefix}: {message}"))
    }

    /// Rewrites the message around this error, with the same rule for its kind.
    pub fn map(self, message: impl FnOnce(&str) -> String) -> Self {
        let kind = match self.kind {
            Kind::NotFound | Kind::AlreadyExists => Kind::Other,
            kind => kind,
        };
        Self {
            kind,
            message: message(&self.message),
        }
    }

    /// Reports two failures on separate lines, keeping the first one's kind
    /// unless it has none.
    pub fn join(self, other: Self) -> Self {
        let kind = if self.kind == Kind::Other {
            other.kind
        } else {
            self.kind
        };
        Self {
            kind,
            message: format!("{}\n{}", self.message, other.message),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

/// Whether an operation failed only because a system limit was reached.
pub fn exhausted(error: &io::Error) -> bool {
    use rustix::io::Errno;
    [Errno::MFILE, Errno::NFILE, Errno::NOBUFS, Errno::NOMEM]
        .iter()
        .any(|errno| error.raw_os_error() == Some(errno.raw_os_error()))
}

fn kind_of(error: &io::Error) -> Kind {
    if exhausted(error) {
        return Kind::Exhausted;
    }
    match error.kind() {
        io::ErrorKind::NotFound => Kind::NotFound,
        io::ErrorKind::AlreadyExists => Kind::AlreadyExists,
        io::ErrorKind::PermissionDenied => Kind::PermissionDenied,
        io::ErrorKind::WouldBlock => Kind::LockBusy,
        _ => Kind::Other,
    }
}

/// The operating system's reason, without Rust's numeric suffix and in the
/// lower case the messages around it use.
pub fn reason(error: &io::Error) -> String {
    let text = error.to_string();
    let Some(code) = error.raw_os_error() else {
        return text;
    };
    let text = text
        .strip_suffix(&format!(" (os error {code})"))
        .unwrap_or(&text);
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// Describes a process exit: `exit status 1` or `signal: killed`.
pub fn exit_text(status: ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    if let Some(code) = status.code() {
        return format!("exit status {code}");
    }
    let signal = status.signal().unwrap_or_default();
    let name = match signal {
        1 => "hangup".to_owned(),
        2 => "interrupt".to_owned(),
        3 => "quit".to_owned(),
        4 => "illegal instruction".to_owned(),
        6 => "aborted".to_owned(),
        8 => "floating point exception".to_owned(),
        9 => "killed".to_owned(),
        11 => "segmentation fault".to_owned(),
        13 => "broken pipe".to_owned(),
        14 => "alarm clock".to_owned(),
        15 => "terminated".to_owned(),
        _ => format!("signal {signal}"),
    };
    let core = if status.core_dumped() {
        " (core dumped)"
    } else {
        ""
    };
    format!("signal: {name}{core}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn filesystem_errors_name_operation_path_and_reason() {
        let missing = std::fs::read("/missing/relay-jobs").unwrap_err();
        let error = Error::path("open", Path::new("/missing/relay-jobs"), &missing);
        assert_eq!(
            error.to_string(),
            "open /missing/relay-jobs: no such file or directory"
        );
        assert!(error.is(Kind::NotFound));
        let linked = Error::link("rename", Path::new("/a"), Path::new("/b"), &missing);
        assert_eq!(linked.message(), "rename /a /b: no such file or directory");
        assert_eq!(reason(&io::Error::other("custom")), "custom");
        assert!(Error::system(&io::Error::from_raw_os_error(17)).is(Kind::AlreadyExists));
        assert!(Error::system(&io::Error::from_raw_os_error(13)).is(Kind::PermissionDenied));
        let full = Error::system(&io::Error::from_raw_os_error(24)).context("open");
        assert!(full.is(Kind::Exhausted), "{full}");
        assert!(Error::new("later").exhausted().is(Kind::Exhausted));
    }

    #[test]
    fn context_keeps_only_kinds_that_still_hold() {
        assert!(
            Error::of(Kind::NotFound, "gone")
                .context("reading")
                .is(Kind::Other)
        );
        let api = Error::api(409, "busy").context("reserve worker");
        assert_eq!(api.api_status(), Some(409));
        assert_eq!(api.message(), "reserve worker: busy");
        assert_eq!(Error::new("plain").api_status(), None);
        let joined = Error::new("first").join(Error::canceled());
        assert!(joined.is(Kind::Canceled));
        assert_eq!(joined.message(), "first\ncontext canceled");
        assert!(
            Error::deadline_exceeded()
                .join(Error::new("second"))
                .is(Kind::DeadlineExceeded)
        );
    }

    #[test]
    fn exits_are_described_by_status_or_signal() {
        assert_eq!(exit_text(ExitStatus::from_raw(23 << 8)), "exit status 23");
        for (signal, text) in [
            (1, "hangup"),
            (2, "interrupt"),
            (3, "quit"),
            (4, "illegal instruction"),
            (6, "aborted"),
            (8, "floating point exception"),
            (9, "killed"),
            (11, "segmentation fault"),
            (13, "broken pipe"),
            (14, "alarm clock"),
            (15, "terminated"),
            (10, "signal 10"),
        ] {
            assert_eq!(
                exit_text(ExitStatus::from_raw(signal)),
                format!("signal: {text}")
            );
        }
        assert_eq!(
            exit_text(ExitStatus::from_raw(6 | 0x80)),
            "signal: aborted (core dumped)"
        );
        assert_eq!(
            Error::exit(ExitStatus::from_raw(1 << 8)).message(),
            "exit status 1"
        );
        assert_eq!(Error::job_exit(37).message(), "job exited 37");
    }
}
