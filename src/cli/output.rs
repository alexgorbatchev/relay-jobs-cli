//! Results and diagnostics on the standard streams.

use super::table;
use crate::{
    duration::Span,
    error::{Error, Result},
    job::model::{PROTOCOL, Record, Summary, Timings, WorkerReceipt},
    json, paths,
    timestamp::Timestamp,
};
use rustix::{
    event::{PollFd, PollFlags},
    io::Errno,
    stdio,
};
use serde::Serialize;
use std::io::{self, Write};

/// A standard stream that remembers its first failure, so a command whose
/// output was lost never reports success.
pub struct Stream {
    name: &'static str,
    target: Target,
    error: Option<Error>,
}

#[derive(Clone, Copy)]
enum Target {
    Output,
    Errors,
}

impl Target {
    /// Waits until a full pipe or terminal takes more, or reports an error the
    /// next write will see.
    fn await_space(self) {
        let stream = match self {
            Self::Output => stdio::stdout(),
            Self::Errors => stdio::stderr(),
        };
        let mut polled = [PollFd::new(&stream, PollFlags::OUT)];
        let _ = rustix::event::poll(&mut polled, None);
    }
}

impl Stream {
    pub fn output() -> Self {
        Self::new("/dev/stdout", Target::Output)
    }

    pub fn errors() -> Self {
        Self::new("/dev/stderr", Target::Errors)
    }

    fn new(name: &'static str, target: Target) -> Self {
        Self {
            name,
            target,
            error: None,
        }
    }

    pub fn failure(&self) -> Option<&Error> {
        self.error.as_ref()
    }

    pub fn print(&mut self, text: &str) -> Result<()> {
        self.write_all(text.as_bytes())
            .map_err(|error| self.describe(&error))
    }

    pub fn describe(&self, error: &io::Error) -> Error {
        Error::new(format!(
            "write {}: {}",
            self.name,
            crate::error::reason(error)
        ))
    }
}

impl Write for Stream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = match self.target {
            Target::Output => rustix::io::write(stdio::stdout(), data),
            Target::Errors => rustix::io::write(stdio::stderr(), data),
        };
        match written {
            Ok(count) => Ok(count),
            Err(Errno::INTR) => Err(Errno::INTR.into()),
            // Nonblocking streams are shared with whoever opened them, so wait
            // here rather than change their mode.
            Err(Errno::AGAIN) => {
                self.target.await_space();
                Err(Errno::INTR.into())
            }
            Err(Errno::PIPE) => {
                // A reader that went away ends the command the way it ends any
                // other: by the signal, without a diagnostic.
                stop_on_closed_pipe();
                Err(Errno::PIPE.into())
            }
            Err(error) => {
                let error = io::Error::from(error);
                if self.error.is_none() {
                    self.error = Some(self.describe(&error));
                }
                Err(error)
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn stop_on_closed_pipe() {
    // Failing to restore the default leaves the write error to be reported.
    let _ = signal_hook::low_level::emulate_default_handler(signal_hook::consts::SIGPIPE);
}

#[derive(Debug, Serialize)]
pub struct JobReceipt {
    pub id: String,
    pub state: String,
    pub worker: String,
    pub duration: String,
    #[serde(flatten)]
    pub timings: Timings,
    pub exit_code: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub logs_expired: bool,
}

impl JobReceipt {
    /// Duration runs from submission to the terminal update, or to `now` while
    /// the job is active.
    pub fn new(record: &Summary, now: Timestamp) -> Self {
        let end = if record.terminal() {
            record.updated
        } else {
            now
        };
        let elapsed = if !record.created.is_zero() && end > record.created {
            end.since(record.created)
        } else {
            Span::ZERO
        };
        Self {
            id: record.id.clone(),
            state: record.state.clone(),
            worker: record.worker.clone(),
            duration: elapsed.round_to_millis().to_string(),
            timings: record.timings,
            exit_code: record.exit_code,
            error: paths::display(&record.error),
            logs_expired: record.logs_expired,
        }
    }

    pub fn human(&self) -> String {
        let worker = if self.worker.is_empty() {
            "unassigned"
        } else {
            &self.worker
        };
        let mut text = format!(
            "Job: {}\nState: {}\nWorker: {worker}\nDuration: {}\n",
            self.id, self.state, self.duration
        );
        for (label, measured) in [
            ("Queue", self.timings.queue_ms),
            ("Source sync", self.timings.sync_ms),
            ("Execution", self.timings.execution_ms),
        ] {
            if let Some(ms) = measured {
                let span = Span::from(std::time::Duration::from_millis(ms));
                text.push_str(&format!("{label}: {span}\n"));
            }
        }
        if self.exit_code == -1 {
            text.push_str("Exit code: pending\n");
        } else {
            text.push_str(&format!("Exit code: {}\n", self.exit_code));
        }
        if self.logs_expired {
            text.push_str("Logs: expired\n");
        }
        if !self.error.is_empty() {
            text.push_str(&format!("Error: {}\n", self.error));
        }
        text
    }
}

pub(super) fn print_json<T: Serialize + ?Sized>(out: &mut Stream, value: &T) -> Result<()> {
    out.print(&(json::encode(value)? + "\n"))
}

pub fn print_receipt(out: &mut Stream, record: &Record) -> Result<()> {
    let receipt = JobReceipt::new(&record.clone().into(), Timestamp::utc());
    if cli_deps::is_agent_mode() {
        return print_json(out, &receipt);
    }
    out.print(&receipt.human())
}

pub fn print_receipts(out: &mut Stream, records: &[Summary]) -> Result<()> {
    let now = Timestamp::utc();
    let receipts: Vec<_> = records
        .iter()
        .map(|record| JobReceipt::new(record, now))
        .collect();
    if cli_deps::is_agent_mode() {
        return print_json(out, &receipts);
    }
    if receipts.is_empty() {
        return out.print("No jobs.\n");
    }
    for (index, receipt) in receipts.iter().enumerate() {
        let separator = if index > 0 { "\n" } else { "" };
        out.print(&format!("{separator}{}", receipt.human()))?;
    }
    Ok(())
}

pub fn print_workers(out: &mut Stream, workers: Vec<WorkerReceipt>) -> Result<()> {
    let workers: Vec<_> = workers
        .into_iter()
        .map(|mut worker| {
            worker.error = paths::display(&worker.error);
            for tool in &mut worker.health.missing {
                *tool = paths::display(tool);
            }
            worker
        })
        .collect();
    if cli_deps::is_agent_mode() {
        return print_json(out, &workers);
    }
    if workers.is_empty() {
        return out.print("No workers configured.\n");
    }
    out.print(&worker_table(&workers))
}

const UNKNOWN: &str = "—";

pub fn worker_table(workers: &[WorkerReceipt]) -> String {
    let rows = workers.iter().map(|worker| {
        let health = &worker.health;
        let protocol = match health.protocol {
            0 => UNKNOWN.to_owned(),
            protocol => protocol.to_string(),
        };
        let (slots, missing) = if worker.error.is_empty() && health.protocol == PROTOCOL {
            (
                format!("{}/{}", health.busy, health.slots),
                health.missing.join(", "),
            )
        } else {
            (UNKNOWN.to_owned(), UNKNOWN.to_owned())
        };
        let mut status = worker_status(worker).to_owned();
        if !worker.error.is_empty() {
            status.push_str(&format!(": {}", worker.error));
        }
        [
            worker.name.clone(),
            protocol,
            slots,
            // Listing has no source checkout, so workspace warmth is not assessed.
            UNKNOWN.to_owned(),
            missing,
            status,
        ]
    });
    table::render(
        [
            table::Column::limited("WORKER", 24, table::Wrap::Hard),
            table::Column::new("PROTOCOL"),
            table::Column::new("SLOTS"),
            table::Column::new("WARM"),
            table::Column::limited("MISSING TOOLS", 24, table::Wrap::Soft),
            table::Column::limited("STATUS", 48, table::Wrap::Soft),
        ],
        rows,
    )
}

fn worker_status(worker: &WorkerReceipt) -> &'static str {
    let health = &worker.health;
    if health.protocol != 0 && health.protocol != PROTOCOL {
        "incompatible"
    } else if !worker.error.is_empty() {
        "unreachable"
    } else if health.protocol == 0 || health.slots < 1 || !health.missing.is_empty() {
        "unavailable"
    } else if health.busy > 0 {
        "working"
    } else {
        "ready"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::model::Health;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn durations_follow_the_receipt() {
        let now = Timestamp::utc();
        let at = |seconds| now.plus(Span::from_secs(seconds));
        for (state, created, updated, want) in [
            ("running", at(-3), at(-1), "3s"),
            ("succeeded", at(-3), at(-1), "2s"),
            ("running", Timestamp::default(), now, "0s"),
            ("running", at(1), now, "0s"),
        ] {
            let record = Record {
                state: state.into(),
                created,
                updated,
                ..Record::default()
            };
            assert_eq!(JobReceipt::new(&record.clone().into(), now).duration, want);
        }
    }

    #[test]
    fn statuses_describe_health() {
        let health = |protocol, slots, busy| Health {
            protocol,
            slots,
            busy,
            ..Health::default()
        };
        let missing = Health {
            missing: vec!["rsync".into()],
            ..health(PROTOCOL, 2, 0)
        };
        for (health, error, want) in [
            (health(PROTOCOL, 2, 0), "", "ready"),
            (health(PROTOCOL, 2, 1), "", "working"),
            (health(PROTOCOL, 2, 2), "", "working"),
            (
                Health::default(),
                "context deadline exceeded",
                "unreachable",
            ),
            (
                health(PROTOCOL + 1, 2, 0),
                "worker protocol mismatch",
                "incompatible",
            ),
            (health(PROTOCOL, 0, 0), "", "unavailable"),
            (missing, "", "unavailable"),
            (Health::default(), "", "unavailable"),
        ] {
            let worker = WorkerReceipt {
                name: "w".into(),
                health,
                error: error.into(),
            };
            assert_eq!(worker_status(&worker), want);
        }
    }

    #[test]
    fn worker_tables_align_and_keep_wrapped_text() {
        let mut workers = vec![
            WorkerReceipt {
                name: "linux".into(),
                health: Health {
                    protocol: PROTOCOL,
                    slots: 2,
                    busy: 1,
                    warm: true,
                    missing: vec!["go".into(), "rsync".into()],
                    ..Health::default()
                },
                error: String::new(),
            },
            WorkerReceipt {
                name: "macos".into(),
                error: "context deadline exceeded".into(),
                ..WorkerReceipt::default()
            },
        ];
        let text = worker_table(&workers);
        assert_eq!(
            text,
            "┌────────┬──────────┬───────┬──────┬───────────────┬────────────────────────────────────────┐\n\
             │ WORKER │ PROTOCOL │ SLOTS │ WARM │ MISSING TOOLS │ STATUS                                 │\n\
             ├────────┼──────────┼───────┼──────┼───────────────┼────────────────────────────────────────┤\n\
             │ linux  │ 3        │ 1/2   │ —    │ go, rsync     │ unavailable                            │\n\
             │ macos  │ —        │ —     │ —    │ —             │ unreachable: context deadline exceeded │\n\
             └────────┴──────────┴───────┴──────┴───────────────┴────────────────────────────────────────┘\n"
        );
        workers[1].error = "connection ".repeat(12) + "retry later";
        let text = worker_table(&workers);
        assert_eq!(text.matches("connection").count(), 12);
        assert!(text.contains("retry later"));
        let widths: std::collections::HashSet<_> =
            text.lines().map(UnicodeWidthStr::width).collect();
        assert_eq!(widths.len(), 1, "{text}");
    }
}
