//! Service diagnostics as `key=value` lines on standard error.

use crate::{
    cli::Stream,
    error::{Error, Result},
    paths,
    timestamp::Timestamp,
};
use std::{
    io::Write,
    sync::{
        OnceLock,
        mpsc::{SyncSender, sync_channel},
    },
    time::Duration,
};

pub fn info(message: &str, fields: &[(&str, &str)]) {
    write("INFO", message, fields);
}

pub fn warn(message: &str, fields: &[(&str, &str)]) {
    write("WARN", message, fields);
}

pub fn error(message: &str, fields: &[(&str, &str)]) {
    write("ERROR", message, fields);
}

/// Lines a stuck reader may hold back before further ones are dropped.
const BACKLOG: usize = 1024;

static WRITER: OnceLock<SyncSender<Entry>> = OnceLock::new();

enum Entry {
    Line(String),
    Flush(SyncSender<()>),
}

/// Writes lines on a thread of their own from now on, so a service never waits
/// for the reader of its diagnostics.
pub fn start_writer() -> Result<()> {
    let (sender, lines) = sync_channel(BACKLOG);
    std::thread::Builder::new()
        .spawn(move || {
            for entry in lines {
                match entry {
                    Entry::Line(line) => print(&line),
                    // A caller that stopped waiting needs no answer.
                    Entry::Flush(done) => drop(done.try_send(())),
                }
            }
        })
        .map_err(|error| Error::system(&error).context("start threads"))?;
    // Only a service starts it, and only once.
    let _ = WRITER.set(sender);
    Ok(())
}

/// Waits a moment for lines that are still to be written.
pub fn flush() {
    if let Some(writer) = WRITER.get() {
        let (done, flushed) = sync_channel(1);
        if writer.try_send(Entry::Flush(done)).is_ok() {
            let _ = flushed.recv_timeout(FLUSH_LIMIT);
        }
    }
}

const FLUSH_LIMIT: Duration = Duration::from_secs(1);

fn write(level: &str, message: &str, fields: &[(&str, &str)]) {
    let time = (!cli_deps::is_agent_mode()).then(Timestamp::local);
    let line = line(time, level, message, fields);
    match WRITER.get() {
        // A full backlog means that nobody reads.
        Some(writer) => drop(writer.try_send(Entry::Line(line))),
        None => print(&line),
    }
}

fn print(line: &str) {
    // Diagnostics have nowhere else to go when standard error is closed.
    let _ = Stream::errors().write_all(line.as_bytes());
}

fn line(time: Option<Timestamp>, level: &str, message: &str, fields: &[(&str, &str)]) -> String {
    let mut parts = Vec::new();
    if let Some(time) = time {
        parts.push(format!("time={}", time.millis()));
    }
    parts.push(format!("level={level}"));
    for (key, value) in [("msg", message)].iter().chain(fields) {
        parts.push(format!("{key}={}", quoted(&paths::display(value))));
    }
    parts.join(" ") + "\n"
}

fn quoted(text: &str) -> String {
    let plain = |c: char| {
        c != ' ' && c != '=' && c != '"' && !c.is_control() && !c.is_whitespace() && c != '\u{fffd}'
    };
    if !text.is_empty() && text.chars().all(plain) {
        return text.to_owned();
    }
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_ascii_control() => out.push_str(&format!("\\x{:02x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_quote_values_and_fold_home() {
        let home = paths::home().unwrap();
        let path = format!("open {}", home.join("record").display());
        let time = Timestamp::parse("2026-11-30T16:43:44.5Z").unwrap();
        assert_eq!(
            line(
                Some(time),
                "ERROR",
                "retention cleanup",
                &[("error", &path)]
            ),
            "time=2026-11-30T16:43:44.500Z level=ERROR msg=\"retention cleanup\" error=\"open ~/record\"\n"
        );
        assert_eq!(
            line(
                None,
                "INFO",
                "done",
                &[("logs", "2"), ("empty", ""), ("text", "a\"b\\\n\r\t\u{1}é")]
            ),
            "level=INFO msg=done logs=2 empty=\"\" text=\"a\\\"b\\\\\\n\\r\\t\\x01é\"\n"
        );
    }
}
