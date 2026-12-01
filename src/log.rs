//! Service diagnostics as `key=value` lines on standard error.

use crate::{cli::Stream, paths, timestamp::Timestamp};
use std::io::Write;

pub fn info(message: &str, fields: &[(&str, &str)]) {
    write("INFO", message, fields);
}

pub fn warn(message: &str, fields: &[(&str, &str)]) {
    write("WARN", message, fields);
}

pub fn error(message: &str, fields: &[(&str, &str)]) {
    write("ERROR", message, fields);
}

fn write(level: &str, message: &str, fields: &[(&str, &str)]) {
    let time = (!cli_deps::is_agent_mode()).then(Timestamp::local);
    let line = line(time, level, message, fields);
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
