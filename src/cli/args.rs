//! Command line grammar.
//!
//! Scripts, installed service units and other versions' workers invoke this
//! executable, so its grammar and argument errors are stable. Flags may precede
//! the command they belong to (`--state DIR worker serve`), booleans accept
//! `--flag=false`, lists accept comma-separated quoted values, and every
//! argument error is one line. The clap definitions describe the interface;
//! this module reads it with those rules.

use crate::{
    duration::Span,
    error::{Error, Result},
};
use cli_command_kit::clap::{Arg, ArgAction, Command};
use std::{
    any::TypeId,
    collections::HashMap,
    ffi::{OsStr, OsString},
    os::unix::ffi::{OsStrExt, OsStringExt},
};

pub const HELP: &str = "help";

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Bool(bool),
    Int(i64),
    Duration(Span),
    Text(OsString),
    List(Vec<String>),
}

/// A command line resolved to one command, its flags and its operands.
#[derive(Debug, Default)]
pub struct Parsed {
    /// Command names below the root.
    pub path: Vec<String>,
    pub flags: HashMap<String, Value>,
    pub operands: Vec<OsString>,
}

impl Parsed {
    /// Whether the user gave this flag.
    pub fn changed(&self, name: &str) -> bool {
        self.flags.contains_key(name)
    }

    pub fn is_set(&self, name: &str) -> bool {
        self.flags.get(name) == Some(&Value::Bool(true))
    }

    pub fn text(&self, name: &str) -> Option<&OsStr> {
        match self.flags.get(name) {
            Some(Value::Text(text)) => Some(text),
            _ => None,
        }
    }

    pub fn string(&self, name: &str) -> Option<String> {
        self.text(name)
            .map(|text| text.to_string_lossy().into_owned())
    }

    pub fn int(&self, name: &str) -> Option<i64> {
        match self.flags.get(name) {
            Some(Value::Int(number)) => Some(*number),
            _ => None,
        }
    }

    pub fn duration(&self, name: &str) -> Option<Span> {
        match self.flags.get(name) {
            Some(Value::Duration(span)) => Some(*span),
            _ => None,
        }
    }

    pub fn list(&self, name: &str) -> Vec<String> {
        match self.flags.get(name) {
            Some(Value::List(items)) => items.clone(),
            _ => Vec::new(),
        }
    }
}

/// Follows the command names among the arguments, leaving flags and operands.
/// Help topics stop at `help`, whose own subcommands are documentation only.
pub fn find<'a>(root: &'a Command, args: &[OsString]) -> (Vec<&'a Command>, Vec<OsString>) {
    let mut path = vec![root];
    let mut rest = args.to_vec();
    loop {
        let command = path[path.len() - 1];
        let next = first_operand(command, &rest)
            .and_then(|name| name.to_str())
            .and_then(|name| command.find_subcommand(name))
            .filter(|_| command.get_name() != "help");
        let Some(next) = next else {
            return (path, rest);
        };
        remove_operand(command, &mut rest, next.get_name());
        path.push(next);
    }
}

/// While commands are sought, only inherited flags are known to take a value;
/// any other flag written as two arguments is assumed to.
fn takes_next(command: &Command, argument: &[u8]) -> bool {
    if argument.contains(&b'=') {
        return false;
    }
    if let Some(name) = argument.strip_prefix(b"--") {
        let known = command
            .get_arguments()
            .filter(|arg| arg.is_global_set())
            .find(|arg| arg.get_long().is_some_and(|long| long.as_bytes() == name));
        return known.is_none_or(|arg| arg.get_action().takes_values());
    }
    argument.starts_with(b"-") && argument.len() == 2
}

fn first_operand<'a>(command: &Command, args: &'a [OsString]) -> Option<&'a OsStr> {
    let mut index = 0;
    while index < args.len() {
        let argument = args[index].as_bytes();
        index += 1;
        if argument == b"--" {
            return None;
        }
        if takes_next(command, argument) {
            if args.len() - index <= 1 {
                return None;
            }
            index += 1;
        } else if !argument.is_empty() && !argument.starts_with(b"-") {
            return Some(&args[index - 1]);
        }
    }
    None
}

fn remove_operand(command: &Command, args: &mut Vec<OsString>, name: &str) {
    let mut index = 0;
    while index < args.len() {
        let argument = args[index].as_bytes();
        if argument == b"--" {
            return;
        }
        if takes_next(command, argument) {
            index += 1;
        } else if !argument.starts_with(b"-") && argument == name.as_bytes() {
            args.remove(index);
            return;
        }
        index += 1;
    }
}

/// Reads one command's flags and operands.
pub fn parse(path: &[&Command], args: Vec<OsString>) -> Result<Parsed> {
    let command = path[path.len() - 1];
    let mut parsed = Parsed {
        path: path[1..]
            .iter()
            .map(|command| command.get_name().to_owned())
            .collect(),
        ..Parsed::default()
    };
    let mut args = args.into_iter();
    while let Some(argument) = args.next() {
        let bytes = argument.as_bytes();
        if bytes.len() < 2 || bytes[0] != b'-' {
            parsed.operands.push(argument);
        } else if bytes == b"--" {
            parsed.operands.extend(args);
            break;
        } else if bytes[1] == b'-' {
            long(command, &argument, &mut args, &mut parsed)?;
        } else {
            short(command, &argument, &mut args, &mut parsed)?;
        }
    }
    Ok(parsed)
}

type Rest = std::vec::IntoIter<OsString>;

fn long(command: &Command, argument: &OsStr, rest: &mut Rest, parsed: &mut Parsed) -> Result<()> {
    let text = &argument.as_bytes()[2..];
    if matches!(text[0], b'-' | b'=') {
        return Err(Error::new(format!(
            "bad flag syntax: {}",
            argument.to_string_lossy()
        )));
    }
    let (name, value) = match text.iter().position(|b| *b == b'=') {
        Some(at) => (
            &text[..at],
            Some(OsStr::from_bytes(&text[at + 1..]).to_owned()),
        ),
        None => (text, None),
    };
    let name = String::from_utf8_lossy(name);
    let found = command
        .get_arguments()
        .find(|arg| arg.get_long() == Some(&*name));
    let flag = match found {
        Some(flag) => flag,
        // Commands without a help flag of their own still answer it.
        None if name == HELP => {
            parsed.flags.insert(HELP.into(), Value::Bool(true));
            return Ok(());
        }
        None => return Err(Error::new(format!("unknown flag: --{name}"))),
    };
    let value = match value {
        Some(value) => value,
        None if !flag.get_action().takes_values() => "true".into(),
        None => rest
            .next()
            .ok_or_else(|| Error::new(format!("flag needs an argument: --{name}")))?,
    };
    set(flag, value, parsed)
}

/// Reads a group of one-letter flags.
fn short(command: &Command, argument: &OsStr, rest: &mut Rest, parsed: &mut Parsed) -> Result<()> {
    let mut group = &argument.as_bytes()[1..];
    while let Some((&letter, tail)) = group.split_first() {
        let shown = String::from_utf8_lossy(group);
        let found = command
            .get_arguments()
            .find(|arg| arg.get_short() == Some(char::from(letter)));
        let flag = match found {
            Some(flag) => flag,
            None if letter == b'h' => {
                parsed.flags.insert(HELP.into(), Value::Bool(true));
                group = tail;
                continue;
            }
            None => {
                return Err(Error::new(format!(
                    "unknown shorthand flag: {:?} in -{shown}",
                    char::from(letter)
                )));
            }
        };
        let value = if let Some(value) = tail.strip_prefix(b"=").filter(|value| !value.is_empty()) {
            group = &[];
            OsString::from_vec(value.to_vec())
        } else if !flag.get_action().takes_values() {
            group = tail;
            "true".into()
        } else if !tail.is_empty() {
            group = &[];
            OsString::from_vec(tail.to_vec())
        } else {
            group = &[];
            rest.next().ok_or_else(|| {
                Error::new(format!(
                    "flag needs an argument: {:?} in -{shown}",
                    char::from(letter)
                ))
            })?
        };
        set(flag, value, parsed)?;
    }
    Ok(())
}

fn set(flag: &Arg, value: OsString, parsed: &mut Parsed) -> Result<()> {
    let name = flag.get_long().unwrap_or_default();
    let text = value.to_string_lossy().into_owned();
    let invalid = |reason: String| {
        let shown = match flag.get_short() {
            Some(short) => format!("-{short}, --{name}"),
            None => format!("--{name}"),
        };
        Error::new(format!(
            "invalid argument {text:?} for {shown:?} flag: {reason}"
        ))
    };
    let kind = flag.get_value_parser().type_id();
    let value = if !flag.get_action().takes_values() {
        Value::Bool(boolean(&text).map_err(invalid)?)
    } else if kind == TypeId::of::<isize>() {
        Value::Int(integer(&text).map_err(invalid)?)
    } else if kind == TypeId::of::<std::time::Duration>() {
        Value::Duration(Span::parse(&text).map_err(invalid)?)
    } else if matches!(flag.get_action(), ArgAction::Append) {
        let mut items = parsed.list(name);
        if flag.get_value_delimiter().is_some() {
            items.extend(comma_separated(&text).map_err(invalid)?);
        } else {
            items.push(text);
        }
        Value::List(items)
    } else {
        Value::Text(value)
    };
    parsed.flags.insert(name.to_owned(), value);
    Ok(())
}

fn boolean(text: &str) -> Result<bool, String> {
    match text {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err(format!(
            "strconv.ParseBool: parsing {text:?}: invalid syntax"
        )),
    }
}

/// Reads a whole number in decimal or with a `0x`, `0o`, `0b` or `0` prefix,
/// allowing underscores between digits of a prefixed or separated number.
fn integer(text: &str) -> Result<i64, String> {
    let failed = |reason: &str| format!("strconv.ParseInt: parsing {text:?}: {reason}");
    let (negative, body) = match text.strip_prefix(['-', '+']) {
        Some(body) => (text.starts_with('-'), body),
        None => (false, text),
    };
    let lower = body.to_ascii_lowercase();
    let (radix, digits, prefixed) = if let Some(digits) = lower.strip_prefix("0x") {
        (16, digits, true)
    } else if let Some(digits) = lower.strip_prefix("0b") {
        (2, digits, true)
    } else if let Some(digits) = lower.strip_prefix("0o") {
        (8, digits, true)
    } else if lower.len() > 1 && lower.starts_with('0') {
        (8, &lower[1..], true)
    } else {
        (10, lower.as_str(), false)
    };
    let mut plain = String::new();
    let mut previous = if prefixed { '0' } else { '_' };
    for c in digits.chars() {
        if c == '_' {
            if !previous.is_ascii_alphanumeric() {
                return Err(failed("invalid syntax"));
            }
        } else if c.is_digit(radix) {
            plain.push(c);
        } else {
            return Err(failed("invalid syntax"));
        }
        previous = c;
    }
    if plain.is_empty() || previous == '_' {
        return Err(failed("invalid syntax"));
    }
    let value = i128::from_str_radix(&plain, radix).map_err(|_| failed("value out of range"))?;
    i64::try_from(if negative { -value } else { value }).map_err(|_| failed("value out of range"))
}

/// Reads one record of comma-separated values with optional quoting.
fn comma_separated(text: &str) -> Result<Vec<String>, String> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let failed = |line: usize, start: usize, column: usize, reason: &str| {
        let record = if line == start {
            String::new()
        } else {
            format!("record on line {start}; ")
        };
        format!("{record}parse error on line {line}, column {column}: {reason}")
    };
    const BARE: &str = "bare \" in non-quoted-field";
    const UNBALANCED: &str = "extraneous or missing \" in quoted-field";
    // Blank lines before the record are skipped; later lines only continue an
    // open quote.
    let mut lines = text
        .split_inclusive('\n')
        .map(|line| {
            let body = line.strip_suffix('\n').unwrap_or(line);
            (
                body.strip_suffix('\r')
                    .filter(|_| line.ends_with('\n'))
                    .unwrap_or(body),
                line.ends_with('\n'),
            )
        })
        .enumerate()
        .map(|(index, (body, ended))| (index + 1, body, ended))
        .skip_while(|(_, body, _)| body.is_empty());
    let (start, mut body, mut ended) = lines.next().ok_or("EOF")?;
    let mut line = start;
    let mut column = 1;
    let mut fields = Vec::new();
    loop {
        let Some(mut quoted) = body.strip_prefix('"') else {
            let (field, rest) = match body.split_once(',') {
                Some((field, rest)) => (field, Some(rest)),
                None => (body, None),
            };
            if let Some(at) = field.find('"') {
                return Err(failed(line, start, column + at, BARE));
            }
            fields.push(field.to_owned());
            match rest {
                Some(rest) => {
                    column += field.len() + 1;
                    body = rest;
                    continue;
                }
                None => return Ok(fields),
            }
        };
        column += 1;
        let mut field = String::new();
        loop {
            let Some((before, after)) = quoted.split_once('"') else {
                field.push_str(quoted);
                column += quoted.len();
                if ended {
                    field.push('\n');
                }
                let Some(next) = lines.next().filter(|_| ended) else {
                    // The quote never closes. The end counts as a column of the
                    // last line that had content.
                    let column = if ended { column + 1 } else { column };
                    return Err(failed(line, start, column, UNBALANCED));
                };
                (line, quoted, ended) = next;
                column = 1;
                continue;
            };
            field.push_str(before);
            column += before.len() + 1;
            if let Some(rest) = after.strip_prefix('"') {
                field.push('"');
                column += 1;
                quoted = rest;
            } else if let Some(rest) = after.strip_prefix(',') {
                column += 1;
                fields.push(field);
                body = rest;
                break;
            } else if after.is_empty() {
                fields.push(field);
                return Ok(fields);
            } else {
                return Err(failed(line, start, column - 1, UNBALANCED));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_accept_every_prefix() {
        for (text, value) in [
            ("1", 1),
            ("-2", -2),
            ("+3", 3),
            ("0x1F", 31),
            ("0b11", 3),
            ("0o17", 15),
            ("017", 15),
            ("0", 0),
            ("1_000", 1000),
            ("0x_1", 1),
            ("9223372036854775807", i64::MAX),
        ] {
            assert_eq!(integer(text), Ok(value), "{text}");
        }
        for text in ["", "x", "0x", "1_", "_1", "1__0", "0x1g", "08", "1.5", "0_"] {
            assert_eq!(
                integer(text).unwrap_err(),
                format!("strconv.ParseInt: parsing {text:?}: invalid syntax")
            );
        }
        for text in ["9223372036854775808", &"9".repeat(60)] {
            assert!(integer(text).unwrap_err().ends_with("value out of range"));
        }
    }

    #[test]
    fn booleans_accept_their_spellings() {
        for text in ["1", "t", "T", "true", "TRUE", "True"] {
            assert_eq!(boolean(text), Ok(true));
        }
        for text in ["0", "f", "F", "false", "FALSE", "False"] {
            assert_eq!(boolean(text), Ok(false));
        }
        assert_eq!(
            boolean("maybe").unwrap_err(),
            "strconv.ParseBool: parsing \"maybe\": invalid syntax"
        );
    }

    #[test]
    fn lists_are_comma_separated_records() {
        for (text, fields) in [
            ("", vec![]),
            ("a", vec!["a"]),
            ("a,b,", vec!["a", "b", ""]),
            ("a,\"b,c\"", vec!["a", "b,c"]),
            ("\"a \"\"q\"\"\",x", vec!["a \"q\"", "x"]),
            ("\"a\nb\",c", vec!["a\nb", "c"]),
            ("a\nb", vec!["a"]),
            ("\n\na\r\nb", vec!["a"]),
        ] {
            assert_eq!(comma_separated(text).unwrap(), fields, "{text:?}");
        }
        for (text, reason) in [
            (
                "a,b\"c",
                "parse error on line 1, column 4: bare \" in non-quoted-field",
            ),
            (
                "a,\"b",
                "parse error on line 1, column 5: extraneous or missing \" in quoted-field",
            ),
            (
                "\"a\"b",
                "parse error on line 1, column 3: extraneous or missing \" in quoted-field",
            ),
            (
                "\"a\nb",
                "record on line 1; parse error on line 2, column 2: extraneous or missing \" in quoted-field",
            ),
            ("\n", "EOF"),
        ] {
            assert_eq!(comma_separated(text).unwrap_err(), reason, "{text:?}");
        }
    }
}
