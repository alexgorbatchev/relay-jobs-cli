//! JSON and TOML decoding with the rules every version of the tool shares.
//!
//! Receipts, requests and configuration reject unknown fields; replies accept
//! them, so a newer peer can add some. Field names match without regard to
//! case, and `null` means the field is absent. Encoding escapes `<`, `>`, `&`
//! and the two Unicode line separators, as stored receipts always have.

use crate::{
    durable,
    error::{Error, Result},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::{fs, path::Path};

/// The field names a decoded value may have, at every level.
pub enum Shape {
    Leaf,
    Object(&'static [(&'static str, Shape)]),
    List(&'static Shape),
    Map(&'static Shape),
}

/// A type whose fields are known for strict decoding.
pub trait Shaped: DeserializeOwned {
    const SHAPE: Shape;
}

impl<T: Shaped> Shaped for Vec<T> {
    const SHAPE: Shape = Shape::List(&T::SHAPE);
}

/// Accepts any JSON reply, for callers that read none of it.
impl Shaped for Value {
    const SHAPE: Shape = Shape::Leaf;
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Unknown {
    Reject,
    Ignore,
}

fn canonical(value: Value, shape: &Shape, unknown: Unknown) -> Result<Value, String> {
    Ok(match (value, shape) {
        (Value::Object(object), Shape::Object(fields)) => {
            let mut out = Map::new();
            for (key, value) in object {
                let field = fields.iter().find(|(name, _)| *name == key).or_else(|| {
                    fields
                        .iter()
                        .find(|(name, _)| name.eq_ignore_ascii_case(&key))
                });
                match field {
                    Some((name, shape)) if !value.is_null() => {
                        out.insert((*name).to_owned(), canonical(value, shape, unknown)?);
                    }
                    Some(_) => {}
                    None if unknown == Unknown::Ignore => {}
                    None => return Err(key),
                }
            }
            Value::Object(out)
        }
        (Value::Object(object), Shape::Map(shape)) => {
            let entries = object
                .into_iter()
                .map(|(key, value)| Ok((key, canonical(value, shape, unknown)?)))
                .collect::<Result<_, String>>()?;
            Value::Object(entries)
        }
        (Value::Array(items), Shape::List(shape)) => Value::Array(
            items
                .into_iter()
                .map(|item| canonical(item, shape, unknown))
                .collect::<Result<_, _>>()?,
        ),
        (value, _) => value,
    })
}

fn typed<T: Shaped>(value: Value, unknown: Unknown) -> Result<T, String> {
    // A null value is the type's empty one, as a null field is.
    let value = match (&T::SHAPE, value) {
        (Shape::List(_), Value::Null) => Value::Array(Vec::new()),
        (Shape::Object(_), Value::Null) => Value::Object(Map::new()),
        (_, value) => value,
    };
    let value = canonical(value, &T::SHAPE, unknown)
        .map_err(|field| format!("json: unknown field {field:?}"))?;
    serde_json::from_value(value).map_err(|error| format!("json: {error}"))
}

fn syntax(error: &serde_json::Error, data: &[u8]) -> String {
    if !error.is_eof() {
        return error.to_string();
    }
    if data.iter().all(u8::is_ascii_whitespace) {
        "EOF".into()
    } else {
        "unexpected EOF".into()
    }
}

/// Decodes exactly one value and rejects fields the type does not have.
pub fn decode_strict<T: Shaped>(data: &[u8]) -> Result<T, String> {
    let mut values = serde_json::Deserializer::from_slice(data).into_iter::<Value>();
    let value = match values.next() {
        Some(Ok(value)) => value,
        Some(Err(error)) => return Err(syntax(&error, data)),
        None => return Err("EOF".into()),
    };
    let decoded = typed(value, Unknown::Reject)?;
    match values.next() {
        None => Ok(decoded),
        Some(Ok(_)) => Err("expected one JSON value".into()),
        Some(Err(error)) => Err(syntax(&error, data)),
    }
}

/// Decodes the first value of a reply, ignoring fields the type does not have.
pub fn decode_reply<T: Shaped>(data: &[u8]) -> Result<T, String> {
    let mut values = serde_json::Deserializer::from_slice(data).into_iter::<Value>();
    match values.next() {
        Some(Ok(value)) => typed(value, Unknown::Ignore),
        Some(Err(error)) => Err(syntax(&error, data)),
        None => Err("EOF".into()),
    }
}

pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let text =
        serde_json::to_string(value).map_err(|error| Error::new(format!("json: {error}")))?;
    // These characters occur only inside strings, where an escape is equivalent.
    if !text.contains(['<', '>', '&', '\u{2028}', '\u{2029}']) {
        return Ok(text);
    }
    let mut out = String::with_capacity(text.len() + 16);
    for c in text.chars() {
        match c {
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", u32::from(c)));
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

pub fn read_file<T: Shaped>(path: &Path) -> Result<T> {
    let data = fs::read(path).map_err(|error| Error::path("open", path, &error))?;
    decode_strict(&data)
        .map_err(|reason| Error::new(format!("decode {}: {reason}", path.display())))
}

pub fn write_file<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    durable::write_file(path, encode(value)?.as_bytes(), 0o600)
}

/// Reads strict TOML configuration.
pub fn read_toml<T: Shaped>(path: &Path) -> Result<T> {
    let data = fs::read(path).map_err(|error| Error::path("open", path, &error))?;
    decode_toml(&data).map_err(|reason| Error::new(format!("decode {}: {reason}", path.display())))
}

fn decode_toml<T: Shaped>(data: &[u8]) -> Result<T, String> {
    let text = std::str::from_utf8(data).map_err(|_| "toml: invalid UTF-8".to_owned())?;
    let table: toml::Table = text.parse().map_err(|error: toml::de::Error| {
        // Only the reason: the excerpt with the marked column spans lines.
        let line = error
            .span()
            .map(|span| text[..span.start].matches('\n').count() + 1);
        let place = line
            .map(|line| format!("line {line}: "))
            .unwrap_or_default();
        format!("toml: {place}{}", error.message())
    })?;
    if has_unsupported_number(&toml::Value::Table(table.clone())) {
        return Err("toml: number is not finite".into());
    }
    let value = serde_json::to_value(table).map_err(|error| format!("toml: {error}"))?;
    let value = canonical(value, &T::SHAPE, Unknown::Reject).map_err(|_| {
        "strict mode: fields in the document are missing in the target struct".to_owned()
    })?;
    serde_json::from_value(value).map_err(|error| format!("toml: {error}"))
}

/// Infinities and NaN would become null, which means an absent field.
fn has_unsupported_number(value: &toml::Value) -> bool {
    match value {
        toml::Value::Float(number) => !number.is_finite(),
        toml::Value::Array(items) => items.iter().any(has_unsupported_number),
        toml::Value::Table(table) => table.values().any(has_unsupported_number),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::collections::BTreeMap;

    #[derive(Debug, Default, Deserialize, PartialEq, Serialize)]
    #[serde(default)]
    struct Sample {
        id: String,
        list: Vec<String>,
        map: BTreeMap<String, String>,
        child: Option<Box<Sample>>,
    }

    impl Shaped for Sample {
        const SHAPE: Shape = Shape::Object(&[
            ("id", Shape::Leaf),
            ("list", Shape::List(&Shape::Leaf)),
            ("map", Shape::Map(&Shape::Leaf)),
            ("child", Shape::Object(&[("id", Shape::Leaf)])),
        ]);
    }

    #[test]
    fn decoding_is_strict_where_it_must_be() {
        let value: Sample =
            decode_strict(br#"{"ID":"a","list":["x"],"map":{"K":"v"},"child":null}"#).unwrap();
        assert_eq!(value.id, "a");
        assert_eq!(value.map["K"], "v");
        for (text, reason) in [
            (r#"{"unknown":1}"#, "json: unknown field \"unknown\""),
            (r#"{"child":{"list":[]}}"#, "json: unknown field \"list\""),
            ("{} {}", "expected one JSON value"),
            ("", "EOF"),
            ("  ", "EOF"),
            ("{\"id\":", "unexpected EOF"),
        ] {
            assert_eq!(
                decode_strict::<Sample>(text.as_bytes()).unwrap_err(),
                reason
            );
        }
        assert!(decode_strict::<Sample>(b"{} trailing").is_err());
        assert!(decode_strict::<Sample>(b"not json").is_err());
        assert!(decode_strict::<Sample>(br#"{"id":3}"#).is_err());
        let reply: Vec<Sample> =
            decode_reply(br#"[{"id":"a","new":1,"child":{"id":"b","x":2}}] more"#).unwrap();
        assert_eq!(reply[0].child.as_ref().unwrap().id, "b");
        assert!(decode_reply::<Sample>(b"invalid json").is_err());
        assert_eq!(decode_reply::<Sample>(b"").unwrap_err(), "EOF");
        assert_eq!(decode_reply::<Value>(b"[1]").unwrap()[0], 1);
        assert_eq!(decode_reply::<Vec<Sample>>(b"null").unwrap(), []);
        assert_eq!(decode_strict::<Sample>(b"null").unwrap(), Sample::default());
    }

    #[test]
    fn encoding_escapes_markup_and_line_separators() {
        assert_eq!(
            encode("<a> & \u{2028}\u{2029} é \u{8}\n").unwrap(),
            "\"\\u003ca\\u003e \\u0026 \\u2028\\u2029 é \\b\\n\""
        );
        assert_eq!(encode(&["plain"]).unwrap(), "[\"plain\"]");
    }

    #[test]
    fn toml_is_strict_and_reports_one_line() {
        let value: Sample = decode_toml(b"Id = \"a\"\n[map]\nK = \"v\"\n").unwrap();
        assert_eq!((value.id.as_str(), value.map["K"].as_str()), ("a", "v"));
        for text in [
            &b"unknown = true"[..],
            b"id = 3",
            b"id = nan",
            b"list = [inf]",
            b"id = ",
            b"{\"workers\":[]}",
            b"\xff",
        ] {
            let reason = decode_toml::<Sample>(text).unwrap_err();
            assert!(!reason.contains('\n'), "{reason}");
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        assert!(read_toml::<Sample>(&path).is_err());
        fs::write(&path, "x").unwrap();
        assert!(
            read_toml::<Sample>(&path)
                .unwrap_err()
                .message()
                .starts_with("decode ")
        );
        write_file(&path, &Sample::default()).unwrap();
        assert_eq!(read_file::<Sample>(&path).unwrap(), Sample::default());
        fs::write(&path, "broken").unwrap();
        assert!(read_file::<Sample>(&path).is_err());
    }
}
