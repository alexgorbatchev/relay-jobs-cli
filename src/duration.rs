//! Duration strings such as `1h30m`, as configuration, flags and receipts use.
//!
//! The syntax allows signs, fractions and the units `ns`, `us`, `ms`, `s`, `m`
//! and `h`; there is no day unit. Values are signed nanoseconds, so a negative
//! setting is a valid duration that validation can reject by name.

use std::{fmt, time::Duration};

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct Span(i64);

const MICROSECOND: i64 = 1_000;
const MILLISECOND: i64 = 1_000 * MICROSECOND;
const SECOND: i64 = 1_000 * MILLISECOND;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

impl Span {
    pub const ZERO: Self = Self(0);

    pub const fn from_nanos(nanos: i64) -> Self {
        Self(nanos)
    }

    pub const fn from_millis(millis: i64) -> Self {
        Self(millis * MILLISECOND)
    }

    pub const fn from_secs(secs: i64) -> Self {
        Self(secs * SECOND)
    }

    pub const fn from_hours(hours: i64) -> Self {
        Self(hours * HOUR)
    }

    pub const fn nanos(self) -> i64 {
        self.0
    }

    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    pub const fn is_negative(self) -> bool {
        self.0 < 0
    }

    /// The elapsed time, with negative values clamped to zero.
    pub fn to_std(self) -> Duration {
        Duration::from_nanos(u64::try_from(self.0).unwrap_or(0))
    }

    /// The nearest millisecond, halves away from zero.
    pub fn round_to_millis(self) -> Self {
        let remainder = self.0 % MILLISECOND;
        let truncated = self.0 - remainder;
        Self(if remainder.abs() * 2 < MILLISECOND {
            truncated
        } else {
            truncated.saturating_add(MILLISECOND * remainder.signum())
        })
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let invalid = || format!("time: invalid duration {}", quote(text));
        let (negative, mut rest) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        if rest == "0" {
            return Ok(Self::ZERO);
        }
        if rest.is_empty() {
            return Err(invalid());
        }
        let limit = 1_u64 << 63;
        let mut total: u64 = 0;
        while !rest.is_empty() {
            let (whole, after) = leading_integer(rest).ok_or_else(invalid)?;
            let had_whole = after.len() != rest.len();
            rest = after;
            let mut fraction = (0_u64, 1_f64);
            let mut had_fraction = false;
            if let Some(after) = rest.strip_prefix('.') {
                let (value, scale, tail) = leading_fraction(after);
                had_fraction = tail.len() != after.len();
                fraction = (value, scale);
                rest = tail;
            }
            if !had_whole && !had_fraction {
                return Err(invalid());
            }
            let unit_length = rest
                .find(|c: char| c == '.' || c.is_ascii_digit())
                .unwrap_or(rest.len());
            if unit_length == 0 {
                return Err(format!("time: missing unit in duration {}", quote(text)));
            }
            let (unit, after) = rest.split_at(unit_length);
            rest = after;
            let scale = match unit {
                "ns" => 1,
                "us" | "µs" | "μs" => MICROSECOND,
                "ms" => MILLISECOND,
                "s" => SECOND,
                "m" => MINUTE,
                "h" => HOUR,
                _ => {
                    return Err(format!(
                        "time: unknown unit {} in duration {}",
                        quote(unit),
                        quote(text)
                    ));
                }
            } as u64;
            if whole > limit / scale {
                return Err(invalid());
            }
            let mut value = whole * scale;
            if fraction.0 > 0 {
                value += (fraction.0 as f64 * (scale as f64 / fraction.1)) as u64;
                if value > limit {
                    return Err(invalid());
                }
            }
            total = total
                .checked_add(value)
                .filter(|total| *total <= limit)
                .ok_or_else(invalid)?;
        }
        if negative {
            return Ok(Self(0_i64.wrapping_sub_unsigned(total)));
        }
        i64::try_from(total).map(Self).map_err(|_| invalid())
    }
}

impl From<Duration> for Span {
    fn from(value: Duration) -> Self {
        Self(i64::try_from(value.as_nanos()).unwrap_or(i64::MAX))
    }
}

fn leading_integer(text: &str) -> Option<(u64, &str)> {
    let limit = 1_u64 << 63;
    let mut value: u64 = 0;
    let digits = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    for digit in text[..digits].bytes() {
        if value > limit / 10 {
            return None;
        }
        value = value * 10 + u64::from(digit - b'0');
        if value > limit {
            return None;
        }
    }
    Some((value, &text[digits..]))
}

/// Reads digits after a decimal point, ignoring any beyond the precision kept.
fn leading_fraction(text: &str) -> (u64, f64, &str) {
    let limit = (1_u64 << 63) - 1;
    let digits = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (mut value, mut scale) = (0_u64, 1_f64);
    for digit in text[..digits].bytes() {
        let next = value
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(digit - b'0')));
        match next.filter(|_| value <= limit / 10) {
            Some(next) if next <= limit + 1 => {
                value = next;
                scale *= 10.0;
            }
            _ => break,
        }
    }
    (value, scale, &text[digits..])
}

fn quote(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            c if !(' '..'\u{80}').contains(&c) => {
                let mut buffer = [0; 4];
                for byte in c.encode_utf8(&mut buffer).bytes() {
                    out.push_str(&format!("\\x{byte:02x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

impl fmt::Display for Span {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = self.0.unsigned_abs();
        if value == 0 {
            return formatter.write_str("0s");
        }
        let sign = if self.0 < 0 { "-" } else { "" };
        if value < SECOND as u64 {
            let (unit, scale) = if value < MICROSECOND as u64 {
                ("ns", 1)
            } else if value < MILLISECOND as u64 {
                ("µs", MICROSECOND as u64)
            } else {
                ("ms", MILLISECOND as u64)
            };
            return write!(formatter, "{sign}{}{unit}", decimal(value, scale));
        }
        let (hours, rest) = (value / HOUR as u64, value % HOUR as u64);
        let (minutes, rest) = (rest / MINUTE as u64, rest % MINUTE as u64);
        formatter.write_str(sign)?;
        if hours > 0 {
            write!(formatter, "{hours}h")?;
        }
        if hours > 0 || minutes > 0 {
            write!(formatter, "{minutes}m")?;
        }
        write!(formatter, "{}s", decimal(rest, SECOND as u64))
    }
}

fn decimal(value: u64, scale: u64) -> String {
    let (whole, fraction) = (value / scale, value % scale);
    if fraction == 0 {
        return whole.to_string();
    }
    let width = scale.ilog10() as usize;
    let fraction = format!("{fraction:0width$}");
    format!("{whole}.{}", fraction.trim_end_matches('0'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_prints_the_documented_syntax() {
        for (text, nanos, printed) in [
            ("0", 0, "0s"),
            ("5s", 5 * SECOND, "5s"),
            ("+5s", 5 * SECOND, "5s"),
            ("-5s", -5 * SECOND, "-5s"),
            ("1h15m30.918s", 4_530_918 * MILLISECOND, "1h15m30.918s"),
            ("168h", 168 * HOUR, "168h0m0s"),
            ("1.5h", 90 * MINUTE, "1h30m0s"),
            (".5s", 500 * MILLISECOND, "500ms"),
            ("1.s", SECOND, "1s"),
            ("1500us", 1_500 * MICROSECOND, "1.5ms"),
            ("12µs", 12 * MICROSECOND, "12µs"),
            ("12μs", 12 * MICROSECOND, "12µs"),
            ("7ns", 7, "7ns"),
            ("1m1ms", MINUTE + MILLISECOND, "1m0.001s"),
            (
                "9223372036854775807ns",
                i64::MAX,
                "2562047h47m16.854775807s",
            ),
            (
                "-9223372036854775808ns",
                i64::MIN,
                "-2562047h47m16.854775808s",
            ),
            ("0.3333333333333333333h", 20 * MINUTE, "20m0s"),
            ("0.100000000000000000000h", 6 * MINUTE, "6m0s"),
        ] {
            let span = Span::parse(text).unwrap();
            assert_eq!(span.nanos(), nanos, "{text}");
            assert_eq!(span.to_string(), printed, "{text}");
        }
    }

    #[test]
    fn rejects_malformed_durations_with_their_reason() {
        for (text, reason) in [
            ("", "time: invalid duration \"\""),
            ("-", "time: invalid duration \"-\""),
            ("5", "time: missing unit in duration \"5\""),
            ("7d", "time: unknown unit \"d\" in duration \"7d\""),
            (".s", "time: invalid duration \".s\""),
            ("x\"\n", "time: invalid duration \"x\\\"\\x0a\""),
            (
                "1é",
                "time: unknown unit \"\\xc3\\xa9\" in duration \"1\\xc3\\xa9\"",
            ),
            (
                "9223372036854775808ns",
                "time: invalid duration \"9223372036854775808ns\"",
            ),
            (
                "99999999999999999999s",
                "time: invalid duration \"99999999999999999999s\"",
            ),
            (
                "9223372036854775809ns",
                "time: invalid duration \"9223372036854775809ns\"",
            ),
            ("3000000h", "time: invalid duration \"3000000h\""),
            ("2562047.9h", "time: invalid duration \"2562047.9h\""),
            (
                "2562047h2562047h",
                "time: invalid duration \"2562047h2562047h\"",
            ),
        ] {
            assert_eq!(Span::parse(text).unwrap_err(), reason);
        }
    }

    #[test]
    fn rounds_and_converts() {
        assert_eq!(
            Span::from_nanos(1_499_999).round_to_millis().to_string(),
            "1ms"
        );
        assert_eq!(
            Span::from_nanos(1_500_000).round_to_millis().to_string(),
            "2ms"
        );
        assert_eq!(
            Span::from_nanos(-1_500_000).round_to_millis().to_string(),
            "-2ms"
        );
        assert_eq!(Span::from_secs(-1).to_std(), Duration::ZERO);
        assert_eq!(Span::from(Duration::from_secs(2)), Span::from_secs(2));
        assert!(Span::from_hours(-1).is_negative() && !Span::ZERO.is_positive());
    }
}
