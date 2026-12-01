//! RFC 3339 timestamps with nanoseconds, as durable receipts store them.

use crate::duration::Span;
use chrono::{DateTime, Datelike, FixedOffset, Local, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use std::fmt;

/// A receipt's moment. The default is the zero time, `0001-01-01T00:00:00Z`,
/// which receipts use for times that were never set.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Timestamp(DateTime<FixedOffset>);

impl Timestamp {
    /// The current moment in the machine's timezone.
    pub fn local() -> Self {
        Self(Local::now().fixed_offset())
    }

    pub fn utc() -> Self {
        Self(Utc::now().fixed_offset())
    }

    pub fn is_zero(self) -> bool {
        self == Self::default()
    }

    /// Moves the moment, saturating at the representable range.
    pub fn plus(self, span: Span) -> Self {
        Self(
            self.0
                .checked_add_signed(chrono::TimeDelta::nanoseconds(span.nanos()))
                .unwrap_or(self.0),
        )
    }

    /// The time since an earlier moment, saturating at the longest duration.
    pub fn since(self, earlier: Self) -> Span {
        let elapsed = self.0 - earlier.0;
        Span::from_nanos(
            elapsed
                .num_nanoseconds()
                .unwrap_or(if elapsed.num_seconds() < 0 {
                    i64::MIN
                } else {
                    i64::MAX
                }),
        )
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        DateTime::parse_from_rfc3339(text)
            .map(Self)
            .map_err(|error| format!("parsing time {text:?}: {error}"))
    }

    /// Milliseconds and offset, as diagnostics print them.
    pub fn millis(self) -> String {
        self.0.to_rfc3339_opts(SecondsFormat::Millis, true)
    }
}

impl Default for Timestamp {
    fn default() -> Self {
        let zero = NaiveDate::from_ymd_opt(1, 1, 1)
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .expect("the first day of the calendar is representable");
        Self(zero.and_utc().fixed_offset())
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        debug_assert!(self.0.year() < 10_000);
        let text = self.0.to_rfc3339_opts(SecondsFormat::Nanos, true);
        // The seconds' fraction always has nine digits here; trim its zeros.
        let (seconds, rest) = text.split_once('.').unwrap_or((&text, ""));
        let (fraction, zone) = rest.split_at(rest.len().min(9));
        let fraction = fraction.trim_end_matches('0');
        formatter.write_str(seconds)?;
        if !fraction.is_empty() {
            write!(formatter, ".{fraction}")?;
        }
        formatter.write_str(zone)
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_the_stored_form() {
        for text in [
            "0001-01-01T00:00:00Z",
            "2026-11-30T16:43:44Z",
            "2026-11-30T16:43:44.5-08:00",
            "2026-11-30T16:43:44.123456789Z",
            "2026-11-30T16:43:44.1234+05:30",
        ] {
            let time = Timestamp::parse(text).unwrap();
            assert_eq!(time.to_string(), text);
            let json = serde_json::to_string(&time).unwrap();
            assert_eq!(serde_json::from_str::<Timestamp>(&json).unwrap(), time);
        }
        assert!(Timestamp::parse("2026-11-30").is_err());
        assert!(serde_json::from_str::<Timestamp>("\"bad\"").is_err());
    }

    #[test]
    fn arithmetic_saturates() {
        let now = Timestamp::utc();
        assert!(!now.is_zero() && Timestamp::default().is_zero());
        assert_eq!(now.plus(Span::from_secs(3)).since(now), Span::from_secs(3));
        assert_eq!(now.since(Timestamp::default()).nanos(), i64::MAX);
        assert_eq!(Timestamp::default().since(now).nanos(), i64::MIN);
        let local = Timestamp::local();
        assert!(local >= now);
        assert_eq!(
            Timestamp::parse("2026-11-30T16:43:44.5Z").unwrap().millis(),
            "2026-11-30T16:43:44.500Z"
        );
    }
}
