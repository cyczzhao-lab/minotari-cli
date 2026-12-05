use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use serde::{Deserialize, Deserializer, de::Error};

pub trait AsNaive {
    fn as_naive(&self) -> NaiveDateTime;
}

impl AsNaive for NaiveDateTime {
    fn as_naive(&self) -> NaiveDateTime {
        *self
    }
}

impl<T: TimeZone> AsNaive for DateTime<T> {
    fn as_naive(&self) -> NaiveDateTime {
        self.naive_utc()
    }
}

pub fn format_timestamp(date: impl AsNaive) -> String {
    date.as_naive().format("%Y-%m-%d %H:%M:%S").to_string()
}

pub fn current_db_timestamp() -> String {
    format_timestamp(Utc::now())
}

/// Parses any timestamp form written by SQLite (`CURRENT_TIMESTAMP`, `datetime('now')`)
/// or `rusqlite` / RFC 3339 (`DateTime<Utc>`) into a UTC [`NaiveDateTime`].
pub(crate) fn parse_sqlite_timestamp(s: &str) -> Option<NaiveDateTime> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.naive_utc())
        .or_else(|| {
            ["%F %T%.f%:z", "%FT%T%.f%:z"]
                .iter()
                .find_map(|fmt| DateTime::parse_from_str(s, fmt).ok().map(|dt| dt.naive_utc()))
        })
        .or_else(|| {
            ["%F %T%.f", "%FT%T%.f"]
                .iter()
                .find_map(|fmt| NaiveDateTime::parse_from_str(s, fmt).ok())
        })
}

pub(crate) fn deserialize_naive<'de, D: Deserializer<'de>>(deserializer: D) -> Result<NaiveDateTime, D::Error> {
    let s = String::deserialize(deserializer)?;
    parse_sqlite_timestamp(&s).ok_or_else(|| D::Error::custom(format!("unrecognised timestamp: {s}")))
}
