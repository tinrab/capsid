use std::{
    fmt,
    ops::{Add, Sub},
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "sql")]
use capsid_core::rusqlite::{
    self,
    types::{FromSql, FromSqlResult, ToSqlOutput, ValueRef},
};
use capsid_core::{millis, units::SECOND_MS};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct UnixMillis(u64);

// A time with its offset from UTC, such as `2027-01-01T00:00:00Z`.
impl FromStr for UnixMillis {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let time = value.parse::<jiff::Timestamp>().map_err(|error| {
            Error::invalid("a time is written like 2027-01-01T00:00:00Z").with_source(error)
        })?;
        Self::from_jiff(time).ok_or_else(|| Error::invalid("a time is not before 1970"))
    }
}

impl From<SystemTime> for UnixMillis {
    fn from(time: SystemTime) -> Self {
        Self(millis(time.duration_since(UNIX_EPOCH).unwrap_or_default()))
    }
}

impl UnixMillis {
    pub const MAX: Self = Self(u64::MAX);

    pub fn now() -> Self {
        SystemTime::now().into()
    }

    pub const fn from_ms(ms: u64) -> Self {
        Self(ms)
    }

    pub const fn as_ms(self) -> u64 {
        self.0
    }

    pub const fn from_secs(secs: u64) -> Self {
        Self(secs.saturating_mul(SECOND_MS))
    }

    pub const fn as_secs(self) -> u64 {
        self.0 / SECOND_MS
    }

    // The instant as a calendar time; `None` past what `jiff` represents.
    pub fn to_jiff(self) -> Option<jiff::Timestamp> {
        let ms = i64::try_from(self.0).ok()?;
        jiff::Timestamp::from_millisecond(ms).ok()
    }

    // `None` for a time before the epoch.
    pub fn from_jiff(time: jiff::Timestamp) -> Option<Self> {
        u64::try_from(time.as_millisecond()).ok().map(Self)
    }

    // The date format of HTTP headers such as `Last-Modified`, in GMT.
    pub fn http_date(self) -> String {
        self.to_jiff().map_or_else(
            || self.0.to_string(),
            |time| time.strftime("%a, %d %b %Y %H:%M:%S GMT").to_string(),
        )
    }

    // RFC 3339 in UTC, to the second.
    pub fn timestamp(self) -> String {
        self.to_jiff()
            .map_or_else(|| self.0.to_string(), |time| format!("{time:.0}"))
    }

    pub fn duration_since(self, earlier: Self) -> Duration {
        Duration::from_millis(self.0.saturating_sub(earlier.0))
    }

    pub fn after(self, delay_ms: u64) -> Self {
        Self(self.0.saturating_add(delay_ms))
    }

    pub fn reached_by(self, now: Self) -> bool {
        self <= now
    }

    pub fn before(self, delay_ms: u64) -> Self {
        Self(self.0.saturating_sub(delay_ms))
    }
}

impl Add<Duration> for UnixMillis {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        Self(self.0.saturating_add(millis(duration)))
    }
}

impl Sub<Duration> for UnixMillis {
    type Output = Self;

    fn sub(self, duration: Duration) -> Self {
        Self(self.0.saturating_sub(millis(duration)))
    }
}

impl fmt::Display for UnixMillis {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for UnixMillis {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        rusqlite::ToSql::to_sql(&self.0)
    }
}

#[cfg(feature = "sql")]
impl FromSql for UnixMillis {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        <u64 as FromSql>::column_result(value).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unix_millis_measures_against_record_fields() {
        let now = UnixMillis::from_ms(1000);
        assert_eq!(now.after(500).as_ms(), 1500);
        assert_eq!(
            now.duration_since(UnixMillis::from_ms(400)),
            Duration::from_millis(600)
        );
        assert_eq!(
            now.duration_since(UnixMillis::from_ms(2000)),
            Duration::ZERO
        );
    }

    #[test]
    fn test_unix_millis_adds_durations_and_converts_whole_seconds() {
        let now = UnixMillis::from_ms(1999);
        assert_eq!((now + Duration::from_secs(1)).as_ms(), 2999);
        assert_eq!((now - Duration::from_secs(5)).as_ms(), 0);
        assert_eq!(now.as_secs(), 1);
        assert_eq!(
            UnixMillis::from_secs(2).duration_since(now),
            Duration::from_millis(1)
        );
        assert_eq!(now.duration_since(UnixMillis::from_secs(2)), Duration::ZERO);
    }
}
