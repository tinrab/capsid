use std::{
    fmt,
    ops::{Add, Sub},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use capsid_protocol::duration_ms;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Error, Result};

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct UnixMillis(u64);

impl UnixMillis {
    pub const MAX: Self = Self(u64::MAX);

    pub fn now() -> Self {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Self(duration_ms(elapsed))
    }

    pub const fn from_ms(ms: u64) -> Self {
        Self(ms)
    }

    pub const fn as_ms(self) -> u64 {
        self.0
    }

    pub const fn from_secs(secs: u64) -> Self {
        Self(secs.saturating_mul(1000))
    }

    pub const fn as_secs(self) -> u64 {
        self.0 / 1000
    }

    // RFC 3339 in UTC, to the second.
    pub fn timestamp(self) -> String {
        i64::try_from(self.0)
            .ok()
            .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
            .map_or_else(|| self.0.to_string(), |time| format!("{time:.0}"))
    }

    pub fn duration_since(self, earlier: Self) -> Duration {
        Duration::from_millis(self.0.saturating_sub(earlier.0))
    }

    pub fn after(self, delay_ms: u64) -> Self {
        Self(self.0.saturating_add(delay_ms))
    }
}

impl Add<Duration> for UnixMillis {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        Self(self.0.saturating_add(duration_ms(duration)))
    }
}

impl Sub<Duration> for UnixMillis {
    type Output = Self;

    fn sub(self, duration: Duration) -> Self {
        Self(self.0.saturating_sub(duration_ms(duration)))
    }
}

impl fmt::Display for UnixMillis {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for UnixMillis {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        let value = i64::try_from(self.0)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        Ok(rusqlite::types::ToSqlOutput::from(value))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for UnixMillis {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        let value = i64::column_result(value)?;
        u64::try_from(value)
            .map(Self)
            .map_err(|_| rusqlite::types::FromSqlError::OutOfRange(value))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BootId(String);

impl BootId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    // A kernel boot ID is the UUID in /proc/sys/kernel/random/boot_id.
    pub fn validate(&self) -> Result<()> {
        Uuid::parse_str(&self.0)
            .map(|_| ())
            .map_err(|_| Error::invalid("invalid kernel boot identity"))
    }
}

impl From<String> for BootId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for BootId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Display for BootId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for BootId {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        self.0.to_sql()
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for BootId {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        String::column_result(value).map(Self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootTime {
    pub boot_id: BootId,

    pub ms: u64,
}

impl BootTime {
    pub fn after(&self, delay_ms: u64) -> Self {
        Self {
            boot_id: self.boot_id.clone(),
            ms: self.ms.saturating_add(delay_ms),
        }
    }

    pub fn reached_by(&self, boot: &Self) -> bool {
        self.boot_id == boot.boot_id && self.ms <= boot.ms
    }

    // A deadline from another boot has also passed: the clock it counted on is gone.
    pub fn expired_by(&self, boot: &Self) -> bool {
        self.boot_id != boot.boot_id || self.ms <= boot.ms
    }

    // The time left until this deadline, which is none once `expired_by` holds.
    pub fn remaining_ms(&self, boot: &Self) -> u64 {
        if self.boot_id == boot.boot_id {
            self.ms.saturating_sub(boot.ms)
        } else {
            0
        }
    }
}

// Doubling stops here so the shift cannot overflow; `max_ms` caps the delay long before.
const MAX_DOUBLINGS: u32 = 16;

// A delay that starts at `initial_ms` and doubles with each retry up to `max_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    pub initial_ms: u64,

    pub max_ms: u64,
}

impl Backoff {
    // `retry` counts from 1; the first retry waits `initial_ms`.
    pub fn delay_ms(self, retry: u32) -> u64 {
        self.initial_ms
            .saturating_mul(1_u64 << retry.saturating_sub(1).min(MAX_DOUBLINGS))
            .min(self.max_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_boot_relative_deadlines_never_compare_different_host_boots() {
        let boot = BootTime {
            boot_id: "one".into(),
            ms: 1000,
        };
        let due = boot.after(1000);
        assert!(!due.reached_by(&boot));
        assert!(due.reached_by(&boot.after(1000)));
        assert!(!due.reached_by(&BootTime {
            boot_id: "two".into(),
            ms: 9999
        }));
    }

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
