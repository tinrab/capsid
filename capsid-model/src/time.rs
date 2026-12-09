use std::{
    fmt,
    ops::{Add, Sub},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use capsid_core::{millis, units::SECOND_MS};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Error, Result, Validate};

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
        Self(millis(elapsed))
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
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        rusqlite::ToSql::to_sql(&self.0)
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for UnixMillis {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        <u64 as rusqlite::types::FromSql>::column_result(value).map(Self)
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
}

impl Validate for BootId {
    // A kernel boot ID is the UUID in /proc/sys/kernel/random/boot_id.
    fn validate(&self) -> Result<()> {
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
        rusqlite::ToSql::to_sql(&self.0)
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

    // A deadline from another boot counts its delay again from `boot`, since
    // the clock it counted on is gone; one from this boot stays as it is.
    pub fn rebased(&self, boot: &Self, delay_ms: u64) -> Option<Self> {
        (self.boot_id != boot.boot_id).then(|| boot.after(delay_ms))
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
