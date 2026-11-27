use std::{
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct UnixMillis(u64);

impl UnixMillis {
    pub fn now() -> Self {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Self(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
    }

    pub const fn from_ms(ms: u64) -> Self {
        Self(ms)
    }

    pub const fn as_ms(self) -> u64 {
        self.0
    }

    pub fn after(self, delay_ms: u64) -> Self {
        Self(self.0.saturating_add(delay_ms))
    }

    pub fn since(self, earlier_ms: u64) -> u64 {
        self.0.saturating_sub(earlier_ms)
    }

    pub fn until(self, deadline_ms: u64) -> u64 {
        deadline_ms.saturating_sub(self.0)
    }

    pub fn reached(self, deadline_ms: u64) -> bool {
        self.0 >= deadline_ms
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
        self.0.to_sql()
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for UnixMillis {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        u64::column_result(value).map(Self)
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

    pub fn reached_by(&self, now: &Self) -> bool {
        self.boot_id == now.boot_id && self.ms <= now.ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_boot_relative_deadlines_never_compare_different_host_boots() {
        let now = BootTime {
            boot_id: "one".into(),
            ms: 1000,
        };
        let due = now.after(1000);
        assert!(!due.reached_by(&now));
        assert!(due.reached_by(&now.after(1000)));
        assert!(!due.reached_by(&BootTime {
            boot_id: "two".into(),
            ms: 9999
        }));
    }

    #[test]
    fn test_unix_millis_measures_against_record_fields() {
        let now = UnixMillis::from_ms(1000);
        assert_eq!(now.after(500).as_ms(), 1500);
        assert_eq!(now.since(400), 600);
        assert_eq!(now.since(2000), 0);
        assert_eq!(now.until(1500), 500);
        assert!(now.reached(1000));
        assert!(!now.reached(1001));
    }
}
