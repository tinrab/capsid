use std::fmt;

#[cfg(feature = "sql")]
use rusqlite::types::{FromSql, FromSqlResult, ToSqlOutput, ValueRef};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use capsid_protocol::time::UnixMillis;

use crate::{Error, Result, Validate};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        rusqlite::ToSql::to_sql(&self.0)
    }
}

#[cfg(feature = "sql")]
impl FromSql for BootId {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        String::column_result(value).map(Self)
    }
}

// Doubling stops here so the shift cannot overflow; `max_ms` caps the delay long before.
const MAX_DOUBLINGS: u32 = 16;

// A delay that starts at `initial_ms` and doubles with each retry up to `max_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub initial_ms: u64,

    pub max_ms: u64,
}

impl RetryPolicy {
    // `retry` counts from 1; the first retry waits `initial_ms`.
    pub fn delay_ms(self, retry: u32) -> u64 {
        self.initial_ms
            .saturating_mul(1_u64 << retry.saturating_sub(1).min(MAX_DOUBLINGS))
            .min(self.max_ms)
    }
}
