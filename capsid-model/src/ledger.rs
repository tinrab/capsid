use std::{collections::BTreeSet, str::FromStr};

use capsid_core::{len_u64, string_newtype, units::MINUTE_MS};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    AttemptId, InstanceId, LeaseToken, LedgerId, NAME, Name, ProjectId, RequestId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

pub const MAX_BINDINGS: usize = 16;

string_newtype! {
    // A ledger named by its ID or its name.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Target(String);
    error = Error;
}

impl Target {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.parse::<LedgerId>().is_err() {
            NAME.validate(&value)?;
        }
        Ok(Self(value))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    Read,

    Append,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub name: Name,

    pub access: Access,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<LedgerId>,
}

impl FromStr for Binding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, access) = match value.split_once(':') {
            None => (value, Access::Append),
            Some((name, "read")) => (name, Access::Read),
            Some((name, "append")) => (name, Access::Append),
            Some(_) => return Err(Error::invalid("ledger access must be read or append")),
        };
        Ok(Self {
            name: name.parse()?,
            access,
            ledger: None,
        })
    }
}

impl Binding {
    pub fn validate_all(bindings: &[Self]) -> Result<()> {
        if bindings.len() > MAX_BINDINGS {
            return Err(Error::invalid("at most 16 ledgers may be bound"));
        }

        let mut seen = BTreeSet::new();
        for binding in bindings {
            if !seen.insert(binding.name.as_str()) {
                return Err(Error::invalid("duplicate ledger binding"));
            }
        }
        Ok(())
    }
}

pub const MAX_LEDGERS: u64 = 256;

pub const MAX_ENTRY_BYTES: usize = 64 * 1024;

pub const MAX_READ_ENTRIES: usize = 256;

pub const MAX_READ_BYTES: usize = 1024 * 1024;

pub const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;

pub const MAX_LEASE_MS: u64 = 10 * MINUTE_MS;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub entries: u64,

    pub bytes: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            entries: 100_000,
            bytes: 64 * 1024 * 1024,
        }
    }
}

impl Validate for Limits {
    fn validate(&self) -> Result<()> {
        if !(1..=10_000_000).contains(&self.entries)
            || !(len_u64(MAX_ENTRY_BYTES)..=16 * 1024 * 1024 * 1024).contains(&self.bytes)
        {
            return Err(Error::invalid(
                "ledger limits require 1 to 10,000,000 entries and 64 KiB to 16 GiB",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    #[serde(default)]
    pub limits: Limits,
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        self.limits.validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Active,

    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    pub id: LedgerId,

    pub project: ProjectId,

    pub name: Name,

    pub limits: Limits,

    pub first: u64,

    pub next: u64,

    pub bytes: u64,

    pub state: State,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<Lease>,
}

impl Ledger {
    pub fn entries(&self) -> u64 {
        self.next - self.first
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Writer {
    Operator,

    Attempt {
        instance: InstanceId,

        attempt: AttemptId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub index: u64,

    pub writer: Writer,

    pub request: RequestId,

    pub committed_ms: u64,

    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppendRequest {
    pub request_id: RequestId,

    pub data: Value,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_next: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<LeaseToken>,
}

impl AppendRequest {
    pub fn encoded(&self) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&self.data)?;
        if bytes.len() > MAX_ENTRY_BYTES {
            return Err(Error::invalid("ledger entry exceeds 64 KiB"));
        }
        Ok(bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Appended {
    pub ledger: LedgerId,

    pub index: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Query {
    pub from: u64,

    pub limit: usize,
}

impl Default for Query {
    fn default() -> Self {
        Self {
            from: 1,
            limit: MAX_READ_ENTRIES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Snapshot>,

    pub entries: Vec<Entry>,

    pub next: u64,

    pub tail: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub index: u64,

    pub writer: Writer,

    pub committed_ms: u64,

    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRequest {
    pub request_id: RequestId,

    pub index: u64,

    pub data: Value,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<LeaseToken>,
}

impl SnapshotRequest {
    pub fn encoded(&self) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&self.data)?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(Error::invalid("ledger snapshot exceeds 1 MiB"));
        }
        Ok(bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub holder: Writer,

    pub token: LeaseToken,

    pub expires_at: UnixMillis,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseRequest {
    pub ttl_ms: u64,

    #[serde(default)]
    pub release: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum LedgerOperation {
    Append(AppendRequest),

    Read {
        query: Query,

        #[serde(default)]
        wait_ms: u64,
    },

    Snapshot(SnapshotRequest),

    Lease(LeaseRequest),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum LedgerReply {
    Appended(Appended),

    Page(Page),

    Snapshot(Snapshot),

    Lease(Option<Lease>),
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use serde_json::json;

    use super::*;
    use crate::testing::valid_name;

    #[test]
    fn test_limits_and_names_are_bounded() {
        assert!(
            Spec {
                name: valid_name("orders"),
                limits: Limits::default(),
            }
            .validate()
            .is_ok()
        );
        for limits in [
            Limits {
                entries: 0,
                ..Limits::default()
            },
            Limits {
                bytes: len_u64(MAX_ENTRY_BYTES) - 1,
                ..Limits::default()
            },
        ] {
            let spec = Spec {
                name: valid_name("orders"),
                limits,
            };
            assert!(spec.validate().is_err());
        }
        assert!("Not A Name".parse::<Name>().is_err());
    }

    #[test]
    fn test_entries_and_snapshots_reject_oversized_data() -> Result {
        let mut append = AppendRequest {
            request_id: RequestId::new(),
            data: json!({"item": 1}),
            expected_next: None,
            lease: None,
        };
        assert_eq!(append.encoded()?, br#"{"item":1}"#);
        append.data = json!("x".repeat(MAX_ENTRY_BYTES));
        assert!(append.encoded().is_err());

        let snapshot = SnapshotRequest {
            request_id: RequestId::new(),
            index: 1,
            data: json!("x".repeat(MAX_SNAPSHOT_BYTES)),
            lease: None,
        };
        assert!(snapshot.encoded().is_err());
        Ok(())
    }

    #[test]
    fn test_entries_count_the_retained_window() -> Result {
        let ledger = Ledger {
            project: ProjectId::DEFAULT,
            id: LedgerId::new(),
            name: "orders".parse()?,
            limits: Limits::default(),
            first: 5,
            next: 12,
            bytes: 0,
            state: State::Active,
            lease: None,
        };
        assert_eq!(ledger.entries(), 7);
        Ok(())
    }
}
