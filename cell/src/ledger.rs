use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use uuid::Uuid;

use crate::{
    domain::{AttemptId, InstanceId, LedgerId, NAME, RequestId},
    error::{Error, Result},
};

pub const MAX_READ_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub struct Commits {
    any: watch::Sender<u64>,

    ledgers: Mutex<HashMap<LedgerId, watch::Sender<u64>>>,
}

impl Default for Commits {
    fn default() -> Self {
        Self {
            any: watch::Sender::new(0),
            ledgers: Mutex::default(),
        }
    }
}

impl Commits {
    pub(crate) fn committed(&self, ledger: LedgerId) {
        let bump = |count: &mut u64| *count = count.wrapping_add(1);
        self.any.send_modify(bump);
        if let Some(sender) = self
            .ledgers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&ledger)
        {
            sender.send_modify(bump);
        }
    }

    pub(crate) fn ledger(&self, ledger: LedgerId) -> watch::Receiver<u64> {
        self.ledgers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(ledger)
            .or_insert_with(|| watch::Sender::new(0))
            .subscribe()
    }

    pub(crate) fn any(&self) -> watch::Receiver<u64> {
        self.any.subscribe()
    }
}

pub const MAX_LEDGERS: usize = 256;

pub const MAX_ENTRY_BYTES: usize = 64 * 1024;

pub const MAX_READ_ENTRIES: usize = 256;

pub const MAX_READ_BYTES: usize = 1024 * 1024;

pub const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;

pub const MAX_LEASE_MS: u64 = 10 * 60 * 1000;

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

impl Limits {
    fn validate(self) -> Result<()> {
        if !(1..=10_000_000).contains(&self.entries)
            || !(MAX_ENTRY_BYTES as u64..=16 * 1024 * 1024 * 1024).contains(&self.bytes)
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
    pub name: String,

    #[serde(default)]
    pub limits: Limits,
}

impl Spec {
    pub fn validate(&self) -> Result<()> {
        NAME.validate(&self.name)?;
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

    pub name: String,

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

    Controller,

    Attempt {
        instance: InstanceId,

        attempt: AttemptId,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Snapshot>,

    pub entries: Vec<Entry>,

    pub next: u64,

    pub tail: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
#[serde(transparent)]
pub struct LeaseToken(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub holder: Writer,

    pub token: LeaseToken,

    pub expires_ms: u64,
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
    use serde_json::json;

    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_limits_and_names_are_bounded() {
        assert!(
            Spec {
                name: "orders".into(),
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
                bytes: MAX_ENTRY_BYTES as u64 - 1,
                ..Limits::default()
            },
        ] {
            let spec = Spec {
                name: "orders".into(),
                limits,
            };
            assert!(spec.validate().is_err());
        }
        let spec = Spec {
            name: "Not A Name".into(),
            limits: Limits::default(),
        };
        assert!(spec.validate().is_err());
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
    fn test_a_commit_wakes_its_ledger_and_the_shared_watch_only() {
        let commits = Commits::default();
        let first = LedgerId::new();
        let mut any = commits.any();
        let mut watched = commits.ledger(first);
        let mut other = commits.ledger(LedgerId::new());
        commits.committed(first);
        assert!(any.has_changed().unwrap_or(false));
        assert!(watched.has_changed().unwrap_or(false));
        assert!(!other.has_changed().unwrap_or(true));
        assert_eq!(*watched.borrow_and_update(), 1);
        assert_eq!(*any.borrow_and_update(), 1);
        assert_eq!(*other.borrow_and_update(), 0);
    }

    #[test]
    fn test_entries_count_the_retained_window() {
        let ledger = Ledger {
            id: LedgerId::new(),
            name: "orders".into(),
            limits: Limits::default(),
            first: 5,
            next: 12,
            bytes: 0,
            state: State::Active,
            lease: None,
        };
        assert_eq!(ledger.entries(), 7);
    }
}
