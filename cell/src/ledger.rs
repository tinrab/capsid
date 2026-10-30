//! Ordered, durable application ledgers that outlive any one VM.

use crate::domain::{AttemptId, InstanceId, LedgerId, RequestId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    io,
    str::FromStr,
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::watch;
use uuid::Uuid;

/// Longest a ledger read waits for new entries, as a guest or operator asks.
pub const MAX_READ_WAIT: Duration = Duration::from_secs(30);

/// Appends a controller store committed, so a reader waits for one instead of
/// polling. Subscribe before reading, then wait for a change.
#[derive(Debug)]
pub struct Commits {
    /// Changes when any ledger changes, for readers that know only a name.
    any: watch::Sender<u64>,
    /// Changes when that ledger changes; created by its first subscriber.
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
    /// Record an append to `ledger`.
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

    /// Changes to `ledger`.
    pub(crate) fn ledger(&self, ledger: LedgerId) -> watch::Receiver<u64> {
        self.ledgers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(ledger)
            .or_insert_with(|| watch::Sender::new(0))
            .subscribe()
    }

    /// Changes to any ledger.
    pub(crate) fn any(&self) -> watch::Receiver<u64> {
        self.any.subscribe()
    }
}

/// Maximum named ledgers retained by one controller.
pub const MAX_LEDGERS: usize = 256;
/// Maximum encoded bytes of one entry's data.
pub const MAX_ENTRY_BYTES: usize = 64 * 1024;
/// Maximum entries returned by one read.
pub const MAX_READ_ENTRIES: usize = 256;
/// Maximum encoded entry bytes returned by one read.
pub const MAX_READ_BYTES: usize = 1024 * 1024;
/// Maximum encoded bytes of one snapshot's data.
pub const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;
/// Longest lease a writer may hold before renewing it.
pub const MAX_LEASE_MILLIS: u64 = 10 * 60 * 1000;
/// Maximum ledgers bound by one sandbox or workload.
pub const MAX_BINDINGS: usize = 16;

/// Validate a ledger name before using it in an API path or catalogue query.
pub fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        || name.parse::<LedgerId>().is_ok()
    {
        return Err(invalid(
            "ledger names require 1 to 64 letters, digits, underscores, or hyphens; UUIDs select immutable IDs",
        ));
    }
    Ok(())
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

/// Retention budget. A full ledger rejects appends until it is truncated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Maximum retained entries.
    pub entries: u64,
    /// Maximum retained encoded entry bytes.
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
    fn validate(self) -> io::Result<()> {
        if !(1..=10_000_000).contains(&self.entries)
            || !(MAX_ENTRY_BYTES as u64..=16 * 1024 * 1024 * 1024).contains(&self.bytes)
        {
            return Err(invalid(
                "ledger limits require 1 to 10,000,000 entries and 64 KiB to 16 GiB",
            ));
        }
        Ok(())
    }
}

/// Operator declaration of one ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Unique operator-selected name.
    pub name: String,
    /// Retention budget.
    #[serde(default)]
    pub limits: Limits,
}

impl Spec {
    /// Validate the declaration before allocating an identity.
    pub fn validate(&self) -> io::Result<()> {
        validate_name(&self.name)?;
        self.limits.validate()
    }
}

/// Catalogue lifecycle. Removal keeps the identity as a tombstone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Accepts reads and appends.
    Active,
    /// Name released and entries deleted.
    Removed,
}

/// One ledger and its current position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    /// Immutable identity.
    pub id: LedgerId,
    /// Operator-selected name, retained in the tombstone.
    pub name: String,
    /// Retention budget.
    pub limits: Limits,
    /// Lowest retained index. Equal to `next` when the ledger is empty.
    pub first: u64,
    /// Index the next append receives. Indexes start at 1 and are never reused.
    pub next: u64,
    /// Retained encoded entry bytes.
    pub bytes: u64,
    /// Catalogue lifecycle.
    pub state: State,
    /// Current exclusive writer, if any. Expired leases are ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<Lease>,
}

impl Ledger {
    /// Retained entry count.
    pub fn entries(&self) -> u64 {
        self.next - self.first
    }
}

/// Who appended an entry. Guests never supply this; their worker does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Writer {
    /// An operator through the API.
    Operator,
    /// Cell's controller, recording events such as a workload's rollouts.
    Controller,
    /// Code running in one sandbox attempt.
    Attempt {
        /// Sandbox identity.
        instance: InstanceId,
        /// The attempt that sent the append.
        attempt: AttemptId,
    },
}

/// One committed entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// Dense position, starting at 1.
    pub index: u64,
    /// Origin attached by Cell.
    pub writer: Writer,
    /// Idempotency identity of the append.
    pub request: RequestId,
    /// Controller time at commit, in Unix milliseconds.
    pub committed_millis: u64,
    /// Application data.
    pub data: Value,
}

/// Create one ledger.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Idempotency identity.
    pub request_id: RequestId,
    /// Declaration.
    pub spec: Spec,
}

/// Remove one ledger and delete its entries.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Idempotency identity.
    pub request_id: RequestId,
}

/// Append one entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppendRequest {
    /// Idempotency identity. A retry returns the original index.
    pub request_id: RequestId,
    /// Application data.
    pub data: Value,
    /// Append only if the ledger's next index equals this value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_next: Option<u64>,
    /// Lease token; required while a lease is held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<LeaseToken>,
}

impl AppendRequest {
    /// Encoded data, checked against the entry size limit.
    pub fn encoded(&self) -> io::Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&self.data).map_err(io::Error::other)?;
        if bytes.len() > MAX_ENTRY_BYTES {
            return Err(invalid("ledger entry exceeds 64 KiB"));
        }
        Ok(bytes)
    }
}

/// Result of an accepted append.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Appended {
    /// Ledger identity.
    pub ledger: LedgerId,
    /// Committed index.
    pub index: u64,
}

/// Read entries starting at an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Query {
    /// First requested index.
    pub from: u64,
    /// Maximum entries, bounded by `MAX_READ_ENTRIES`.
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

/// A bounded page of committed entries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    /// Present when `from` fell below the first retained entry. Entries then
    /// continue from the snapshot's index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Snapshot>,
    /// Entries in index order, without gaps.
    pub entries: Vec<Entry>,
    /// Index to request next.
    pub next: u64,
    /// Ledger tail at the time of the read.
    pub tail: u64,
}

/// What a bound sandbox may do with a ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    /// Read and watch.
    Read,
    /// Read, watch, and append.
    Append,
}

/// A sandbox's declared use of one ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    /// Ledger name, also the name the guest uses in its local API.
    pub name: String,
    /// Permitted operations.
    pub access: Access,
    /// Immutable ledger pinned when the definition was accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<LedgerId>,
}

impl FromStr for Binding {
    type Err = io::Error;

    /// Parse `NAME` or `NAME:read` or `NAME:append`.
    fn from_str(value: &str) -> io::Result<Self> {
        let (name, access) = match value.split_once(':') {
            None => (value, Access::Append),
            Some((name, "read")) => (name, Access::Read),
            Some((name, "append")) => (name, Access::Append),
            Some(_) => return Err(invalid("ledger access must be read or append")),
        };
        validate_name(name)?;
        Ok(Self {
            name: name.into(),
            access,
            ledger: None,
        })
    }
}

/// Validate a set of bindings before resolution.
pub fn validate_bindings(bindings: &[Binding]) -> io::Result<()> {
    if bindings.len() > MAX_BINDINGS {
        return Err(invalid("at most 16 ledgers may be bound"));
    }
    let mut seen = BTreeSet::new();
    for binding in bindings {
        validate_name(&binding.name)?;
        if !seen.insert(binding.name.as_str()) {
            return Err(invalid("duplicate ledger binding"));
        }
    }
    Ok(())
}

/// Application state covering every entry up to and including `index`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    /// Last entry the snapshot covers.
    pub index: u64,
    /// Origin attached by Cell.
    pub writer: Writer,
    /// Controller time at commit, in Unix milliseconds.
    pub committed_millis: u64,
    /// Application state.
    pub data: Value,
}

/// Store a snapshot and truncate the entries it covers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRequest {
    /// Idempotency identity.
    pub request_id: RequestId,
    /// Last entry the snapshot covers. Must be committed and not older than
    /// the current snapshot.
    pub index: u64,
    /// Application state.
    pub data: Value,
    /// Lease token; required while a lease is held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<LeaseToken>,
}

impl SnapshotRequest {
    /// Encoded data, checked against the snapshot size limit.
    pub fn encoded(&self) -> io::Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&self.data).map_err(io::Error::other)?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(invalid("ledger snapshot exceeds 1 MiB"));
        }
        Ok(bytes)
    }
}

/// Opaque proof of holding a ledger's lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LeaseToken(pub Uuid);

/// Exclusive right to append and snapshot until `expires_millis`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    /// Holder, attached by Cell.
    pub holder: Writer,
    /// Token the holder presents with each write.
    pub token: LeaseToken,
    /// Controller time after which the lease is void, in Unix milliseconds.
    pub expires_millis: u64,
}

/// Acquire or renew a ledger's lease.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseRequest {
    /// Requested lifetime, at most `MAX_LEASE_MILLIS`.
    pub ttl_millis: u64,
    /// Release instead of acquiring.
    #[serde(default)]
    pub release: bool,
}

/// Operations a guest may request on a bound ledger.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum LedgerOperation {
    /// Append one entry; requires `Access::Append`.
    Append(AppendRequest),
    /// Read committed entries. When none are at `query.from`, the deciding
    /// controller may wait up to `wait_millis` for an append before replying.
    Read {
        /// Entries to read.
        query: Query,
        /// Longest wait for an append, bounded by `guest::MAX_DECISION_WAIT`.
        #[serde(default)]
        wait_millis: u64,
    },
    /// Store a snapshot; requires `Access::Append`.
    Snapshot(SnapshotRequest),
    /// Acquire, renew, or release the lease; requires `Access::Append`.
    Lease(LeaseRequest),
}

/// Authority reply to a guest's ledger operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum LedgerReply {
    /// Committed append.
    Appended(Appended),
    /// Committed entries.
    Page(Page),
    /// Committed snapshot.
    Snapshot(Snapshot),
    /// Current lease after the operation, if any.
    Lease(Option<Lease>),
}
