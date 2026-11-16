use std::{
    collections::{BTreeSet, HashMap},
    io,
    str::FromStr,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use uuid::Uuid;

use crate::domain::{AttemptId, InstanceId, LedgerId, RequestId};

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

pub const MAX_LEASE_MILLIS: u64 = 10 * 60 * 1000;

pub const MAX_BINDINGS: usize = 16;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,

    #[serde(default)]
    pub limits: Limits,
}

impl Spec {
    pub fn validate(&self) -> io::Result<()> {
        validate_name(&self.name)?;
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

    pub committed_millis: u64,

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
pub struct RemoveRequest {
    pub request_id: RequestId,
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
    pub fn encoded(&self) -> io::Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&self.data).map_err(io::Error::other)?;
        if bytes.len() > MAX_ENTRY_BYTES {
            return Err(invalid("ledger entry exceeds 64 KiB"));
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    Read,

    Append,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub name: String,

    pub access: Access,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<LedgerId>,
}

impl FromStr for Binding {
    type Err = io::Error;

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub index: u64,

    pub writer: Writer,

    pub committed_millis: u64,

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
    pub fn encoded(&self) -> io::Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&self.data).map_err(io::Error::other)?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(invalid("ledger snapshot exceeds 1 MiB"));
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

    pub expires_millis: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseRequest {
    pub ttl_millis: u64,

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
        wait_millis: u64,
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
