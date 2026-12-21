use std::{collections::BTreeSet, str::FromStr};

use capsid_core::{
    named_enum, string_newtype,
    units::{MIB, SECOND_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, LedgerId, NAME, Name, NodeId, ProjectId, RequestId, Validate,
    cluster::valid_key,
    error::{Error, Result},
    time::UnixMillis,
};

pub const MAX_BINDINGS: usize = 16;

// Ledgers in the whole cluster.
pub const MAX_LEDGERS: u64 = 4096;

// The workers that keep a ledger's entries.
pub const REPLICAS: usize = 3;

// What one ledger may store, in MiB, unless its spec or the profile says
// otherwise, and the most a spec or a profile may allow.
pub const DEFAULT_MAX_MIB: u32 = 1024;

pub const MAX_MAX_MIB: u32 = 16 * 1024;

// One append: entries, and bytes of entries.
pub const MAX_BATCH_ENTRIES: usize = 1000;

pub const DEFAULT_BATCH_KIB: u32 = 1024;

pub const MAX_BATCH_KIB: u32 = 1024;

// Appends a second to one ledger.
pub const DEFAULT_APPEND_RATE: u32 = 200;

pub const MAX_APPEND_RATE: u32 = 10_000;

// One snapshot, in MiB.
pub const DEFAULT_SNAPSHOT_MIB: u32 = 256;

pub const MAX_SNAPSHOT_MIB: u32 = 4096;

// The snapshots a ledger keeps, with the entries since the oldest of them.
pub const DEFAULT_KEEP_SNAPSHOTS: u16 = 1;

pub const MAX_KEEP_SNAPSHOTS: u16 = 16;

// A snapshot of bucket objects: a JSON list of `SnapshotObject`s that the
// ledger keeps from being overwritten or deleted while it keeps the snapshot.
pub const SNAPSHOT_OBJECTS_TYPE: &str = "application/x-capsid-snapshot-objects";

pub const MAX_SNAPSHOT_OBJECTS: usize = 10_000;

// One page of a read: entries, and bytes of entries.
pub const MAX_PAGE_ENTRIES: usize = 1000;

pub const MAX_PAGE_BYTES: u64 = 4 * MIB;

// The most a read or an append waits.
pub const MAX_WAIT_MS: u64 = 30 * SECOND_MS;

// How long a retried write with the same request ID is answered from the
// first instead of written again.
pub const DEDUPE_WINDOW_MS: u64 = 60 * SECOND_MS;

// How long a worker must have been silent before its ledgers move.
pub const LEDGER_GONE_MS: u64 = 6 * SECOND_MS;

// The part of a snapshot one message carries.
pub const SNAPSHOT_PART_BYTES: u64 = 4 * MIB;

// The longest ledger message between workers or on an operator's channel: a
// page of entries or a part of a snapshot, and its framing.
pub const MAX_MESSAGE_BYTES: u64 = 8 * MIB;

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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Access {
    Read,

    Append,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // What the ledger may store, snapshots included; the profile's default
    // when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mib: Option<u32>,

    // A worker label key, such as `zone`: the replicas go to distinct values
    // of it first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_snapshots: Option<u16>,
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        if self
            .keep_snapshots
            .is_some_and(|keep| !(1..=MAX_KEEP_SNAPSHOTS).contains(&keep))
        {
            return Err(Error::invalid(format!(
                "a ledger keeps 1 to {MAX_KEEP_SNAPSHOTS} snapshots"
            )));
        }

        if self
            .max_mib
            .is_some_and(|mib| !(1..=MAX_MAX_MIB).contains(&mib))
        {
            return Err(Error::invalid(format!(
                "a ledger stores 1 to {MAX_MAX_MIB} MiB"
            )));
        }

        if self.spread.as_deref().is_some_and(|key| !valid_key(key)) {
            return Err(Error::invalid("a ledger's spread names a label key"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum State {
    Active,

    Removed,
}

// The part of a ledger's log that one generation's sequencer wrote, from
// `first` through `end`; the newest has no end yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub generation: u64,

    pub sequencer: NodeId,

    pub first: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
}

// An application's snapshot of its state after every entry through `index`,
// and the claim as of that index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotRef {
    pub index: u64,

    pub size_bytes: u64,

    pub digest: String,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Writer>,

    // The snapshot is a JSON list of `SnapshotObject`s.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub objects: bool,
}

// A bucket object that a snapshot names, at the ETag it had.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotObject {
    pub bucket: Name,

    pub key: String,

    pub etag: String,
}

impl SnapshotObject {
    // Reads and checks a snapshot's list of objects.
    pub fn parse_list(body: &[u8]) -> Result<Vec<Self>> {
        let objects: Vec<Self> = serde_json::from_slice(body).map_err(|error| {
            Error::invalid(format!("a snapshot of objects is a JSON list: {error}"))
        })?;
        if objects.is_empty() || objects.len() > MAX_SNAPSHOT_OBJECTS {
            return Err(Error::invalid(format!(
                "a snapshot names 1 to {MAX_SNAPSHOT_OBJECTS} objects"
            )));
        }

        let mut seen = BTreeSet::new();
        for object in &objects {
            if object.key.is_empty() || object.etag.is_empty() {
                return Err(Error::invalid(
                    "each object of a snapshot names its bucket, key, and etag",
                ));
            }

            if !seen.insert((&object.bucket, &object.key)) {
                return Err(Error::invalid(format!(
                    "a snapshot names object {}/{} twice",
                    object.bucket, object.key
                )));
            }
        }
        Ok(objects)
    }
}

// A ledger that is a copy of `source` as it was through index `at`, while
// the API copies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Fork {
    pub source: LedgerId,

    pub at: u64,
}

// A new ledger named `name` with what the ledger named in the route held
// through `at`, its tail when unset.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ForkRequest {
    pub request_id: RequestId,

    pub name: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
}

// What the sequencer of a ledger last told the controller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Reported {
    pub generation: u64,

    pub next: u64,

    pub first: u64,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Writer>,

    pub stored_bytes: u64,

    pub at: UnixMillis,
}

// A ledger and its chain: the sequencer and replicas of its newest
// generation, the replicas before it until the new ones hold the log, and
// where each generation's entries start and end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    pub id: LedgerId,

    pub project: ProjectId,

    pub name: Name,

    pub max_mib: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<String>,

    pub keep_snapshots: u16,

    pub state: State,

    pub generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replicas: Vec<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segments: Vec<Segment>,

    // The snapshots kept, oldest first, as the sequencer last reported.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshots: Vec<SnapshotRef>,

    // Set while the ledger is being copied from another; every call but the
    // copy's is refused until it is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<Fork>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported: Option<Reported>,

    // Why the ledger has no sequencer or keeps an old one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,

    pub moved_at: UnixMillis,
}

impl Ledger {
    pub fn stored_bytes(&self) -> u64 {
        self.reported
            .as_ref()
            .map_or(0, |reported| reported.stored_bytes)
    }

    pub fn max_bytes(&self) -> u64 {
        u64::from(self.max_mib) * MIB
    }

    // Whether `node` keeps a replica, of this generation or the one before.
    pub fn keeps(&self, node: NodeId) -> bool {
        self.replicas.contains(&node) || self.previous.contains(&node)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Writer {
    Operator,

    Attempt {
        instance: InstanceId,

        attempt: AttemptId,
    },
}

impl Writer {
    // Who a retry is recognized from: the instance, so a restarted attempt's
    // retry counts as the same writer's.
    pub fn retrying(&self) -> Option<InstanceId> {
        match self {
            Self::Operator => None,
            Self::Attempt { instance, .. } => Some(*instance),
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum EntryKind {
        Data = "data",
        Claim = "claim",
        Release = "release",
    }
}

// What the log records with each entry's bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EntryHeader {
    pub index: u64,

    pub generation: u64,

    pub epoch: u64,

    pub kind: EntryKind,

    pub writer: Writer,

    pub request: RequestId,

    pub committed_ms: u64,

    pub size_bytes: u64,
}

named_enum! {
    // Why a ledger got a new generation.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum SegmentReason {
        // It had no sequencer yet.
        Assign = "assign",
        // The sequencer's worker was out of contact for `LEDGER_GONE_MS`.
        Failover = "failover",
        // The sequencer's worker, or a replica's, was draining.
        Drain = "drain",
        // The sequencer stayed and a replica changed.
        Replace = "replace",
        // The operator forgot the sequencer's worker.
        Forget = "forget",
        // A fault moved it.
        Fault = "fault",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum HolderState {
    Running,

    Stopped,

    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Holder {
    pub writer: Writer,

    pub state: HolderState,
}

// An append's answer, once a majority of the replicas hold the batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Appended {
    pub start: u64,

    pub end: u64,

    pub tail: u64,

    pub epoch: u64,
}

// A claim's or a release's answer: the new epoch and the entry's index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub epoch: u64,

    pub index: u64,
}

// A page of a read; the entries' bytes follow as frames, one per header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PageHeader {
    pub next: u64,

    pub tail: u64,

    // Set when the read started below the trim point: the entries start
    // after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotRef>,

    pub entries: Vec<EntryHeader>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Tail {
    pub first: u64,

    pub next: u64,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Holder>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Trimmed {
    pub first: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

// One call to a ledger's sequencer, from a sandbox through its worker or
// from the operator. Entries and snapshot parts travel beside it as bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "call", rename_all = "snake_case", deny_unknown_fields)]
pub enum Call {
    // The entries follow, one body each.
    Append {
        writer: Writer,

        request: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        expect_next: Option<u64>,
    },

    Claim {
        writer: Writer,

        request: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        expect_next: Option<u64>,
    },

    Release {
        writer: Writer,

        request: RequestId,

        epoch: u64,
    },

    Read {
        from: u64,

        limit: usize,

        #[serde(default)]
        wait_ms: u64,
    },

    Tail {
        #[serde(default)]
        linearizable: bool,
    },

    // One part of a snapshot at `index`, which follows as one body; the last
    // part stores it.
    PutSnapshot {
        writer: Writer,

        request: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,

        index: u64,

        offset: u64,

        last: bool,

        #[serde(default, skip_serializing_if = "capsid_core::is_default")]
        objects: bool,
    },

    // The snapshot at `index`, or the latest, from `offset`.
    GetSnapshot {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        index: Option<u64>,

        offset: u64,
    },

    // The snapshots kept, oldest first.
    Snapshots,

    // A part of the snapshot that starts a fork's empty log at `index`, with
    // the claim as of that index; the last part stores it. Only the operator
    // copies a fork, and only while it is in progress.
    ImportSnapshot {
        index: u64,

        offset: u64,

        last: bool,

        epoch: u64,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        holder: Option<Writer>,

        #[serde(default, skip_serializing_if = "capsid_core::is_default")]
        objects: bool,
    },

    // Entries of the source, with their stamps, at the fork's next indexes;
    // their bytes follow, one body each.
    ImportEntries {
        entries: Vec<EntryHeader>,
    },

    // The release by the operator that ends a fork's copy, so it starts
    // unclaimed.
    FinishImport {
        request: RequestId,
    },

    Trim {
        writer: Writer,

        request: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,

        through: u64,
    },
}

impl Call {
    pub fn writes(&self) -> bool {
        !matches!(
            self,
            Self::Read { .. } | Self::Tail { .. } | Self::GetSnapshot { .. } | Self::Snapshots
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "answer", rename_all = "snake_case", deny_unknown_fields)]
pub enum Answer {
    Appended(Appended),

    Claimed(Claimed),

    // The entries' bytes follow, one body each.
    Page(PageHeader),

    Tail(Tail),

    // A part of a snapshot was written; the last part answers `Snapshot`.
    Part { offset: u64 },

    Snapshot(SnapshotRef),

    // The bytes from `offset` follow as one body.
    SnapshotPart { snapshot: SnapshotRef, offset: u64 },

    Snapshots { snapshots: Vec<SnapshotRef> },

    Trimmed(Trimmed),
}

// What a worker tells the leader of the ledgers it sequences: where each
// stands, and the appends it took since its last report. A worker sends a
// report again with the same sequence number until the controller takes it,
// and the controller counts each sequence number of a worker once.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerReport {
    pub sequence: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<LedgerUse>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerUse {
    pub ledger: LedgerId,

    pub generation: u64,

    pub first: u64,

    pub next: u64,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Writer>,

    pub stored_bytes: u64,

    // The snapshots the sequencer's replica keeps, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshots: Vec<SnapshotRef>,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub appends: u64,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub append_bytes: u64,
}

// A new sequencer aligned a majority of its replicas: the generations before
// it wrote the log through `end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerSettled {
    pub ledger: LedgerId,

    pub generation: u64,

    pub end: u64,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;
    use crate::testing::valid_name;

    #[test]
    fn test_spec_bounds_its_size_and_names_a_label_key() {
        let spec = |max_mib: Option<u32>, spread: Option<&str>| Spec {
            name: valid_name("orders"),
            max_mib,
            spread: spread.map(str::to_owned),
            keep_snapshots: None,
        };
        assert!(spec(None, None).validate().is_ok());
        assert!(spec(Some(MAX_MAX_MIB), Some("zone")).validate().is_ok());
        assert!(spec(Some(0), None).validate().is_err());
        assert!(spec(Some(MAX_MAX_MIB + 1), None).validate().is_err());
        assert!(spec(None, Some("not a key")).validate().is_err());
        for (keep, valid) in [
            (1, true),
            (MAX_KEEP_SNAPSHOTS, true),
            (0, false),
            (17, false),
        ] {
            let kept = Spec {
                keep_snapshots: Some(keep),
                ..spec(None, None)
            };
            assert_eq!(kept.validate().is_ok(), valid, "{keep}");
        }
    }

    #[test]
    fn test_a_snapshot_of_objects_names_each_object_once() -> Result {
        let list = br#"[{"bucket":"pages","key":"a/1","etag":"\"ab\""},{"bucket":"pages","key":"a/2","etag":"cd"}]"#;
        assert_eq!(SnapshotObject::parse_list(list)?.len(), 2);
        for bad in [
            &b"[]"[..],
            b"{}",
            br#"[{"bucket":"pages","key":"","etag":"ab"}]"#,
            br#"[{"bucket":"pages","key":"a","etag":"ab"},{"bucket":"pages","key":"a","etag":"cd"}]"#,
            br#"[{"bucket":"pages","key":"a","etag":"ab","size":1}]"#,
        ] {
            assert!(SnapshotObject::parse_list(bad).is_err());
        }
        Ok(())
    }

    #[test]
    fn test_calls_and_answers_name_their_kind() -> Result {
        let call = Call::Claim {
            writer: Writer::Operator,
            request: RequestId::new(),
            expect_next: Some(3),
        };
        let encoded = serde_json::to_value(&call)?;
        assert_eq!(encoded["call"], "claim");
        assert_eq!(serde_json::from_value::<Call>(encoded)?, call);
        assert!(call.writes());
        assert!(!Call::Tail { linearizable: true }.writes());

        let answer = Answer::Claimed(Claimed { epoch: 2, index: 3 });
        let encoded = serde_json::to_value(answer.clone())?;
        assert_eq!(encoded["answer"], "claimed");
        assert_eq!(serde_json::from_value::<Answer>(encoded)?, answer);
        Ok(())
    }
}
