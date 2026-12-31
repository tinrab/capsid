use std::{collections::BTreeSet, str::FromStr};

use capsid_core::{
    Category, is_default, named_enum, range, string_newtype,
    units::{MIB, MIB_PER_GIB, SECOND_MS},
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, LedgerId, NAME, Name, NodeId, ProjectId, RequestId, Validate,
    binding::{check_bindings, parse_binding},
    cluster::valid_key,
    error::{Error, Result},
    time::UnixMillis,
};

// Ledgers in the whole cluster.
pub const MAX_LEDGERS: u64 = 4096;

// The workers that keep a ledger's entries.
pub const REPLICAS: usize = 3;

// What one ledger may store, in MiB, unless its spec or the profile says
// otherwise, and the most a spec or a profile may allow.
pub const DEFAULT_MAX_MIB: u32 = 1024;

pub(crate) const MAX_MAX_MIB: u32 = 16 * MIB_PER_GIB;

pub(crate) const DEFAULT_ENTRY_KIB: u32 = 1024;

pub const MAX_ENTRY_KIB: u32 = 1024;

// Appends a second to one ledger.
pub const DEFAULT_APPEND_RATE: u32 = 200;

pub(crate) const MAX_APPEND_RATE: u32 = 10_000;

// One snapshot, in MiB.
pub(crate) const DEFAULT_SNAPSHOT_MIB: u32 = 256;

pub(crate) const MAX_SNAPSHOT_MIB: u32 = 4096;

// The snapshots a ledger keeps, with the entries since the oldest of them.
pub const DEFAULT_KEEP_SNAPSHOTS: u16 = 1;

const MAX_KEEP_SNAPSHOTS: u16 = 16;

// A snapshot of bucket objects: a JSON list of `SnapshotObject`s that the
// ledger keeps from being overwritten or deleted while it keeps the snapshot.
pub const SNAPSHOT_OBJECTS_TYPE: &str = "application/x-capsid-snapshot-objects";

const MAX_SNAPSHOT_OBJECTS: usize = 10_000;

// One page of a read: entries, and bytes of entries.
pub const MAX_PAGE_ENTRIES: usize = 1000;

pub const MAX_PAGE_BYTES: u64 = 4 * MIB;

// The most a read or an append waits.
pub const MAX_WAIT_MS: u64 = 30 * SECOND_MS;

// How long a retried write with the same request ID is answered from the
// first instead of written again. A trim keeps the entries of that time.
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

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerAccess"))]
    pub enum Access {
        Read = "read",
        #[default]
        Append = "append",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerBinding"))]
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
        let (name, access) = parse_binding(value)?;
        Ok(Self {
            name,
            access,
            ledger: None,
        })
    }
}

impl Binding {
    pub fn validate_all<'a>(bindings: impl IntoIterator<Item = &'a Self>) -> Result<()> {
        check_bindings("ledger", bindings.into_iter().map(|binding| &binding.name))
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

fn check_limits(max_mib: Option<u32>, keep_snapshots: Option<u16>) -> Result<()> {
    if let Some(keep) = keep_snapshots {
        range::check("keep_snapshots", keep, 1..=MAX_KEEP_SNAPSHOTS)?;
    }

    if let Some(mib) = max_mib {
        range::check("max_mib", mib, 1..=MAX_MAX_MIB)?;
    }
    Ok(())
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        check_limits(self.max_mib, self.keep_snapshots)?;
        if self.spread.as_deref().is_some_and(|key| !valid_key(key)) {
            return Err(Error::invalid("a ledger's spread names a label key"));
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum State {
        Active = "active",
        // Every worker that kept its entries was forgotten.
        Lost = "lost",
        Removed = "removed",
    }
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

    pub digest: ContentDigest,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Writer>,

    // The snapshot is a JSON list of `SnapshotObject`s.
    #[serde(default, skip_serializing_if = "is_default")]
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
            Error::invalid("a snapshot of objects is a JSON list").with_source(error)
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

// What the workers of a ledger said of its replicas since the controllers went
// back to an earlier state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Recovering {
    // The generation that the known replicas are of, from before the restore.
    pub generation: u64,

    // Those of them that know no newer one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub confirmed: Vec<NodeId>,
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

    // Its workers were lost, and a backup of the cluster is bringing it back;
    // until it has, every other call is refused.
    #[serde(default, skip_serializing_if = "is_default")]
    pub restoring: bool,

    // Why its sequencer doesn't start: acknowledged entries are missing, or
    // may be. It takes no calls until they are back or somebody accepts the
    // loss.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,

    // Somebody accepted the loss, and its sequencer goes on from what is left.
    #[serde(default, skip_serializing_if = "is_default")]
    pub reopening: bool,

    // Set by a restore of the controllers, until its workers say that these are
    // its newest replicas. It takes no calls before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovering: Option<Recovering>,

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
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerEntryKind"))]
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

    pub request_id: RequestId,

    pub committed_at: UnixMillis,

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

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum HolderState {
        Running = "running",
        Stopped = "stopped",
        Unknown = "unknown",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Holder {
    pub writer: Writer,

    pub state: HolderState,
}

// An append's answer, once a majority of the replicas hold the entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Appended {
    pub index: u64,

    pub epoch: u64,

    pub generation: u64,
}

// A claim's or a release's answer: the new epoch and the entry's index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub epoch: u64,

    pub index: u64,

    pub generation: u64,
}

named_enum! {
    // What about the ledger refused a write.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerCause"))]
    pub enum Cause {
        // The entry would get another index than the write expects.
        ExpectNext = "expect_next",
        // The write names another epoch than the claim's, or none.
        Epoch = "epoch",
        // Somebody else holds the claim.
        NotHolder = "not_holder",
        // Nobody holds the claim, so only a claim is taken.
        Released = "released",
        // The request ID belongs to another write of the last minute.
        RequestId = "request_id",
        // The index that the write expects was trimmed, so nobody can tell
        // whether an earlier try put it there.
        Trimmed = "trimmed",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Done {
        // This attempt wrote nothing, and nothing of it will turn up later.
        No = "no",
        // The entry may be in the ledger, or get there.
        Unknown = "unknown",
    }
}

// Why a write failed, as its caller gets it. One that the ledger's state
// refused has its cause, with where the ledger stood then.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerWriteFailure"))]
#[serde(deny_unknown_fields)]
pub struct WriteFailure {
    pub failure: Category,

    pub reason: String,

    pub done: Done,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Cause>,

    // The index that the next entry gets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Holder>,

    // When the append rate lets the next one in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

impl WriteFailure {
    // One that says nothing of the ledger's state. After a timeout or a fault
    // nobody knows whether the write was done; any other failure came before.
    pub fn new(failure: Category, reason: String) -> Self {
        let done = match failure {
            Category::TimedOut | Category::Internal => Done::Unknown,
            _ => Done::No,
        };
        Self {
            failure,
            reason,
            done,
            cause: None,
            next: None,
            epoch: None,
            holder: None,
            retry_after_ms: None,
        }
    }
}

// A page of a read; the entries' bytes follow as frames, one per header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PageHeader {
    pub next: u64,

    pub tail: u64,

    pub generation: u64,

    // The entry to read first is gone, and this snapshot has what it did. The
    // page has no entries, so a reader that doesn't look stands still.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trimmed: Option<SnapshotRef>,

    pub entries: Vec<EntryHeader>,
}

// Where a ledger stands, which a majority of its replicas confirmed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Tail {
    pub first: u64,

    pub next: u64,

    pub epoch: u64,

    pub generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Holder>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotRef>,

    pub stored_bytes: u64,

    pub max_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Trimmed {
    pub first: u64,

    pub generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

// What to change of a ledger; what is unset stays.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerSetRequest"))]
#[serde(deny_unknown_fields)]
pub struct SetRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mib: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_snapshots: Option<u16>,
}

impl Validate for SetRequest {
    fn validate(&self) -> Result<()> {
        if self == &Self::default() {
            return Err(Error::invalid("nothing to change"));
        }
        check_limits(self.max_mib, self.keep_snapshots)
    }
}

// One call to a ledger's sequencer, from a sandbox through its worker or
// from the operator. Entries and snapshot parts travel beside it as bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "call", rename_all = "snake_case", deny_unknown_fields)]
pub enum Call {
    // The entry follows as one body.
    Append {
        writer: Writer,

        request_id: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        expect_next: Option<u64>,
    },

    Claim {
        writer: Writer,

        request_id: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        expect_next: Option<u64>,
    },

    Release {
        writer: Writer,

        request_id: RequestId,

        epoch: u64,
    },

    Read {
        from: u64,

        limit: usize,

        #[serde(default)]
        wait_ms: u64,
    },

    Tail,

    // One part of a snapshot at `index`, which follows as one body; the last
    // part stores it.
    PutSnapshot {
        writer: Writer,

        request_id: RequestId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,

        index: u64,

        offset: u64,

        last: bool,

        #[serde(default, skip_serializing_if = "is_default")]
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
    // copies a fork, and only while it is in progress; a ledger that comes back
    // from a backup is filled in the same way.
    ImportSnapshot {
        index: u64,

        offset: u64,

        last: bool,

        epoch: u64,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        holder: Option<Writer>,

        #[serde(default, skip_serializing_if = "is_default")]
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
        request_id: RequestId,
    },

    Trim {
        writer: Writer,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,

        through: u64,
    },
}

impl Call {
    pub fn writes(&self) -> bool {
        !matches!(
            self,
            Self::Read { .. } | Self::Tail | Self::GetSnapshot { .. } | Self::Snapshots
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "answer", rename_all = "snake_case", deny_unknown_fields)]
pub enum Answer {
    Appended(Appended),

    Claimed(Claimed),

    // The write failed, for a reason that the sequencer knows.
    Failed(WriteFailure),

    // The entries of a copy were written, and `next` is the index after them.
    Imported { next: u64 },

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

    // The workers whose replica was found damaged since the last report, and
    // gets a new copy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub damaged: Vec<NodeId>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub appends: u64,

    #[serde(default, skip_serializing_if = "is_default")]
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

// A sequencer that doesn't start at `generation`, since acknowledged entries
// are missing or may be. It keeps trying.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerStopped {
    pub ledger: LedgerId,

    pub generation: u64,

    pub reason: String,
}
