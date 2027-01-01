use capsid_core::{Category, is_default, named_enum};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, RequestId,
    error::Result,
    ledger::{SnapshotRef, many::AppendOutcome, shard::check_text},
    time::UnixMillis,
};

// The most that the holder of a claim says of itself.
const MAX_CLAIM_BYTES: usize = 1024;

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

// Who holds a claim, with what it said of itself when it claimed, such as the
// address where it serves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claimant {
    // The entry of the claim.
    pub index: u64,

    pub writer: Writer,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
}

// Checks what a claim says of its holder.
pub fn check_claim_data(data: &str) -> Result<()> {
    check_text("what a claim says of its holder", data, MAX_CLAIM_BYTES)
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerEntryKind"))]
    pub enum EntryKind {
        Data = "data",
        Claim = "claim",
        Release = "release",
        // The shard's last entry.
        End = "end",
    }
}

// How a shard ended: the entry that says so, and the shards that follow it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerEnd"))]
#[serde(deny_unknown_fields)]
pub struct End {
    pub index: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub successors: Vec<u32>,
}

// What the log records with each entry's bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EntryHeader {
    pub index: u64,

    pub generation: u64,

    pub epoch: u64,

    // The entry of the claim that it was written under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<u64>,

    pub kind: EntryKind,

    pub writer: Writer,

    pub request_id: RequestId,

    pub committed_at: UnixMillis,

    pub size_bytes: u64,

    // The shards that follow the one that this entry ends.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub successors: Vec<u32>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Holder {
    pub writer: Writer,

    pub state: HolderState,

    // What it said of itself when it claimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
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

// The answer to a claim, a release, or an end: the new epoch and the entry's
// index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub epoch: u64,

    pub index: u64,

    pub generation: u64,
}

named_enum! {
    // What about the shard refused a write.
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
        // The shard ended, and its successors take over.
        Ended = "ended",
        // The shard follows another one, which hasn't ended with this one as a
        // successor.
        Parent = "parent",
        // The end names a shard that wasn't created to follow this one at the
        // claim's epoch.
        Successor = "successor",
        // The shard follows another one, and has no snapshot of its own yet.
        Snapshot = "snapshot",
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
        // The entry may be in the log, or get there.
        Unknown = "unknown",
    }
}

// Why a write failed, as its caller gets it. One that the shard's state refused
// has its cause, with where the shard stood then.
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

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<End>,

    // When the append rate lets the next one in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

impl WriteFailure {
    // One that says nothing of the shard's state. After a timeout or a fault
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
            ended: None,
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

    // The shard ended, so nothing follows after this entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<End>,

    pub entries: Vec<EntryHeader>,
}

// Where a shard stands, which a majority of its replicas confirmed.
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
    pub ended: Option<End>,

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

// One entry to append, and what its writer expects of the shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Append {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_next: Option<u64>,
}

// One call to a shard's sequencer, from a sandbox through its worker or from
// the operator. Entries and snapshot parts travel beside it as bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "call", rename_all = "snake_case", deny_unknown_fields)]
pub enum Call {
    // Entries to write in this order, with one sync, up to the first that isn't
    // taken. They follow, one body each.
    Append {
        writer: Writer,

        appends: Vec<Append>,
    },

    // What the holder says of itself follows as one body.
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

    // The shard's last entry, after which `successors` follow it.
    End {
        writer: Writer,

        request_id: RequestId,

        epoch: u64,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        expect_next: Option<u64>,

        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        successors: Vec<u32>,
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
    // copies a fork, and only while it is in progress; a shard that comes back
    // from a backup is filled in the same way.
    ImportSnapshot {
        index: u64,

        offset: u64,

        last: bool,

        epoch: u64,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        holder: Option<Claimant>,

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
    // What came of each entry of an append.
    Appended { outcomes: Vec<AppendOutcome> },

    Claimed(Claimed),

    // The write failed, for a reason that the sequencer knows.
    Failed(Box<WriteFailure>),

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
