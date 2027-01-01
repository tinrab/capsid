use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{is_default, named_enum, range};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    LedgerId, Name, NodeId, ProjectId, RequestId, ShardId,
    error::{Error, Result},
    ledger::{Assignment, Claimant, End, ShardReader},
    time::UnixMillis,
};

// The most shards that one request creates.
pub const MAX_NEW_SHARDS: usize = 64;

const MAX_NOTE_BYTES: usize = 1024;

const MAX_SNAPSHOT_OBJECTS: usize = 10_000;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerShardState"))]
    pub enum ShardState {
        Active = "active",
        // Every worker that kept its entries was forgotten.
        Lost = "lost",
        Removed = "removed",
    }
}

// The part of a shard's log that one generation's sequencer wrote, from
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

named_enum! {
    // Why a shard got a new generation.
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
    pub holder: Option<Claimant>,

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
        range::check("objects", objects.len(), 1..=MAX_SNAPSHOT_OBJECTS)?;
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

// The shard that a new one is to follow, and the epoch at which its holder
// means to end it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardParent"))]
#[serde(deny_unknown_fields)]
pub struct Parent {
    pub shard: u32,

    pub epoch: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "NewLedgerShard"))]
#[serde(deny_unknown_fields)]
pub struct NewShard {
    // What the program wants to know of the shard, such as its range of keys,
    // which Capsid doesn't read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Parent>,
}

impl NewShard {
    pub fn check_all(shards: &[Self]) -> Result<()> {
        range::check("shards", shards.len(), 1..=MAX_NEW_SHARDS)?;
        for shard in shards {
            if let Some(note) = &shard.note {
                check_text("a shard's note", note, MAX_NOTE_BYTES)?;
            }

            if shard.parent.is_some_and(|parent| parent.epoch == 0) {
                return Err(Error::invalid(
                    "only the holder of a shard's claim ends it, so its epoch is at least 1",
                ));
            }
        }
        Ok(())
    }
}

// Text that Capsid keeps for a program in the rows of shards.
pub(crate) fn check_text(what: &str, text: &str, max_bytes: usize) -> Result<()> {
    if text.len() > max_bytes || text.chars().any(char::is_control) {
        return Err(Error::invalid(format!(
            "{what} is at most {max_bytes} bytes of text without control characters"
        )));
    }
    Ok(())
}

// Shards to create in a ledger, all or none. The same request ID answers with
// the same shards for as long as they exist.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateShardsRequest {
    pub request_id: RequestId,

    pub shards: Vec<NewShard>,
}

// What the workers of a shard said of its replicas since the controllers went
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

// One sequence of a ledger's entries, and its chain: the sequencer and
// replicas of its newest generation, the replicas before it until the new ones
// hold the log, and where each generation's entries start and end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShard"))]
#[serde(deny_unknown_fields)]
pub struct Shard {
    // Names its files and its key on the workers. Programs see the number.
    pub id: ShardId,

    pub ledger: LedgerId,

    pub project: ProjectId,

    // The ledger's, which never changes.
    pub name: Name,

    // Counts up in the ledger, and is never used twice.
    pub number: u32,

    // The newest of the ledger when what `ListedShard` says of this one last
    // changed.
    pub version: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Parent>,

    // Its parent ended and named it, so it takes entries.
    #[serde(default, skip_serializing_if = "is_default")]
    pub opened: bool,

    // The request of a program that created it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,

    pub state: ShardState,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<End>,

    // Since when nobody needs it any more: it ended, and its successors have all
    // that was in it. It is removed a while later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unneeded_since: Option<UnixMillis>,

    // How often it was claimed, released, or ended, and who holds the claim.
    #[serde(default, skip_serializing_if = "is_default")]
    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Claimant>,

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

    // While the API copies the ledger from another, the last entry that it
    // copies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copied_through: Option<u64>,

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

    // Why it has no sequencer or keeps an old one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,

    pub moved_at: UnixMillis,
}

impl Shard {
    // What messages and events call it.
    pub fn label(&self) -> String {
        format!("{}/{}", self.name, self.number)
    }

    // Whether it takes entries as far as its parent goes, if it has one.
    pub fn is_open(&self) -> bool {
        self.parent.is_none() || self.opened
    }

    // Whether it is one of those that hold the ledger's state at the moment: it
    // didn't end, and doesn't wait for its parent to.
    pub fn is_current(&self) -> bool {
        self.is_open() && self.ended.is_none()
    }

    // Whether its state still begins with entries of its parent.
    pub fn needs_parent(&self) -> bool {
        self.parent.is_some() && self.snapshots.is_empty()
    }

    // Whether `node` keeps a replica, of this generation or the one before.
    pub fn keeps(&self, node: NodeId) -> bool {
        self.replicas.contains(&node) || self.previous.contains(&node)
    }
}

// How far a shard's log goes and what it takes, as its sequencer last reported.
// It is apart from the shard, since it changes with every append and nobody
// waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerPosition"))]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub generation: u64,

    pub first: u64,

    pub next: u64,

    pub stored_bytes: u64,

    pub at: UnixMillis,
}

// A shard as operators see it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardStatus"))]
#[serde(deny_unknown_fields)]
pub struct ShardStatus {
    pub shard: Shard,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<Position>,

    // Unset unless a service binds the ledger with `assign`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<Assignment>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub readers: Vec<ShardReader>,
}

// A shard as programs see it in the list of their ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "ListedLedgerShard"))]
#[serde(deny_unknown_fields)]
pub struct ListedShard {
    pub shard: u32,

    pub version: u64,

    pub state: ShardState,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Parent>,

    // Whether it takes entries: not before its parent ended and named it, nor
    // after its own end.
    pub writable: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<End>,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Claimant>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotRef>,
}

impl ListedShard {
    pub fn of(shard: &Shard) -> Self {
        Self {
            shard: shard.number,
            version: shard.version,
            state: shard.state,
            note: shard.note.clone(),
            parent: shard.parent,
            writable: shard.is_current(),
            ended: shard.ended.clone(),
            epoch: shard.epoch,
            holder: shard.holder.clone(),
            snapshot: shard.snapshots.last().cloned(),
        }
    }
}

// The shards of a ledger that changed after a version, by their versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardList"))]
#[serde(deny_unknown_fields)]
pub struct ShardList {
    // The one to ask after next.
    pub version: u64,

    // These are all there are, so any other shard is gone.
    #[serde(default, skip_serializing_if = "is_default")]
    pub all: bool,

    pub shards: Vec<ListedShard>,
}

// A shard as the leader tells the workers that follow its ledger, with where
// their sandboxes' calls go.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FollowedShard {
    pub id: ShardId,

    pub listed: ListedShard,

    pub generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer: Option<NodeId>,
}

impl FollowedShard {
    pub fn of(shard: &Shard) -> Self {
        Self {
            id: shard.id,
            listed: ListedShard::of(shard),
            generation: shard.generation,
            sequencer: shard.sequencer,
        }
    }
}

// The shards of a ledger that changed after the version a worker has, in the order
// of their versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardPage {
    // `Ledger::forgotten`: a worker whose version is older starts from 0.
    pub forgotten: u64,

    // `Ledger::next_shard`: any other shard below it was removed.
    pub next_shard: u32,

    pub shards: Vec<FollowedShard>,

    // There are others, of later versions.
    #[serde(default, skip_serializing_if = "is_default")]
    pub more: bool,
}

// The shards of a ledger as a worker last heard of them, by number, those that
// were removed included for as long as the leader knows them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FollowedLedger {
    pub forgotten: u64,

    pub next_shard: u32,

    pub shards: BTreeMap<u32, FollowedShard>,
}

impl FollowedLedger {
    // The newest version that is in it.
    pub fn version(&self) -> u64 {
        self.shards
            .values()
            .map(|shard| shard.listed.version)
            .fold(self.forgotten, u64::max)
    }

    // Takes the page that the leader gave for version `after`, and says after
    // which version the next one starts, unless this was the last.
    pub fn take(&mut self, after: u64, page: ShardPage) -> Option<u64> {
        self.next_shard = page.next_shard;
        if page.forgotten > self.forgotten {
            self.forgotten = page.forgotten;
            // A shard that this ledger still has may be gone without a word.
            if after > 0 && after < page.forgotten {
                self.shards.clear();
                return Some(0);
            }
        }

        let last = page.shards.last().map(|shard| shard.listed.version);
        for shard in page.shards {
            self.shards.insert(shard.listed.shard, shard);
        }

        let forgotten = self.forgotten;
        self.shards.retain(|_, shard| {
            shard.listed.state != ShardState::Removed || shard.listed.version > forgotten
        });
        last.filter(|_| page.more)
    }

    // What changed after version `after`, or everything if there is no telling
    // what did.
    pub fn since(&self, after: u64) -> ShardList {
        let all = after == 0 || after < self.forgotten;
        let mut shards: Vec<ListedShard> = self
            .shards
            .values()
            .map(|shard| &shard.listed)
            .filter(|listed| {
                if all {
                    listed.state != ShardState::Removed
                } else {
                    listed.version > after
                }
            })
            .cloned()
            .collect();
        shards.sort_by_key(|listed| listed.version);
        ShardList {
            version: self.version().max(after),
            all,
            shards,
        }
    }
}

// What a worker tells the leader of the shards it sequences: where each
// stands, and the appends it took since its last report. Only what changed is
// in it. A worker sends a report again with the same sequence number until the
// controller takes it, and the controller counts each sequence number of a
// worker once.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerReport {
    pub sequence: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shards: Vec<ShardUse>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardUse {
    pub shard: ShardId,

    pub generation: u64,

    pub first: u64,

    pub next: u64,

    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Claimant>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<End>,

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
pub struct ShardSettled {
    pub shard: ShardId,

    pub generation: u64,

    pub end: u64,
}

// A sequencer that doesn't start at `generation`, since acknowledged entries
// are missing or may be. It keeps trying.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardStopped {
    pub shard: ShardId,

    pub generation: u64,

    pub reason: String,
}
