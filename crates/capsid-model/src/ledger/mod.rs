mod assignment;
mod call;
mod many;
mod reader;
mod shard;

use std::str::FromStr;

use capsid_core::{
    is_default, named_enum, range, string_newtype,
    units::{MIB, MIB_PER_GIB, SECOND_MS},
};
use serde::{Deserialize, Serialize};

pub use self::{
    assignment::{
        AssignedShard, AssignedShards, Assignment, AssignmentRequest, MAX_ASSIGNMENT_WAIT_MS,
        ShardRole,
    },
    call::{
        Answer, Append, Appended, Call, Cause, Claimant, Claimed, Done, End, EntryHeader,
        EntryKind, Holder, HolderState, PageHeader, Tail, Trimmed, WriteFailure, Writer,
        check_claim_data,
    },
    many::{
        AppendOutcome, AppendTo, MAX_REQUEST_SHARDS, ReadFrom, ReadOutcome, ReadRequest,
        ShardAppend, ShardFailure, ShardRead, ShardTail, TailOutcome, TailRequest, check_appends,
    },
    reader::{Reader, ReaderPosition, ReaderReport, ShardReader},
    shard::{
        CreateShardsRequest, FollowedLedger, FollowedShard, LedgerReport, ListedShard,
        MAX_NEW_SHARDS, NewShard, Parent, Position, Recovering, Segment, SegmentReason, Shard,
        ShardList, ShardPage, ShardSettled, ShardState, ShardStatus, ShardStopped, ShardUse,
        SnapshotObject, SnapshotRef,
    },
};
use crate::{
    LedgerId, NAME, Name, ProjectId, RequestId, Validate,
    binding::{check_bindings, parse_binding},
    cluster::valid_key,
    error::{Error, Result},
    workload::MAX_REPLICAS,
};

// Ledgers in the whole cluster.
pub const MAX_LEDGERS: u64 = 4096;

// Shards in the whole cluster.
pub const MAX_CLUSTER_SHARDS: u64 = 16_384;

// Shards that a ledger may have at a time, unless its spec says otherwise, and
// the most that a spec may allow.
pub const DEFAULT_MAX_SHARDS: u32 = 256;

pub(crate) const MAX_MAX_SHARDS: u32 = 8192;

// The workers that keep a shard's entries.
pub const REPLICAS: usize = 3;

// What one shard may store, in MiB, unless its ledger's spec or the profile
// says otherwise, and the most a spec or a profile may allow.
pub const DEFAULT_MAX_MIB: u32 = 1024;

pub(crate) const MAX_MAX_MIB: u32 = 16 * MIB_PER_GIB;

// The part of what a shard may store that its named readers keep from being
// trimmed, unless its ledger says otherwise.
const HOLD_DIVISOR: u32 = 4;

pub(crate) const DEFAULT_ENTRY_KIB: u32 = 1024;

pub const MAX_ENTRY_KIB: u32 = 1024;

// Appends a second to one shard.
pub const DEFAULT_APPEND_RATE: u32 = 200;

pub(crate) const MAX_APPEND_RATE: u32 = 10_000;

// One snapshot, in MiB.
pub(crate) const DEFAULT_SNAPSHOT_MIB: u32 = 256;

pub(crate) const MAX_SNAPSHOT_MIB: u32 = 4096;

// The snapshots a shard keeps, with the entries since the oldest of them.
pub const DEFAULT_KEEP_SNAPSHOTS: u16 = 1;

const MAX_KEEP_SNAPSHOTS: u16 = 16;

// A snapshot of bucket objects: a JSON list of `SnapshotObject`s that the
// shard keeps from being overwritten or deleted while it keeps the snapshot.
pub const SNAPSHOT_OBJECTS_TYPE: &str = "application/x-capsid-snapshot-objects";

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

    // The name of the service that binds it as a reader. Trims wait until the
    // reader has said that it doesn't need the entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reader: Option<Name>,

    // Capsid says which replica of the service holds each shard, and which
    // follow it.
    #[serde(default, skip_serializing_if = "is_default")]
    pub assign: bool,

    // How many replicas follow each shard beside its holder.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followers: Option<u16>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<LedgerId>,
}

impl FromStr for Binding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, access) = parse_binding(value)?;
        Ok(Self::new(name, access))
    }
}

impl Binding {
    pub fn new(name: Name, access: Access) -> Self {
        Self {
            name,
            access,
            reader: None,
            assign: false,
            followers: None,
            ledger: None,
        }
    }

    pub fn followers(&self) -> u16 {
        self.followers.unwrap_or(assignment::DEFAULT_FOLLOWERS)
    }

    // Refuses what only the replicas of a service can have.
    pub fn check_outside_service<'a>(bindings: impl IntoIterator<Item = &'a Self>) -> Result<()> {
        for binding in bindings {
            if binding.assign {
                return Err(Error::invalid(
                    "the shards of a ledger are assigned only to the replicas of a service",
                ));
            }

            if binding.reader.is_some() {
                return Err(Error::invalid("only a service is a ledger's named reader"));
            }
        }
        Ok(())
    }

    pub fn validate_all<'a>(bindings: impl IntoIterator<Item = &'a Self>) -> Result<()> {
        let bindings: Vec<_> = bindings.into_iter().collect();
        check_bindings("ledger", bindings.iter().map(|binding| &binding.name))?;
        for binding in bindings {
            if binding.reader.is_some() && binding.access != Access::Read {
                return Err(Error::invalid(format!(
                    "a named reader of ledger {} binds it with access = \"read\"",
                    binding.name
                )));
            }

            if binding.assign && binding.access == Access::Read && binding.reader.is_none() {
                return Err(Error::invalid(format!(
                    "ledger {} is assigned to replicas that neither append to it nor are its named reader",
                    binding.name
                )));
            }

            if binding.followers.is_some() && !binding.assign {
                return Err(Error::invalid(format!(
                    "followers of ledger {} require assign = true",
                    binding.name
                )));
            }

            range::check("followers", binding.followers(), 0..=MAX_REPLICAS)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // How many shards it starts with; one when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<u32>,

    // How many it may have at a time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_shards: Option<u32>,

    // What each shard may store, snapshots included; the profile's default
    // when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mib: Option<u32>,

    // What named readers keep from being trimmed of each shard; a quarter of
    // what it may store when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_mib: Option<u32>,

    // A worker label key, such as `zone`: the replicas of a shard go to
    // distinct values of it first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_snapshots: Option<u16>,
}

fn check_limits(
    max_shards: Option<u32>,
    max_mib: Option<u32>,
    hold_mib: Option<u32>,
    keep_snapshots: Option<u16>,
) -> Result<()> {
    if let Some(shards) = max_shards {
        range::check("max_shards", shards, 1..=MAX_MAX_SHARDS)?;
    }

    if let Some(keep) = keep_snapshots {
        range::check("keep_snapshots", keep, 1..=MAX_KEEP_SNAPSHOTS)?;
    }

    if let Some(mib) = max_mib {
        range::check("max_mib", mib, 1..=MAX_MAX_MIB)?;
    }

    if let Some(mib) = hold_mib {
        range::check("hold_mib", mib, 1..=MAX_MAX_MIB)?;
    }
    Ok(())
}

impl Spec {
    // One with every default.
    pub fn new(name: Name) -> Self {
        Self {
            name,
            shards: None,
            max_shards: None,
            max_mib: None,
            hold_mib: None,
            spread: None,
            keep_snapshots: None,
        }
    }

    pub fn shards(&self) -> u32 {
        self.shards.unwrap_or(1)
    }

    pub fn max_shards(&self) -> u32 {
        self.max_shards.unwrap_or(DEFAULT_MAX_SHARDS)
    }
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        check_limits(
            self.max_shards,
            self.max_mib,
            self.hold_mib,
            self.keep_snapshots,
        )?;
        range::check("shards", self.shards(), 1..=self.max_shards())?;
        if self.spread.as_deref().is_some_and(|key| !valid_key(key)) {
            return Err(Error::invalid("a ledger's spread names a label key"));
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerState"))]
    pub enum State {
        Active = "active",
        Removed = "removed",
    }
}

// The limits that every shard of a ledger has, and what the ledger's own
// record says of its shards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    pub id: LedgerId,

    pub project: ProjectId,

    pub name: Name,

    pub max_shards: u32,

    pub max_mib: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_mib: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<String>,

    pub keep_snapshots: u16,

    pub state: State,

    // The number that the next shard gets.
    pub next_shard: u32,

    // The newest version of the shards whose records are gone. A list that
    // starts before it misses that they were removed.
    #[serde(default, skip_serializing_if = "is_default")]
    pub forgotten: u64,

    // Set while the ledger is being copied from another; every call but the
    // copy's is refused until it is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<LedgerId>,
}

impl Ledger {
    pub fn max_bytes(&self) -> u64 {
        u64::from(self.max_mib) * MIB
    }

    // A slow reader mustn't be able to fill a shard, or the writer waits for it.
    pub fn check_hold(&self) -> Result<()> {
        if self.hold_mib.is_some_and(|hold| hold >= self.max_mib) {
            return Err(Error::invalid(
                "what a shard keeps for readers is less than what it may store",
            ));
        }
        Ok(())
    }

    // What a shard keeps for the named readers that are behind.
    pub fn hold_bytes(&self) -> u64 {
        self.hold_mib.map_or_else(
            || self.max_bytes() / u64::from(HOLD_DIVISOR),
            |mib| u64::from(mib) * MIB,
        )
    }
}

// A ledger with what its shards add up to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerStatus {
    pub ledger: Ledger,

    pub shards: u32,

    // Those that take no calls, since their workers are gone or changing.
    pub waiting: u32,

    pub stored_bytes: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub readers: Vec<Reader>,
}

// A new ledger named `name` with what the ledger named in the route held, each
// shard through its tail. `at` is another end for a ledger with one shard.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ForkRequest {
    pub request_id: RequestId,

    pub name: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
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
    pub max_shards: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mib: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_mib: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_snapshots: Option<u16>,
}

impl Validate for SetRequest {
    fn validate(&self) -> Result<()> {
        if self == &Self::default() {
            return Err(Error::invalid("nothing to change"));
        }
        check_limits(
            self.max_shards,
            self.max_mib,
            self.hold_mib,
            self.keep_snapshots,
        )
    }
}
