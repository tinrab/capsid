use std::collections::BTreeSet;

use capsid_core::{named_enum, range, units::SECOND_MS};
use serde::{Deserialize, Serialize};

use crate::{InstanceId, Name, Validate, error::Result, ledger::MAX_MAX_SHARDS, time::UnixMillis};

// The most a replica waits for its list to change. An open request doesn't
// prove that its program lives, so it asks again after this time.
pub const MAX_ASSIGNMENT_WAIT_MS: u64 = 3 * SECOND_MS;

pub(crate) const DEFAULT_FOLLOWERS: u16 = 1;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "LedgerShardRole"))]
    pub enum ShardRole {
        // Claims the shard whenever it doesn't have the claim. For a named
        // reader, which has no claims, it does the work with the entries.
        Hold = "hold",
        // Reads its entries, to take over soon.
        Follow = "follow",
    }
}

// What a replica asks for the shards that it should have.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerAssignmentRequest"))]
#[serde(deny_unknown_fields)]
pub struct AssignmentRequest {
    pub ledger: Name,

    // The version of the list it has; the answer waits for another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,

    // The shards whose state it has, so that it could hold them at once.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub ready: BTreeSet<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
}

impl Validate for AssignmentRequest {
    fn validate(&self) -> Result<()> {
        range::check("ready", self.ready.len(), 0..=MAX_MAX_SHARDS as usize)?;
        range::check(
            "wait_ms",
            self.wait_ms.unwrap_or_default(),
            0..=MAX_ASSIGNMENT_WAIT_MS,
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AssignedLedgerShard"))]
#[serde(deny_unknown_fields)]
pub struct AssignedShard {
    pub shard: u32,

    pub role: ShardRole,

    // How long to wait for the release of the replica that held it before,
    // which was asked to; it is claimed at once without this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_ms: Option<u64>,
}

// All shards of a ledger that a replica should have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AssignedLedgerShards"))]
#[serde(deny_unknown_fields)]
pub struct AssignedShards {
    pub version: String,

    pub shards: Vec<AssignedShard>,
}

// Which replicas of the workload that a ledger is assigned to have one of its
// shards.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "LedgerShardAssignment"))]
#[serde(deny_unknown_fields)]
pub struct Assignment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<InstanceId>,

    // Until when the holder waits for the release of the one before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_by: Option<UnixMillis>,

    // Since when the holder could have claimed the shard, and hasn't.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unclaimed_since: Option<UnixMillis>,

    // The follower that becomes the holder once it is ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<InstanceId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub followers: Vec<InstanceId>,

    // Those that were to hold it and didn't claim it, the last one last.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passed: Vec<InstanceId>,
}

impl Assignment {
    pub fn role(&self, instance: InstanceId) -> Option<ShardRole> {
        if self.holder == Some(instance) {
            Some(ShardRole::Hold)
        } else if self.followers.contains(&instance) {
            Some(ShardRole::Follow)
        } else {
            None
        }
    }
}
