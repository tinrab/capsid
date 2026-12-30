use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{AuthorityEpoch, ClusterId, NodeId, time::UnixMillis};

pub const SNAPSHOT_FORMAT: u32 = 3;

// The clear part of a snapshot file: what it holds and the keys that open
// the rest, each sealed so that only the cluster's root key opens them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotHeader {
    pub format: u32,

    // The release that made it, which can restore it.
    pub release: String,

    pub id: Uuid,

    pub cluster: ClusterId,

    // The authority history the snapshot belongs to; a restore keeps it.
    pub authority: AuthorityEpoch,

    // Which restore of that history it was made after.
    pub era: u64,

    // The controller that made it, and its member number in the group.
    pub controller: NodeId,

    pub member: u64,

    // The replicated entry both databases are at.
    pub index: u64,

    pub schema: u32,

    pub created_at: UnixMillis,

    // The key that encrypts the payload, sealed by the root key.
    #[serde(with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data_key: Vec<u8>,

    // The root key sealed by the cluster's seal file, so a restore can open
    // it with the file alone; empty when the keyring has no file seal.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "capsid_core::encoding"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub root_seal: Vec<u8>,
}
