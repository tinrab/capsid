use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_protocol::{ContentDigest, reason};
use serde::{Deserialize, Serialize};

use crate::{
    ClusterId, NodeId,
    error::{Error, Result},
    versions,
    volume::Volume,
};

// Tombstones remain in the catalogue. Refuse new allocations at the bound;
// never silently forget an identity merely to reclaim a slot.
pub const CAPACITY: u64 = 256;

pub const MAX_BYTES: usize = bytes_usize(512 * KIB);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub protocol: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub volumes: Vec<Volume>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub protocol: u32,

    pub digest: Option<ContentDigest>,

    pub volumes: Vec<Volume>,
}

pub fn digest(snapshot: &Snapshot) -> Result<ContentDigest> {
    let bytes = serde_json::to_vec(snapshot)?;
    if snapshot.protocol != versions::CLUSTER_PROTOCOL
        || len_u64(snapshot.volumes.len()) > CAPACITY
        || bytes.len() > MAX_BYTES
    {
        return Err(Error::invalid("unsupported or oversized volume catalogue"));
    }
    Ok(ContentDigest::of(&bytes))
}

pub fn same_allocation(left: &Volume, right: &Volume) -> bool {
    left.id == right.id
        && left.attempt == right.attempt
        && left.request_id == right.request_id
        && left.spec == right.spec
        && left.worker == right.worker
}

pub fn bounded_state(volume: &Volume) -> bool {
    match &volume.state {
        super::State::Failed { reason } => reason.chars().count() <= reason::MAX_CHARS,
        _ => true,
    }
}
