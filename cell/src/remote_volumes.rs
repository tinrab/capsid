//! Bounded complete storage intent, independent of application lifetimes.

use crate::versions;
use crate::{
    domain::{ClusterId, NodeId},
    volume::Volume,
};
use serde::{Deserialize, Serialize};
use std::io;

// Tombstones remain in the catalogue. Refuse new allocations at the bound;
// never silently forget an identity merely to reclaim a slot.
pub(crate) const CAPACITY: usize = 256;
pub(crate) const MAX_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub protocol: u32,
    pub cluster: ClusterId,
    pub node: NodeId,
    pub volumes: Vec<Volume>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Report {
    pub protocol: u32,
    pub digest: Option<String>,
    pub volumes: Vec<Volume>,
}

pub(crate) fn digest(snapshot: &Snapshot) -> io::Result<String> {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(snapshot)?;
    if snapshot.protocol != versions::CLUSTER
        || snapshot.volumes.len() > CAPACITY
        || bytes.len() > MAX_BYTES
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsupported or oversized volume catalogue",
        ));
    }
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(crate) fn same_allocation(left: &Volume, right: &Volume) -> bool {
    left.id == right.id
        && left.attempt == right.attempt
        && left.request_id == right.request_id
        && left.spec == right.spec
        && left.worker == right.worker
}

pub(crate) fn bounded_state(volume: &Volume) -> bool {
    match &volume.state {
        crate::volume::VolumeState::Failed { reason } => reason.chars().count() <= 256,
        _ => true,
    }
}
