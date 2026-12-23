use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_identity::PeerDigest;
use capsid_model::{AgentTag, NodeId, cluster::Endpoint};
use capsid_placement::node::{Ingress, NodeAddress};
use serde::{Deserialize, Serialize};

// The most workers one relay reports or is assigned.
pub const MAX_RELAY_WORKERS: usize = 1024;

// The proxy a controller chose to carry a direct attachment to a worker.
#[derive(Clone)]
pub struct Plan {
    pub proxy: NodeId,

    pub agent: AgentTag,

    pub peer: PeerDigest,

    pub destination: NodeAddress,

    pub worker: NodeId,

    pub epoch: NonZeroU64,
}

// A relay's report to the controller, and the workers the controller lets it reach.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayPoll {
    pub version: u32,

    pub agent: AgentTag,

    pub sequence: NonZeroU64,

    pub last_controller_epoch: u64,

    pub destination: NodeAddress,

    pub workers: BTreeMap<NodeId, Ingress>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayAssignment {
    pub version: u32,

    pub node: NodeId,

    pub epoch: NonZeroU64,

    pub workers: BTreeMap<NodeId, Ingress>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controllers: Vec<Endpoint>,
}
