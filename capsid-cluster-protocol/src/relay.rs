use std::num::NonZeroU64;

use capsid_identity::PeerDigest;
use capsid_model::{AgentTag, NodeId};
use capsid_store::node::NodeAddress;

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
