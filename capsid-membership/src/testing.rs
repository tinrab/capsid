use capsid_cluster_protocol::Binding;

use crate::p2p::Origin;

pub type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

pub fn origin(binding: Binding) -> Origin {
    Origin(Some(binding))
}
