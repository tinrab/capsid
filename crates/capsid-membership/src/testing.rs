use capsid_cluster_protocol::Binding;

use crate::p2p::Origin;

pub fn origin(binding: Binding) -> Origin {
    Origin(Some(binding))
}
