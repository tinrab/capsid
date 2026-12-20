use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
};

use capsid_model::{
    NodeId, SharedAddressId,
    edge::addresses::{AddressSpec, BgpPassword},
};
use serde::{Deserialize, Serialize};

// What the daemon tells its helper once a second, whether or not it changed:
// the helper brings the host to it again each time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    // Sets this host apart from the other edges, as BIRD's router ID.
    pub identity: u32,

    // The edge's, which is the only one open at a shared address.
    pub port: u16,

    pub addresses: BTreeMap<SharedAddressId, Announcement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Announcement {
    pub spec: AddressSpec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<BgpPassword>,

    // Whether the edge can serve clients at the address now.
    pub serving: bool,

    // The edge that gets the packets of connections this one doesn't know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passes_to: Option<NodeId>,

    // The other edges, by the addresses to look for them at.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub others: BTreeMap<NodeId, BTreeSet<IpAddr>>,
}
