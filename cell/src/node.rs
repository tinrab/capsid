use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{Isolation, NodeId, Runtime},
    error::{Error, Result},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Execution,

    Attachments,

    DirectAttachments,

    RemoteCopy,

    Management,

    RemoteVolumes,

    WorkspaceStorage,

    WorkspaceData,

    PrivateNetworks,

    SecretEnvironment,

    RestrictedEgress,

    Gvisor,

    GvisorGpus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_network: Option<cell_p2p::MemoryReservation>,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<Capability>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<Ingress>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling: Option<Scheduling>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_error: Option<String>,

    pub id: NodeId,

    pub boot_id: String,

    pub architecture: String,

    pub operating_system: String,

    pub runtimes: BTreeSet<Runtime>,

    pub diagnostic_unjailed: bool,

    #[serde(default, skip_serializing_if = "crate::domain::is_default")]
    pub minimum_isolation: Isolation,

    pub capacity: Capacity,
}

impl Inspection {
    pub fn has(&self, capability: Capability) -> bool {
        self.capabilities.contains(&capability)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NodeAddress {
    Tcp { endpoint: SocketAddr },

    Libp2p { peer: cell_p2p::PeerId },
}

impl NodeAddress {
    pub fn validate(self) -> Result<()> {
        if let Self::Tcp { endpoint } = self
            && (endpoint.port() == 0
                || endpoint.ip().is_unspecified()
                || endpoint.ip().is_multicast())
        {
            return Err(Error::invalid(
                "host destination requires an explicit unicast address and nonzero port",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Ingress {
    Direct {
        version: u32,

        endpoint: SocketAddr,
    },

    Libp2p {
        version: u32,

        peer: cell_p2p::PeerId,

        connected: bool,
    },
}

impl Ingress {
    pub fn destination(self) -> NodeAddress {
        match self {
            Self::Direct { endpoint, .. } => NodeAddress::Tcp { endpoint },
            Self::Libp2p { peer, .. } => NodeAddress::Libp2p { peer },
        }
    }

    pub fn version(self) -> u32 {
        match self {
            Self::Direct { version, .. } | Self::Libp2p { version, .. } => version,
        }
    }

    pub fn endpoint(self) -> Option<SocketAddr> {
        match self {
            Self::Direct { endpoint, .. } => Some(endpoint),
            Self::Libp2p { .. } => None,
        }
    }

    pub fn validate(self) -> Result<()> {
        if let Some(endpoint) = self.endpoint() {
            crate::cluster::Endpoint::try_from(endpoint)?;
        }
        Ok(())
    }

    pub fn available(self) -> bool {
        match self {
            Self::Direct { .. } => true,
            Self::Libp2p { connected, .. } => connected,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduling {
    pub labels: BTreeMap<String, String>,

    pub public_egress: bool,

    pub overhead_mib: u64,

    pub public_egress_mib: u64,
}

pub fn validate_labels(labels: &BTreeMap<String, String>) -> Result<()> {
    if labels.len() > 32
        || labels.iter().any(|(key, value)| {
            key.is_empty()
                || key.len() > 63
                || value.is_empty()
                || value.len() > 127
                || !key
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-/".contains(&c))
                || value.chars().any(char::is_control)
        })
    {
        return Err(Error::invalid(
            "labels require at most 32 nonempty KEY=VALUE pairs; keys use letters, digits, . _ - /",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Capacity {
    pub logical_cpus: usize,

    pub memory_total_mib: u64,

    pub memory_available_mib: u64,

    pub storage_total_bytes: u64,

    pub storage_available_bytes: u64,

    #[serde(default)]
    pub gpus: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_tcp_destination_needs_a_unicast_address_and_port() -> Result {
        let valid = NodeAddress::Tcp {
            endpoint: "192.0.2.10:7000".parse()?,
        };
        assert!(valid.validate().is_ok());
        for endpoint in ["192.0.2.10:0", "0.0.0.0:7000", "224.0.0.1:7000"] {
            let address = NodeAddress::Tcp {
                endpoint: endpoint.parse()?,
            };
            assert!(address.validate().is_err(), "{endpoint}");
        }
        Ok(())
    }

    #[test]
    fn test_ingress_reports_its_destination_and_availability() -> Result {
        let endpoint: SocketAddr = "192.0.2.10:7000".parse()?;
        let direct = Ingress::Direct {
            version: 3,
            endpoint,
        };
        assert_eq!(direct.destination(), NodeAddress::Tcp { endpoint });
        assert_eq!(direct.endpoint(), Some(endpoint));
        assert_eq!(direct.version(), 3);
        assert!(direct.available());

        let peer = cell_p2p::PeerId::random();
        let relayed = Ingress::Libp2p {
            version: 4,
            peer,
            connected: false,
        };
        assert_eq!(relayed.destination(), NodeAddress::Libp2p { peer });
        assert_eq!(relayed.endpoint(), None);
        assert!(!relayed.available());
        Ok(())
    }

    #[test]
    fn test_labels_are_bounded_and_printable() {
        let label = |key: &str, value: &str| BTreeMap::from([(key.to_owned(), value.to_owned())]);
        assert!(validate_labels(&label("zone/a", "west-1")).is_ok());
        assert!(validate_labels(&label("", "west")).is_err());
        assert!(validate_labels(&label("zone", "")).is_err());
        assert!(validate_labels(&label("zone a", "west")).is_err());
        assert!(validate_labels(&label("zone", "we\nst")).is_err());
        assert!(validate_labels(&label(&"k".repeat(64), "west")).is_err());
        let many = (0..33)
            .map(|index| (format!("key{index}"), "value".to_owned()))
            .collect();
        assert!(validate_labels(&many).is_err());
    }
}
