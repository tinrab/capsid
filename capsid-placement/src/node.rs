use std::{collections::BTreeSet, net::SocketAddr, num::NonZeroU8};

use capsid_core::{len_u64, named_enum};
use capsid_model::{
    ARCHITECTURE, Error, NodeId, OPERATING_SYSTEM, Result, Runtime, RuntimeMode,
    certificate::{EdgeTls, MAX_COVERED_NAMES},
    checkpoint::Compatibility,
    cluster::{Endpoint, Labels},
    edge::{
        Entrance,
        addresses::{AddressReport, MAX_ADDRESSES},
    },
    gpu::Gpu,
    time::{BootId, UnixMillis},
    versions,
};
use serde::{Deserialize, Serialize};

use crate::reservation::EGRESS_AUTHORITY_MEMORY_MIB;

const MIN_SCHEDULING_OVERHEAD_MIB: u64 = 128;

const MAX_LOGICAL_CPUS: usize = 4096;

// Most sandboxes wait for a model, a person, or a network most of the time.
pub const DEFAULT_CPU_OVERCOMMIT: NonZeroU8 = NonZeroU8::MIN.saturating_add(3);

pub const MAX_CPU_OVERCOMMIT: u8 = 64;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub enum Capability {
        Execution = "execution",
        Attachments = "attachments",
        DirectAttachments = "direct_attachments",
        RemoteCopy = "remote_copy",
        Management = "management",
        Volumes = "volumes",
        WorkspaceStorage = "workspace_storage",
        WorkspaceData = "workspace_data",
        PrivateNetworks = "private_networks",
        RestrictedEgress = "restricted_egress",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    // What a checkpoint must have been captured with to restore here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<Compatibility>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_network: Option<capsid_p2p::MemoryReservation>,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<Capability>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<Ingress>,

    // It runs an edge, which serves once an operator lets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge: Option<Entrance>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_tls: Option<EdgeTls>,

    // Of an edge that may have shared addresses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_addresses: Option<AddressReport>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling: Option<Scheduling>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_error: Option<String>,

    pub id: NodeId,

    pub boot_id: BootId,

    pub architecture: String,

    pub operating_system: String,

    pub runtimes: BTreeSet<Runtime>,

    // The fingerprint of the worker's guest asset bundle, which shows an
    // operator when hosts run different guest code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guest_assets: Option<String>,

    pub mode: RuntimeMode,

    pub capacity: Capacity,

    // Up to when the worker has reported every attempt that ended, by its own
    // clock; usage is billed up to then.
    pub settled_at: UnixMillis,
}

impl Report {
    pub fn has(&self, capability: Capability) -> bool {
        self.capabilities.contains(&capability)
    }

    // Whether the worker can hold volumes for instances of `runtime`.
    pub fn stores(&self, runtime: Runtime) -> bool {
        self.has(Capability::Volumes) && self.runtimes.contains(&runtime)
    }

    pub fn validate(&self, peer_networking: bool) -> Result<()> {
        let capacity = &self.capacity;
        let peer_ingress = matches!(self.ingress, Some(Ingress::Libp2p { .. }));
        let reservation_valid = match self.peer_network {
            Some(reservation) => reservation.fits(capacity.memory_total_mib),
            None => !peer_networking && !peer_ingress,
        };
        if !reservation_valid {
            return Err(Error::invalid(
                "invalid or missing peer networking memory reservation",
            ));
        }

        if let Some(scheduling) = &self.scheduling
            && (scheduling.overhead_mib < MIN_SCHEDULING_OVERHEAD_MIB
                || scheduling.overhead_mib > capacity.memory_total_mib
                || scheduling.public_egress_mib > capacity.memory_total_mib
                || scheduling.gpu_headroom_percent > 100)
        {
            return Err(Error::invalid("invalid worker scheduling budget"));
        }

        if let Some(tls) = &self.edge_tls {
            if self.edge.is_none() {
                return Err(Error::invalid("only an edge reports its TLS"));
            }

            if tls.covered.len() > MAX_COVERED_NAMES {
                return Err(Error::invalid(format!(
                    "an edge reports at most {MAX_COVERED_NAMES} names of its own certificates"
                )));
            }
        }

        if let Some(addresses) = &self.edge_addresses {
            if self.edge.is_none() {
                return Err(Error::invalid("only an edge reports shared addresses"));
            }

            if len_u64(addresses.len()) > MAX_ADDRESSES {
                return Err(Error::invalid(format!(
                    "an edge reports at most {MAX_ADDRESSES} shared addresses"
                )));
            }
        }

        if !self.native_platform()
            || self.runtimes.is_empty()
            || capacity.logical_cpus == 0
            || capacity.logical_cpus > MAX_LOGICAL_CPUS
            || capacity.vcpus < len_u64(capacity.logical_cpus)
            || capacity.vcpus
                > len_u64(capacity.logical_cpus).saturating_mul(u64::from(MAX_CPU_OVERCOMMIT))
            || capacity.memory_total_mib == 0
            || capacity.memory_available_mib > capacity.memory_total_mib
            || capacity.storage_total_bytes == 0
            || capacity.storage_available_bytes > capacity.storage_total_bytes
            || capacity.checkpoint_free_bytes > capacity.checkpoint_total_bytes
        {
            return Err(Error::invalid(
                "invalid or unsupported worker capacity report",
            ));
        }
        Ok(())
    }

    pub(crate) fn native_platform(&self) -> bool {
        self.architecture == ARCHITECTURE && self.operating_system == OPERATING_SYSTEM
    }

    pub fn serves_ingress(&self) -> bool {
        self.ingress.is_some_and(|ingress| {
            ingress.available()
                && ingress.version() == versions::CLUSTER_PROTOCOL
                && ingress.validate().is_ok()
        })
    }

    pub fn serves_private_networks(&self) -> bool {
        self.has(Capability::PrivateNetworks) && self.serves_ingress()
    }

    // What the worker spends on each instance beside its memory. One without a
    // scheduling budget takes no instances; what it still runs counts at the
    // least that a budget may say.
    pub fn overhead_mib(&self) -> u64 {
        self.scheduling
            .as_ref()
            .map_or(MIN_SCHEDULING_OVERHEAD_MIB, |scheduling| {
                scheduling.overhead_mib
            })
    }

    // What the worker spends on the network of an instance that has one.
    pub fn network_mib(&self) -> u64 {
        self.scheduling
            .as_ref()
            .map_or(0, |scheduling| scheduling.public_egress_mib)
    }

    pub(crate) fn egress_authority_memory_mib(&self) -> u64 {
        if self.has(Capability::RestrictedEgress) {
            EGRESS_AUTHORITY_MEMORY_MIB
        } else {
            0
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NodeAddress {
    Tcp { endpoint: SocketAddr },

    Libp2p { peer: capsid_p2p::PeerId },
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
    // Only the worker's own host reaches it, over a socket in its state
    // directory.
    Local {
        version: u32,
    },

    Direct {
        version: u32,

        endpoint: SocketAddr,
    },

    Libp2p {
        version: u32,

        peer: capsid_p2p::PeerId,

        connected: bool,
    },
}

impl Ingress {
    // Where other hosts reach it.
    pub fn destination(self) -> Option<NodeAddress> {
        match self {
            Self::Local { .. } => None,
            Self::Direct { endpoint, .. } => Some(NodeAddress::Tcp { endpoint }),
            Self::Libp2p { peer, .. } => Some(NodeAddress::Libp2p { peer }),
        }
    }

    pub fn version(self) -> u32 {
        match self {
            Self::Local { version }
            | Self::Direct { version, .. }
            | Self::Libp2p { version, .. } => version,
        }
    }

    pub fn endpoint(self) -> Option<SocketAddr> {
        match self {
            Self::Direct { endpoint, .. } => Some(endpoint),
            Self::Local { .. } | Self::Libp2p { .. } => None,
        }
    }

    pub fn validate(self) -> Result<()> {
        if let Some(endpoint) = self.endpoint() {
            Endpoint::try_from(endpoint)?;
        }
        Ok(())
    }

    pub fn available(self) -> bool {
        match self {
            Self::Local { .. } | Self::Direct { .. } => true,
            Self::Libp2p { connected, .. } => connected,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduling {
    pub labels: Labels,

    // Only an instance that tolerates every one of these runs here.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub taints: Labels,

    pub public_egress: bool,

    pub overhead_mib: u64,

    pub public_egress_mib: u64,

    // How much of its CPUs and memory work without a GPU leaves to its GPUs.
    #[serde(default)]
    pub gpu_headroom_percent: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub logical_cpus: usize,

    // The vCPUs it may promise, which can be more than it has.
    pub vcpus: u64,

    pub memory_total_mib: u64,

    pub memory_available_mib: u64,

    pub storage_total_bytes: u64,

    pub storage_available_bytes: u64,

    // What checkpoints may take on the host, and what of it is free.
    pub checkpoint_total_bytes: u64,

    pub checkpoint_free_bytes: u64,

    #[serde(default)]
    pub gpus: Vec<Gpu>,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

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
        assert_eq!(direct.destination(), Some(NodeAddress::Tcp { endpoint }));
        assert_eq!(direct.endpoint(), Some(endpoint));
        assert_eq!(direct.version(), 3);
        assert!(direct.available());

        let peer = capsid_p2p::PeerId::random();
        let relayed = Ingress::Libp2p {
            version: 4,
            peer,
            connected: false,
        };
        assert_eq!(relayed.destination(), Some(NodeAddress::Libp2p { peer }));
        assert_eq!(relayed.endpoint(), None);
        assert!(!relayed.available());

        let local = Ingress::Local { version: 5 };
        assert_eq!(local.destination(), None);
        assert!(local.available());
        Ok(())
    }
}
