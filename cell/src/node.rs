//! Node identity and observed host capacity, independent of cluster enrollment.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Error, ErrorKind, Result},
    net::SocketAddr,
};

use serde::{Deserialize, Serialize};

use crate::domain::{Isolation, NodeId, Runtime};

/// One feature a node supports in its current configuration and runtime mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    /// Accepted-intent execution transport.
    Execution,
    /// Reverse attachment channels for exec, logs, and copy.
    Attachments,
    /// TCP attachments and delegated proxy destinations through worker ingress.
    DirectAttachments,
    /// Running-instance copy over attempt-bound channels.
    RemoteCopy,
    /// Durable management boots for stopped-instance operations.
    Management,
    /// Worker-owned local block volumes.
    RemoteVolumes,
    /// Attempt-bound control RPCs to a workspace storage service.
    WorkspaceStorage,
    /// Execution-scoped workspace data streams.
    WorkspaceData,
    /// Private service networks.
    PrivateNetworks,
    /// Ephemeral managed environment delivery.
    SecretEnvironment,
    /// Restricted egress through an authenticated network authority.
    RestrictedEgress,
    /// Docker instances under gVisor, with a runtime that passed its probe.
    Gvisor,
    /// GPUs for Docker instances under gVisor, through `nvproxy`.
    GvisorGpus,
}

/// The selected standalone node. Capacity is an observation, not a reservation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Host memory promised to the configured peer runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_network: Option<cell_p2p::MemoryReservation>,
    /// Features this node can execute. Every role is built from one version of Cell.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<Capability>,
    /// Configured worker data path, with explicit readiness for outbound connections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<Ingress>,
    /// Placement capabilities, absent on workers that predate scheduling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling: Option<Scheduling>,
    /// Most recent execution-channel failure while host reporting remains live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_error: Option<String>,
    /// Stable across controller restarts and controller-only restoration.
    pub id: NodeId,
    /// Current Linux kernel boot identity, distinct from persistent node identity.
    pub boot_id: String,
    /// Architecture understood by the local image runtime, such as `x86_64`.
    pub architecture: String,
    /// Worker operating system.
    pub operating_system: String,
    /// Runtimes this worker can execute.
    pub runtimes: BTreeSet<Runtime>,
    /// Whether the worker explicitly runs without jailer containment.
    pub diagnostic_unjailed: bool,
    /// The weakest isolation this worker accepts for Docker instances.
    #[serde(default, skip_serializing_if = "Isolation::is_standard")]
    pub minimum_isolation: Isolation,
    /// Host capacity observed while handling this inspection.
    pub capacity: Capacity,
}

impl Inspection {
    /// Whether this node advertises a capability.
    pub fn has(&self, capability: Capability) -> bool {
        self.capabilities.contains(&capability)
    }
}

/// An explicit host transport destination, independent of role and operation authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Destination {
    /// Dial an operator-selected TCP endpoint.
    Tcp {
        /// Concrete nonzero listener address.
        endpoint: SocketAddr,
    },
    /// Open a stream to a pinned peer through the local host runtime.
    Libp2p {
        /// Expected end-to-end Noise identity.
        peer: cell_p2p::PeerId,
    },
}

impl Destination {
    /// Reject ambiguous socket destinations before dialing or advertising them.
    pub fn validate(self) -> Result<()> {
        if let Self::Tcp { endpoint } = self
            && (endpoint.port() == 0
                || endpoint.ip().is_unspecified()
                || endpoint.ip().is_multicast())
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "host destination requires an explicit unicast address and nonzero port",
            ));
        }
        Ok(())
    }
}

/// Worker data reachability, independent of guest egress and application permissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Ingress {
    /// Accept authenticated connections at the worker's own private address.
    Direct {
        /// Worker ingress protocol.
        version: u32,
        /// Explicit worker listener address.
        endpoint: SocketAddr,
    },
    /// Receive authenticated worker streams through the optional host peer runtime.
    Libp2p {
        /// Worker ingress protocol.
        version: u32,
        /// Enrolled persistent worker peer identity.
        peer: cell_p2p::PeerId,
        /// The owning peer runtime is available to receive streams.
        connected: bool,
    },
}

impl Ingress {
    /// Capture the transport destination for one authorized operation.
    pub fn destination(self) -> Destination {
        match self {
            Self::Direct { endpoint, .. } => Destination::Tcp { endpoint },
            Self::Libp2p { peer, .. } => Destination::Libp2p { peer },
        }
    }
    /// Protocol understood by this configured data path.
    pub fn version(self) -> u32 {
        match self {
            Self::Direct { version, .. } | Self::Libp2p { version, .. } => version,
        }
    }

    /// TCP address when this route uses a socket destination.
    pub fn endpoint(self) -> Option<SocketAddr> {
        match self {
            Self::Direct { endpoint, .. } => Some(endpoint),
            Self::Libp2p { .. } => None,
        }
    }

    /// Validate an explicit destination without treating its reachability as authority.
    pub fn validate(self) -> Result<()> {
        if let Some(endpoint) = self.endpoint() {
            crate::cluster::Endpoint::try_from(endpoint)?;
        }
        Ok(())
    }

    /// Whether the process currently advertises a usable data path.
    pub fn available(self) -> bool {
        match self {
            Self::Direct { .. } => true,
            Self::Libp2p { connected, .. } => connected,
        }
    }
}

/// Worker-owned placement configuration carried by ordered capacity reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduling {
    /// Operator labels, compared exactly with workload requirements.
    pub labels: BTreeMap<String, String>,
    /// Whether host prerequisites for public guest networking are available.
    pub public_egress: bool,
    /// Host memory charged per isolated VM in addition to guest RAM.
    pub overhead_mib: u64,
    /// Additional host memory charged for public networking.
    pub public_egress_mib: u64,
}

/// Reject unbounded or ambiguous operator label input before reporting it.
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
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "labels require at most 32 nonempty KEY=VALUE pairs; keys use letters, digits, . _ - /",
        ));
    }
    Ok(())
}

/// Live host measurements. Scheduling must still perform final local admission.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Capacity {
    /// Logical CPUs available to this worker process.
    pub logical_cpus: usize,
    /// Host physical memory, in MiB.
    pub memory_total_mib: u64,
    /// Kernel estimate of currently available host memory, in MiB.
    pub memory_available_mib: u64,
    /// Total size of the filesystem holding node state, in bytes.
    pub storage_total_bytes: u64,
    /// Free bytes available to the worker identity on that filesystem.
    pub storage_available_bytes: u64,
    /// GPUs Docker can attach to containers.
    #[serde(default)]
    pub gpus: usize,
}
