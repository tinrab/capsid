//! Node identity and observed host capacity, independent of cluster enrollment.

use serde::{Deserialize, Serialize};

use crate::domain::NodeId;

/// The selected standalone node. Capacity is an observation, not a reservation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Host memory promised to the configured peer runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_network: Option<cell_p2p::MemoryReservation>,
    /// Authenticated execution-scoped workspace streams with reserved control capacity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_data_version: Option<u32>,
    /// Attempt-bound control RPCs to a guest workspace storage service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_storage_version: Option<u32>,
    /// Private services supported by this configured local worker, absent when unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network_version: Option<u32>,
    /// Ephemeral managed environment delivery supported by this worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_environment_version: Option<u32>,
    /// Attempt grants and raw broker credential delivery over enrolled control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_egress_version: Option<u32>,
    /// Durable worker-owned local block volume lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_volume_version: Option<u32>,
    /// Configured worker data path, with explicit readiness for outbound connections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<Ingress>,
    /// Durable management boots, absent until the worker implements the lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_version: Option<u32>,
    /// Running-instance copy over attempt-bound worker channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_copy_version: Option<u32>,
    /// Attachment capability: 1 supports reverse channels; 4 adds TCP and peer proxy destinations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment_version: Option<u32>,
    /// Placement capabilities, absent on workers that predate scheduling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling: Option<Scheduling>,
    /// Optional accepted-intent transport supported by the running worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_version: Option<u32>,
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
    /// Runtime provided by this worker.
    pub runtime: String,
    /// Whether the worker explicitly runs without jailer containment.
    pub diagnostic_unjailed: bool,
    /// Host capacity observed while handling this inspection.
    pub capacity: Capacity,
}

/// An explicit host transport destination, independent of role and operation authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Destination {
    /// Dial an operator-selected TCP endpoint.
    Tcp {
        /// Concrete nonzero listener address.
        endpoint: std::net::SocketAddr,
    },
    /// Open a stream to a pinned peer through the local host runtime.
    Libp2p {
        /// Expected end-to-end Noise identity.
        peer: cell_p2p::PeerId,
    },
}

impl Destination {
    /// Reject ambiguous socket destinations before dialing or advertising them.
    pub fn validate(self) -> std::io::Result<()> {
        if let Self::Tcp { endpoint } = self
            && (endpoint.port() == 0
                || endpoint.ip().is_unspecified()
                || endpoint.ip().is_multicast())
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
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
        endpoint: std::net::SocketAddr,
    },
    /// Receive encrypted streams through an authenticated worker-initiated session.
    Outbound {
        /// Worker ingress protocol.
        version: u32,
        /// Enrolled proxy identity selected by the operator.
        relay: NodeId,
        /// Relay address dialed by clients and this worker.
        endpoint: std::net::SocketAddr,
        /// A live registration belongs to the current worker and controller session.
        connected: bool,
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
            Self::Direct { endpoint, .. } | Self::Outbound { endpoint, .. } => {
                Destination::Tcp { endpoint }
            }
            Self::Libp2p { peer, .. } => Destination::Libp2p { peer },
        }
    }
    /// Protocol understood by this configured data path.
    pub fn version(self) -> u32 {
        match self {
            Self::Direct { version, .. }
            | Self::Outbound { version, .. }
            | Self::Libp2p { version, .. } => version,
        }
    }

    /// TCP address when this route uses a socket destination.
    pub fn endpoint(self) -> Option<std::net::SocketAddr> {
        match self {
            Self::Direct { endpoint, .. } | Self::Outbound { endpoint, .. } => Some(endpoint),
            Self::Libp2p { .. } => None,
        }
    }

    /// Validate an explicit destination without treating its reachability as authority.
    pub fn validate(self) -> std::io::Result<()> {
        if let Some(endpoint) = self.endpoint() {
            crate::cluster::Endpoint::try_from(endpoint)?;
        }
        Ok(())
    }

    /// Enrolled relay identity when the worker uses an outbound path.
    pub fn relay(self) -> Option<NodeId> {
        match self {
            Self::Direct { .. } | Self::Libp2p { .. } => None,
            Self::Outbound { relay, .. } => Some(relay),
        }
    }

    /// Whether the process currently advertises a usable data path.
    pub fn available(self) -> bool {
        match self {
            Self::Direct { .. } => true,
            Self::Outbound { connected, .. } | Self::Libp2p { connected, .. } => connected,
        }
    }
}

/// Worker-owned placement configuration carried by ordered capacity reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduling {
    /// Explicit historical-attempt collection protocol supported by this worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_version: Option<u32>,
    /// Finite jobs and attempt completion retention supported by this worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs_version: Option<u32>,
    /// Protocol understood by the reporting worker.
    pub version: u32,
    /// Operator labels, compared exactly with workload requirements.
    pub labels: std::collections::BTreeMap<String, String>,
    /// Whether host prerequisites for public guest networking are available.
    pub public_egress: bool,
    /// Host memory charged per isolated VM in addition to guest RAM.
    pub overhead_mib: u64,
    /// Additional host memory charged for public networking.
    pub public_egress_mib: u64,
}

/// Reject unbounded or ambiguous operator label input before reporting it.
pub fn validate_labels(labels: &std::collections::BTreeMap<String, String>) -> std::io::Result<()> {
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
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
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
}
