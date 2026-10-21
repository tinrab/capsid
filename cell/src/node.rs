//! Node identity and observed host capacity, independent of cluster enrollment.

use serde::{Deserialize, Serialize};

use crate::domain::NodeId;

/// The selected standalone node. Capacity is an observation, not a reservation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Private services supported by this configured local worker, absent when unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network_version: Option<u32>,
    /// Ephemeral managed environment delivery supported by this worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_environment_version: Option<u32>,
    /// Durable worker-owned local block volume lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_volume_version: Option<u32>,
    /// Private worker data listener, present only while direct service ingress is available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<Ingress>,
    /// Durable management boots, absent until the worker implements the lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_version: Option<u32>,
    /// Running-instance copy over attempt-bound worker channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_copy_version: Option<u32>,
    /// Attachment capability: 1 supports reverse channels; 2 also supports direct proxy transport.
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

/// Private worker data endpoint for service ingress and direct attachments.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ingress {
    /// Protocol understood by this listener.
    pub version: u32,
    /// Explicit operator-selected private address. Controllers validate it before use.
    pub endpoint: std::net::SocketAddr,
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
