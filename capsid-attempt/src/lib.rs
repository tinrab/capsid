pub mod logs;
pub mod network;
pub mod private_network;

use capsid_egress::gateway;
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, PublishedPort,
    RuntimeMode, WorkloadId, checkpoint::RestoreSource, time::BootId,
};
use capsid_runtime::{DiskSource, LaunchSpec, Purpose, RuntimeConfig};
use serde::{Deserialize, Serialize};

use crate::network::NetworkOptions;

// The file in an attempt directory that holds a pool lease's deadline: the
// pool controller writes it, and the attempt's supervisor reads it.
pub const DEADLINE_FILE: &str = "pool-lease.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskClaimState {
    Unclaimed,

    Claimed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_context: Option<gateway::Context>,

    #[serde(default)]
    pub restore: Option<RestoreSource>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<capsid_protocol::workspace::RequiredMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<private_network::Context>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<WorkloadId>,

    #[serde(default)]
    pub purpose: Purpose,

    #[serde(default)]
    pub require_existing_disk: bool,

    #[serde(default)]
    pub network: NetworkOptions,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub spec: InstanceSpec,

    pub mode: RuntimeMode,

    pub runtime: RuntimeConfig,
}

impl SupervisorConfig {
    pub fn launch(&self) -> LaunchSpec<'_> {
        LaunchSpec {
            instance: self.instance,
            attempt: self.attempt,
            mode: self.mode,
            spec: &self.spec,
            runtime: &self.runtime,
            purpose: &self.purpose,
            network: capsid_runtime::guest_network(
                self.spec.egress,
                self.private_context.is_some(),
            ),
            disk: if self.restore.is_some() {
                DiskSource::Checkpoint
            } else if self.require_existing_disk {
                DiskSource::Existing
            } else if self.spec.template.is_some() {
                DiskSource::Template
            } else {
                DiskSource::Empty
            },
        }
    }

    pub fn host_ports(&self) -> &[PublishedPort] {
        // A publisher workload owns the host listeners of its instances.
        if self.publisher.is_none() {
            &self.spec.published_ports
        } else {
            &[]
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProcessState {
    NotStarted,

    Starting,

    Running { process: ProcessIdentity },

    Exited { code: Option<i32> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub schema_version: u32,

    pub attempt: AttemptId,

    pub host_boot_id: BootId,

    pub supervisor: ProcessIdentity,

    pub runtime: ProcessState,

    pub disk_claims: DiskClaimState,

    pub observed: ObservedState,
}

impl Snapshot {
    pub fn creation_uncertain(&self) -> bool {
        matches!(self.runtime, ProcessState::Starting)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StopIntent {
    pub requested_ms: u64,

    pub grace_ms: u64,
}
