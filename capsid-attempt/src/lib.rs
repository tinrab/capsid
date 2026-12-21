mod channel;
pub mod keys;
pub mod lease;
pub mod logs;
pub mod network;
pub mod private_network;
mod process;

use capsid_egress::gateway;
use capsid_error::Result;
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, ProjectId, PublishedPort,
    RuntimeMode, WorkloadId,
    checkpoint::RestoreSource,
    time::{BootId, UnixMillis},
};
use capsid_protocol::workspace::RequiredMount;
use capsid_runtime::{
    DiskSource, LaunchSpec, Purpose, RuntimeConfig, gpu::Assignment, guest_network,
};
use serde::{Deserialize, Serialize};

pub use channel::{local_channel, supervisor_config};

use crate::network::NetworkOptions;
pub use crate::process::{ProcessState, run_recorded, spawn_recorded};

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

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<RestoreSource>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<RequiredMount>,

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

    // The speed of its network, each way, in a second.
    pub network_mib: u32,

    pub project: ProjectId,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub spec: InstanceSpec,

    // The attempt stops then, as `capsid stop` would stop it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_ends: Option<UnixMillis>,

    pub mode: RuntimeMode,

    pub runtime: RuntimeConfig,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpus: Option<Assignment>,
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
            network: guest_network(self.spec.egress, self.private_context.is_some()),
            disk: if self.restore.is_some() {
                DiskSource::Checkpoint
            } else if self.require_existing_disk {
                DiskSource::Existing
            } else {
                DiskSource::Empty
            },
            gpus: self.gpus.as_ref(),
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

    // Whether the supervisor that wrote this snapshot still runs on this boot.
    pub fn live(&self, boot: &BootId) -> Result<bool> {
        Ok(self.host_boot_id == *boot && capsid_host::process_is_live(&self.supervisor)?)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StopIntent {
    pub requested_at: UnixMillis,

    pub grace_ms: u64,
}
