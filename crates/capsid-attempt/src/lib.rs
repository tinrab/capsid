mod channel;
pub mod keys;
pub mod lease;
pub mod logs;
pub mod network;
pub mod private_network;
mod process;

use std::collections::BTreeMap;

use capsid_core::is_default;
use capsid_egress::gateway;
use capsid_error::{Error, Result};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, ProjectId, PublishedPort, RuntimeMode,
    VolumeId, WorkloadId,
    checkpoint::RestoreSource,
    time::{BootId, UnixMillis},
    versions,
};
use capsid_protocol::workspace::RequiredMount;
use capsid_runtime::{
    DiskSource, LaunchSpec, Purpose, RuntimeConfig, firecracker::VmFiles, gpu::Assignment,
    guest_network,
};
use serde::{Deserialize, Serialize};

pub use channel::local_channel;

use crate::network::NetworkOptions;
pub use crate::process::{ProcessState, run_recorded, spawn_recorded};

capsid_core::named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum DiskClaimState {
        Unclaimed = "unclaimed",
        Claimed = "claimed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorConfig {
    // For an attempt whose network Capsid governs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress: Option<gateway::Context>,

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

    // The sizes in MiB that the files of volumes get before it starts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub growing: BTreeMap<VolumeId, u64>,

    #[serde(default)]
    pub network: NetworkOptions,

    // The speed of its network, each way, in a second.
    pub network_mib: u32,

    pub project: ProjectId,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub spec: InstanceSpec,

    // How many changes of the instance it has. The worker writes it anew for
    // later ones.
    #[serde(default, skip_serializing_if = "is_default")]
    pub changes: u64,

    // The attempt stops then, as `capsid stop` would stop it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_ends_at: Option<UnixMillis>,

    pub mode: RuntimeMode,

    pub runtime: RuntimeConfig,

    // What a VM runs from, which the worker chose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_files: Option<VmFiles>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpus: Option<Assignment>,
}

impl SupervisorConfig {
    // The configuration an attempt was launched with. Not found means that none
    // was written on this host, or that its files are gone.
    pub fn load(root: &StateRoot, attempt: AttemptId) -> Result<Self> {
        let config: Self = capsid_host::read_json(&root.attempt(attempt).supervisor())?;
        if config.attempt != attempt {
            return Err(Error::corrupt(
                "the supervisor configuration names another attempt",
            ));
        }
        Ok(config)
    }

    pub fn vm_files(&self) -> Result<&VmFiles> {
        self.vm_files
            .as_ref()
            .ok_or_else(|| Error::internal("the attempt has no files for a VM"))
    }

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
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub schema_version: u32,

    pub attempt: AttemptId,

    pub supervisor: ProcessOnBoot,

    pub runtime: ProcessState,

    pub disk_claims: DiskClaimState,

    pub observed: ObservedState,
}

capsid_host::versioned!(Snapshot => versions::STATE_RECORD);

impl Snapshot {
    // What the attempt's supervisor wrote last, or nothing before its first
    // report.
    pub fn load(root: &StateRoot, attempt: AttemptId) -> Result<Option<Self>> {
        let path = root.attempt(attempt).status();
        let Some(snapshot) = capsid_host::read_record_optional::<Self>(&path)? else {
            return Ok(None);
        };
        if snapshot.attempt != attempt {
            return Err(Error::corrupt(
                "the supervisor snapshot names another attempt",
            ));
        }
        Ok(Some(snapshot))
    }

    pub fn creation_uncertain(&self) -> bool {
        matches!(self.runtime, ProcessState::Starting)
    }

    // Whether the supervisor or the runtime it started still runs.
    pub fn live(&self, boot: &BootId) -> Result<bool> {
        Ok(self.supervisor.is_live(boot)?
            || (self.supervisor.boot == *boot && self.runtime.is_live()?))
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopIntent {
    pub requested_at: UnixMillis,

    pub grace_ms: u64,

    // The host goes down; nobody asked the sandbox to stop.
    pub by_host: bool,
}
