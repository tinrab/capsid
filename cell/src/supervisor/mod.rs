mod boot;
pub(crate) mod checkpoint;
mod monitor;
pub(crate) mod snapshot;
mod startup;

use std::{env, ffi::OsString, process};

pub(crate) use boot::run as run_supervisor;
use cell_egress::gateway;
use cell_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, PublishedPort,
    RuntimeMode, WorkloadId, checkpoint::RestoreSource, time::BootId,
};
use cell_vmm::{DiskSource, LaunchSpec, Purpose, RuntimeConfig};
pub(crate) use monitor::capture;
use serde::{Deserialize, Serialize};

use crate::{netns::NetworkOptions, private_network};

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
    pub(crate) template: Option<cell_model::TemplateId>,

    #[serde(default)]
    pub(crate) restore: Option<RestoreSource>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<cell_protocol::workspace::RequiredMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<private_network::Context>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<WorkloadId>,

    #[serde(default)]
    pub(crate) purpose: Purpose,

    #[serde(default)]
    pub(crate) require_existing_disk: bool,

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
            network: cell_vmm::guest_network(self.spec.egress, self.private_context.is_some()),
            disk: if self.restore.is_some() {
                DiskSource::Checkpoint
            } else if self.require_existing_disk {
                DiskSource::Existing
            } else if self.template.is_some() {
                DiskSource::Template
            } else {
                DiskSource::Empty
            },
        }
    }

    pub(crate) fn host_ports(&self) -> &[PublishedPort] {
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

pub(crate) fn unit_environment() -> Vec<OsString> {
    let mut arguments = vec![OsString::from(format!(
        "--property=NetworkNamespacePath=/proc/{}/ns/net",
        process::id()
    ))];
    for (name, value) in env::vars_os() {
        let forwarded = name.to_str().is_some_and(|name| {
            matches!(name, "PATH" | "SSL_CERT_FILE" | "SSL_CERT_DIR") || name.starts_with("CELL_")
        });
        if forwarded {
            let mut argument = OsString::from("--setenv=");
            argument.push(&name);
            argument.push("=");
            argument.push(&value);
            arguments.push(argument);
        }
    }
    arguments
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
    pub(crate) fn creation_uncertain(&self) -> bool {
        matches!(self.runtime, ProcessState::Starting)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StopIntent {
    pub requested_ms: u64,

    pub grace_ms: u64,
}

#[cfg(test)]
mod tests;
