mod boot;
mod monitor;
mod startup;

use std::{
    env,
    ffi::OsString,
    path::{Path, PathBuf},
    process,
};

pub use boot::supervise_attempt;
pub(crate) use monitor::capture;
use serde::{Deserialize, Serialize};

use crate::{
    checkpoint::restore::Intent,
    domain::{
        AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, PublishedPort,
        WorkloadId,
    },
    egress::gateway,
    netns::NetworkOptions,
    preparation::assets::Asset,
    runtime::{RuntimeConfig, docker, firecracker},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskClaimState {
    Unclaimed,

    Claimed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    Jailed,

    DiagnosticUnjailed,
}

impl RuntimeMode {
    pub fn selected(diagnostic_unjailed: bool) -> Self {
        if diagnostic_unjailed {
            Self::DiagnosticUnjailed
        } else {
            Self::Jailed
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Purpose {
    #[default]
    Application,

    Files {
        expires_ms: u64,

        runtime: Option<ManagementRuntime>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ManagementRuntime {
    pub kernel: Asset,
    pub runtime: Asset,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_context: Option<gateway::Context>,

    #[serde(default)]
    pub(crate) template: Option<crate::domain::TemplateId>,

    #[serde(default)]
    pub(crate) restore: Option<Intent>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<cell_protocol::workspace::RequiredMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<crate::private_network::Context>,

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

    pub host_boot_id: String,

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

pub fn runtime_dir(state: &Path, config: &SupervisorConfig) -> PathBuf {
    match &config.runtime {
        RuntimeConfig::Firecracker(_) => firecracker::directory(state, config),
        RuntimeConfig::Docker(_) => docker::channel_directory(state, config.instance),
    }
}

#[cfg(test)]
mod tests;
