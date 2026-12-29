use std::{num::NonZero, path::PathBuf};

use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, EgressPolicy, InstanceId, InstanceSpec, RuntimeMode, time::UnixMillis,
};
use capsid_protocol::boot::{self, BootConfig, Network, Platform};
use serde::{Deserialize, Serialize};

use crate::{
    Artifact, Error, Result,
    docker::Docker,
    firecracker::{self, Firecracker},
    gpu::Assignment,
    gvisor::Gvisor,
    host::Host,
};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Purpose {
    #[default]
    Application,

    Files {
        expires_at: UnixMillis,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskSource {
    Empty,

    Existing,

    Checkpoint,
}

// Host files a VM attempt boots from, resolved by its supervisor.
pub struct BootFiles {
    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,

    // Volume backing files in the order of the instance's mounts.
    pub volumes: Vec<PathBuf>,

    // Read-only disks of the dataset versions it reads, after the volumes.
    pub datasets: Vec<PathBuf>,
}

// What a runtime reads to prepare and start one attempt.
pub struct LaunchSpec<'a> {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub mode: RuntimeMode,

    pub spec: &'a InstanceSpec,

    pub runtime: &'a RuntimeConfig,

    pub purpose: &'a Purpose,

    pub network: Network,

    pub disk: DiskSource,

    pub gpus: Option<&'a Assignment>,
}

pub fn directory(state: &StateRoot, launch: &LaunchSpec<'_>) -> PathBuf {
    match launch.runtime {
        RuntimeConfig::Firecracker(_) => firecracker::directory(state, launch),
        RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => {
            state.instance(launch.instance).channel()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RuntimeConfig {
    Firecracker(Firecracker),

    Gvisor(Gvisor),

    Docker(Docker),

    Host(Host),
}

impl RuntimeConfig {
    pub fn firecracker(&self) -> Result<&Firecracker> {
        match self {
            Self::Firecracker(firecracker) => Ok(firecracker),
            Self::Gvisor(_) | Self::Docker(_) | Self::Host(_) => Err(Error::unsupported(
                "this operation requires a Firecracker instance",
            )),
        }
    }

    pub fn gvisor(&self) -> Result<&Gvisor> {
        match self {
            Self::Gvisor(gvisor) => Ok(gvisor),
            Self::Firecracker(_) | Self::Docker(_) | Self::Host(_) => Err(Error::unsupported(
                "this operation requires a gVisor instance",
            )),
        }
    }

    pub fn host(&self) -> Result<&Host> {
        match self {
            Self::Host(host) => Ok(host),
            Self::Firecracker(_) | Self::Gvisor(_) | Self::Docker(_) => Err(Error::unsupported(
                "this operation requires an instance of the host runtime",
            )),
        }
    }
}

pub(crate) fn boot_config(launch: &LaunchSpec<'_>, platform: Platform) -> Result<BootConfig> {
    let boot = BootConfig {
        attempt: launch.attempt,
        platform,
        purpose: match launch.purpose {
            Purpose::Application => boot::Purpose::Application,
            Purpose::Files { .. } => boot::Purpose::Files,
        },
        network: launch.network,
        tcp_ports: launch
            .spec
            .tcp_ports()?
            .into_iter()
            .map(NonZero::get)
            .collect(),
    };
    boot.validate()?;
    Ok(boot)
}

pub fn guest_network(egress: EgressPolicy, private: bool) -> Network {
    if egress != EgressPolicy::None {
        Network::Egress
    } else if private {
        Network::Private
    } else {
        Network::Isolated
    }
}
