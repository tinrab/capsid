mod channel;
pub mod docker;
mod drivers;
pub mod firecracker;

use std::{
    fmt,
    path::{Path, PathBuf},
    process::{Child, ExitStatus},
};

use cell_model::{AttemptId, EgressPolicy, InstanceId, InstanceSpec, RuntimeMode};
use cell_protocol::boot::{self, BootConfig, Network, Platform};
pub use channel::Channel;
pub(crate) use channel::{CopyOpening, DeadlineStream, attached, label};
pub use docker::Docker;
pub(crate) use drivers::DockerDriver;
pub use drivers::Drivers;
pub use firecracker::Firecracker;
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    image::{Artifact, ManagementRuntime},
};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskSource {
    Empty,

    Template,

    Existing,

    Checkpoint,
}

// Host files a VM attempt boots from, resolved by its supervisor.
pub(crate) struct BootFiles {
    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,

    // Volume backing files in the order of the instance's mounts.
    pub volumes: Vec<PathBuf>,
}

// What a runtime reads to prepare and start one attempt.
pub struct LaunchSpec<'a> {
    pub(crate) instance: InstanceId,

    pub(crate) attempt: AttemptId,

    pub(crate) mode: RuntimeMode,

    pub(crate) spec: &'a InstanceSpec,

    pub(crate) runtime: &'a RuntimeConfig,

    pub(crate) purpose: &'a Purpose,

    pub(crate) network: Network,

    pub(crate) disk: DiskSource,
}

pub(crate) fn directory(state: &Path, launch: &LaunchSpec<'_>) -> PathBuf {
    match launch.runtime {
        RuntimeConfig::Firecracker(_) => firecracker::directory(state, launch),
        RuntimeConfig::Docker(_) => docker::channel_directory(state, launch.instance),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimeConfig {
    Firecracker(Firecracker),

    Docker(Docker),
}

impl RuntimeConfig {
    pub(crate) fn firecracker(&self) -> Result<&Firecracker> {
        match self {
            Self::Firecracker(firecracker) => Ok(firecracker),
            Self::Docker(_) => Err(Error::unsupported(
                "this operation requires a Firecracker instance",
            )),
        }
    }
}

#[derive(Debug)]
pub(crate) enum Process {
    Child(Child),
    Container(docker::Container),
}

impl Process {
    pub(crate) fn id(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Container(container) => container.id(),
        }
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<Exit>> {
        match self {
            Self::Child(child) => Ok(child.try_wait()?.map(Exit::from)),
            Self::Container(container) => container.try_wait(),
        }
    }

    pub(crate) fn kill(&mut self) -> Result<()> {
        match self {
            Self::Child(child) => Ok(child.kill()?),
            Self::Container(container) => container.kill(),
        }
    }

    pub(crate) fn wait(&mut self) -> Result<Exit> {
        match self {
            Self::Child(child) => Ok(child.wait()?.into()),
            Self::Container(container) => container.wait(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Exit {
    code: Option<i32>,
    description: String,
}

impl Exit {
    pub(crate) fn code(code: Option<i32>) -> Self {
        Self {
            description: code.map_or_else(
                || "exit status unknown".to_owned(),
                |code| format!("exit status: {code}"),
            ),
            code,
        }
    }

    pub(crate) fn exit_code(&self) -> Option<i32> {
        self.code
    }
}

impl From<ExitStatus> for Exit {
    fn from(status: ExitStatus) -> Self {
        Self {
            code: status.code(),
            description: status.to_string(),
        }
    }
}

impl fmt::Display for Exit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.description)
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
        fresh_template: launch.disk == DiskSource::Template,
        network: launch.network,
        tcp_ports: launch
            .spec
            .tcp_ports()?
            .into_iter()
            .map(|port| port.get())
            .collect(),
    };
    boot.validate()?;
    Ok(boot)
}

pub(crate) fn guest_network(egress: EgressPolicy, private: bool) -> Network {
    if egress != EgressPolicy::None {
        Network::Egress
    } else if private {
        Network::Private
    } else {
        Network::Isolated
    }
}

#[cfg(test)]
mod tests;
