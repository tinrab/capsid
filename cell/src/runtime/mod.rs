mod channel;
pub mod docker;
pub mod firecracker;

use std::{
    fmt,
    process::{Child, ExitStatus},
};

use cell_protocol::boot::{BootConfig, Network, Platform, Purpose};
pub use channel::Channel;
pub(crate) use channel::{CopyOpening, DeadlineStream, attached, label};
pub use docker::Docker;
pub use firecracker::Firecracker;
use serde::{Deserialize, Serialize};

use crate::{
    domain::EgressPolicy,
    error::{Error, Result},
    supervisor::{self, SupervisorConfig},
};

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

pub(crate) fn boot_config(config: &SupervisorConfig, platform: Platform) -> Result<BootConfig> {
    let boot = BootConfig {
        attempt: config.attempt.to_string(),
        platform,
        purpose: match config.purpose {
            supervisor::Purpose::Application => Purpose::Application,
            supervisor::Purpose::Files { .. } => Purpose::Files,
        },
        fresh_template: config.template.is_some() && !config.require_existing_disk,
        network: guest_network(config.spec.egress, config.private_context.is_some()),
        tcp_ports: config
            .spec
            .tcp_ports()?
            .into_iter()
            .map(|port| port.get())
            .collect(),
    };
    boot.validate()?;
    Ok(boot)
}

fn guest_network(egress: EgressPolicy, private: bool) -> Network {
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
