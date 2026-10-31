//! Execution runtimes and the channel between the host and a guest agent.

use std::{
    fmt, io,
    process::{Child, ExitStatus},
};

use serde::{Deserialize, Serialize};

use cell_protocol::boot::{BootConfig, Network, Platform, Purpose};

use crate::{
    egress::EgressPolicy,
    supervisor::{self, SupervisorConfig},
};

mod channel;
pub mod docker;
pub mod firecracker;

pub use channel::Channel;
pub(crate) use channel::DeadlineStream;
pub use docker::Docker;
pub use firecracker::Firecracker;

/// The runtime that executes an attempt, with its host-selected settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimeConfig {
    /// A Firecracker microVM.
    Firecracker(Firecracker),
    /// A Docker container.
    Docker(Docker),
}

impl RuntimeConfig {
    /// Firecracker settings, for features only microVMs provide.
    pub(crate) fn firecracker(&self) -> io::Result<&Firecracker> {
        match self {
            Self::Firecracker(firecracker) => Ok(firecracker),
            Self::Docker(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "this operation requires a Firecracker instance",
            )),
        }
    }
}

/// The process that executes one attempt: a VMM child, or a container's init.
#[derive(Debug)]
pub(crate) enum Process {
    Child(Child),
    Container(docker::Container),
}

impl Process {
    /// The host PID whose identity the supervisor records.
    pub(crate) fn id(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Container(container) => container.id(),
        }
    }

    pub(crate) fn try_wait(&mut self) -> io::Result<Option<Exit>> {
        match self {
            Self::Child(child) => Ok(child.try_wait()?.map(Exit::from)),
            Self::Container(container) => container.try_wait(),
        }
    }

    pub(crate) fn kill(&mut self) -> io::Result<()> {
        match self {
            Self::Child(child) => child.kill(),
            Self::Container(container) => container.kill(),
        }
    }

    pub(crate) fn wait(&mut self) -> io::Result<Exit> {
        match self {
            Self::Child(child) => Ok(child.wait()?.into()),
            Self::Container(container) => container.wait(),
        }
    }
}

/// How an attempt's runtime process ended.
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

    /// The exit code, absent for signal termination.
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

/// What the guest agent needs to know before it starts, for one attempt.
pub(crate) fn boot_config(config: &SupervisorConfig, platform: Platform) -> io::Result<BootConfig> {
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

/// Any egress needs the default route; private services alone need only their range.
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
