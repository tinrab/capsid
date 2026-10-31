//! Execution runtimes and the channel between the host and a guest agent.

use std::io;

use serde::{Deserialize, Serialize};

use cell_protocol::boot::{BootConfig, Network, Platform, Purpose};

use crate::{
    egress::EgressPolicy,
    supervisor::{self, SupervisorConfig},
};

mod channel;
pub mod firecracker;

pub use channel::Channel;
pub(crate) use channel::DeadlineStream;
pub use firecracker::Firecracker;

/// The runtime that executes an attempt, with its host-selected settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimeConfig {
    /// A Firecracker microVM.
    Firecracker(Firecracker),
}

impl RuntimeConfig {
    /// Firecracker settings, for features only microVMs provide.
    pub(crate) fn firecracker(&self) -> io::Result<&Firecracker> {
        match self {
            Self::Firecracker(firecracker) => Ok(firecracker),
        }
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
