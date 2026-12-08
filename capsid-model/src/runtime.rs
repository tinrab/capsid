use std::str::FromStr;

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, InstanceSpec,
    error::{Error, Result},
    is_default,
};

named_enum! {
    #[derive(
        Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
    )]
    pub enum Runtime {
        #[default]
        Firecracker = "firecracker",
        Docker = "docker",
        Host = "host",
    }
}

impl Runtime {
    pub(crate) fn validate_isolation(self, isolation: Isolation) -> Result<()> {
        match (self, isolation) {
            (Self::Firecracker | Self::Host, Isolation::Gvisor) => Err(Error::unsupported(
                "gvisor isolation requires the docker runtime",
            )),
            _ => Ok(()),
        }
    }

    pub fn validate(self, spec: &InstanceSpec) -> Result<()> {
        self.validate_isolation(spec.isolation)?;
        if self == Self::Host {
            return validate_host(spec);
        }

        let missing = match self {
            Self::Firecracker if spec.resources.gpus > 0 => Some("gpus"),
            Self::Docker if !spec.workspaces.is_empty() => Some("workspaces"),
            Self::Firecracker | Self::Docker | Self::Host => None,
        };
        match missing {
            Some(feature) => Err(Error::unsupported(format!(
                "the {self} runtime does not support {feature} yet"
            ))),
            None => Ok(()),
        }
    }
}

// The host runtime isolates nothing: the instance shares the host's network
// and runs as the user who runs Capsid. What needs isolation to mean anything
// is refused rather than quietly weakened.
fn validate_host(spec: &InstanceSpec) -> Result<()> {
    let refused = |reason: &str| Err(Error::unsupported(format!("the host runtime {reason}")));
    if spec.egress != EgressPolicy::Public {
        return refused(
            "shares the host's network and cannot enforce an egress policy; use public egress",
        );
    }

    if spec.private_network.is_some() {
        return refused("shares the host's network and cannot join a private network");
    }

    if !spec.mounts.is_empty() {
        return refused("has no block devices for volumes");
    }

    if !spec.workspaces.is_empty() {
        return refused("does not mount workspaces");
    }

    if spec.resources.gpus > 0 {
        return refused("does not assign GPUs");
    }

    if let Some(port) = spec
        .published_ports
        .iter()
        .find(|port| port.host_port != port.guest_port)
    {
        return refused(&format!(
            "shares the host's network, so a published port is the same on both sides; \
             {} cannot become {}",
            port.guest_port, port.host_port
        ));
    }
    Ok(())
}

impl FromStr for Runtime {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("runtime requires firecracker, docker, or host"))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for Runtime {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::from(self.as_str()))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for Runtime {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        value
            .as_str()?
            .parse()
            .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
    }
}

named_enum! {
    #[derive(
        Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
    )]
    pub enum Isolation {
        #[default]
        Standard = "standard",
        Gvisor = "gvisor",
    }
}

impl FromStr for Isolation {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("isolation requires standard or gvisor"))
    }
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

pub const ARCHITECTURE: &str = "x86_64";

pub const OPERATING_SYSTEM: &str = "linux";

pub(crate) const MAX_VCPUS: u8 = 32;

pub(crate) const MIN_MEMORY_MIB: u32 = 128;

pub(crate) const MAX_MEMORY_MIB: u32 = 32 * 1024;

pub(crate) const MIN_WRITABLE_MIB: u32 = 32;

pub(crate) const MAX_WRITABLE_MIB: u32 = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Resources {
    pub vcpus: u8,

    pub memory_mib: u32,

    pub writable_mib: u32,

    #[serde(skip_serializing_if = "is_default")]
    pub gpus: u8,
}

impl Default for Resources {
    fn default() -> Self {
        Self {
            vcpus: 1,
            memory_mib: 512,
            writable_mib: 2048,
            gpus: 0,
        }
    }
}

impl Resources {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_VCPUS).contains(&self.vcpus)
            || !(MIN_MEMORY_MIB..=MAX_MEMORY_MIB).contains(&self.memory_mib)
            || !(MIN_WRITABLE_MIB..=MAX_WRITABLE_MIB).contains(&self.writable_mib)
        {
            return Err(Error::invalid(format!(
                "invalid resources: vcpus 1..{MAX_VCPUS}, memory {MIN_MEMORY_MIB}..{MAX_MEMORY_MIB} MiB, writable disk {MIN_WRITABLE_MIB}..{MAX_WRITABLE_MIB} MiB"
            )));
        }
        Ok(())
    }
}
