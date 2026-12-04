use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, InstanceSpec,
    error::{Error, Result},
    is_default,
};

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    #[default]
    Firecracker,

    Docker,
}

impl fmt::Display for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Firecracker => "firecracker",
            Self::Docker => "docker",
        })
    }
}

impl Runtime {
    pub(crate) fn validate_isolation(self, isolation: Isolation) -> Result<()> {
        match (self, isolation) {
            (Self::Firecracker, Isolation::Gvisor) => Err(Error::unsupported(
                "gvisor isolation requires the docker runtime",
            )),
            _ => Ok(()),
        }
    }

    pub fn validate(self, spec: &InstanceSpec) -> Result<()> {
        self.validate_isolation(spec.isolation)?;
        let missing = match self {
            Self::Firecracker if spec.resources.gpus > 0 => Some("gpus"),
            Self::Firecracker => None,
            Self::Docker if matches!(spec.egress, EgressPolicy::Brokered(_)) => {
                Some("brokered egress")
            }
            Self::Docker if spec.private_network.is_some() => Some("private networks"),
            Self::Docker if !spec.workspaces.is_empty() => Some("workspaces"),
            Self::Docker => None,
        };
        match missing {
            Some(feature) => Err(Error::unsupported(format!(
                "the {self} runtime does not support {feature} yet"
            ))),
            None => Ok(()),
        }
    }
}

impl FromStr for Runtime {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "firecracker" => Ok(Self::Firecracker),
            "docker" => Ok(Self::Docker),
            _ => Err(Error::invalid("runtime requires firecracker or docker")),
        }
    }
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Isolation {
    #[default]
    Standard,

    Gvisor,
}

impl fmt::Display for Isolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Standard => "standard",
            Self::Gvisor => "gvisor",
        })
    }
}

impl FromStr for Isolation {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "standard" => Ok(Self::Standard),
            "gvisor" => Ok(Self::Gvisor),
            _ => Err(Error::invalid("isolation requires standard or gvisor")),
        }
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

pub const MAX_VCPUS: u8 = 32;

pub const MIN_MEMORY_MIB: u32 = 128;

pub const MAX_MEMORY_MIB: u32 = 32 * 1024;

pub const MIN_WRITABLE_MIB: u32 = 32;

pub const MAX_WRITABLE_MIB: u32 = 256 * 1024;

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
            return Err(Error::invalid(
                "invalid resources: vcpus 1..32, memory 128..32768 MiB, writable disk 32..262144 MiB",
            ));
        }
        Ok(())
    }
}
