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
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("runtime requires firecracker or docker"))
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

const MAX_VCPUS: u8 = 32;

const MIN_MEMORY_MIB: u32 = 128;

const MAX_MEMORY_MIB: u32 = 32 * 1024;

const MIN_WRITABLE_MIB: u32 = 32;

const MAX_WRITABLE_MIB: u32 = 256 * 1024;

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
