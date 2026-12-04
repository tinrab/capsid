use std::{collections::BTreeSet, fmt, ops::RangeInclusive};

use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Isolation, NameRule, ProjectId, RequestId, Runtime,
    cluster::Labels,
    error::{Error, Result},
    time::UnixMillis,
};

pub const DEFAULT: &str = "default";

pub const MAX_PROJECTS: u64 = 1024;

pub const PROJECT_NAME: NameRule = NameRule::dns_label(
    "project names require 1 to 63 lowercase letters, digits, or hyphens and start with a letter or digit",
);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub id: ProjectId,

    pub name: String,

    #[serde(default)]
    pub quota: Quota,

    #[serde(default)]
    pub policy: Policy,

    pub created_at: UnixMillis,
}

impl Project {
    pub fn default_project(created_at: UnixMillis) -> Self {
        Self {
            id: ProjectId::DEFAULT,
            name: DEFAULT.to_owned(),
            quota: Quota::default(),
            policy: Policy::unrestricted(),
            created_at,
        }
    }

    pub fn is_default(&self) -> bool {
        self.id == ProjectId::DEFAULT
    }
}

// Unset limits are unlimited.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Quota {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vcpus: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub instances: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub sessions: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Limit {
    Vcpus,
    MemoryMib,
    Gpus,
    Instances,
    DiskMib,
    SnapshotMib,
    Sessions,
}

impl Limit {
    pub const ALL: [Self; 7] = [
        Self::Vcpus,
        Self::MemoryMib,
        Self::Gpus,
        Self::Instances,
        Self::DiskMib,
        Self::SnapshotMib,
        Self::Sessions,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Vcpus => "vcpus",
            Self::MemoryMib => "memory_mib",
            Self::Gpus => "gpus",
            Self::Instances => "instances",
            Self::DiskMib => "disk_mib",
            Self::SnapshotMib => "snapshot_mib",
            Self::Sessions => "sessions",
        }
    }

    pub fn unit(self) -> &'static str {
        match self {
            Self::Vcpus => "vCPUs",
            Self::MemoryMib | Self::DiskMib | Self::SnapshotMib => "MiB",
            Self::Gpus => "GPUs",
            Self::Instances => "instances",
            Self::Sessions => "sessions",
        }
    }
}

impl std::str::FromStr for Limit {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|limit| limit.as_str() == value)
            .ok_or_else(|| {
                Error::invalid(
                    "a quota limit is vcpus, memory_mib, gpus, instances, disk_mib, snapshot_mib, or sessions",
                )
            })
    }
}

impl Quota {
    pub fn get(&self, limit: Limit) -> Option<u64> {
        match limit {
            Limit::Vcpus => self.vcpus.map(u64::from),
            Limit::MemoryMib => self.memory_mib,
            Limit::Gpus => self.gpus.map(u64::from),
            Limit::Instances => self.instances.map(u64::from),
            Limit::DiskMib => self.disk_mib,
            Limit::SnapshotMib => self.snapshot_mib,
            Limit::Sessions => self.sessions.map(u64::from),
        }
    }

    pub fn set(&mut self, limit: Limit, value: Option<u64>) -> Result<()> {
        let narrow = |value: Option<u64>| {
            value
                .map(u32::try_from)
                .transpose()
                .map_err(|_| Error::invalid("quota limit is too large"))
        };
        match limit {
            Limit::Vcpus => self.vcpus = narrow(value)?,
            Limit::MemoryMib => self.memory_mib = value,
            Limit::Gpus => self.gpus = narrow(value)?,
            Limit::Instances => self.instances = narrow(value)?,
            Limit::DiskMib => self.disk_mib = value,
            Limit::SnapshotMib => self.snapshot_mib = value,
            Limit::Sessions => self.sessions = narrow(value)?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub vcpus: u64,

    pub memory_mib: u64,

    pub gpus: u64,

    pub instances: u64,

    pub disk_mib: u64,

    pub snapshot_mib: u64,

    pub sessions: u64,
}

impl Usage {
    pub fn get(&self, limit: Limit) -> u64 {
        match limit {
            Limit::Vcpus => self.vcpus,
            Limit::MemoryMib => self.memory_mib,
            Limit::Gpus => self.gpus,
            Limit::Instances => self.instances,
            Limit::DiskMib => self.disk_mib,
            Limit::SnapshotMib => self.snapshot_mib,
            Limit::Sessions => self.sessions,
        }
    }

    pub fn add(&mut self, other: &Self) {
        self.vcpus = self.vcpus.saturating_add(other.vcpus);
        self.memory_mib = self.memory_mib.saturating_add(other.memory_mib);
        self.gpus = self.gpus.saturating_add(other.gpus);
        self.instances = self.instances.saturating_add(other.instances);
        self.disk_mib = self.disk_mib.saturating_add(other.disk_mib);
        self.snapshot_mib = self.snapshot_mib.saturating_add(other.snapshot_mib);
        self.sessions = self.sessions.saturating_add(other.sessions);
    }

    // The first limit that `needed` would take past the quota.
    pub fn exceeds(&self, needed: &Self, quota: &Quota) -> Option<Shortfall> {
        Limit::ALL.into_iter().find_map(|limit| {
            let maximum = quota.get(limit)?;
            let wanted = needed.get(limit);
            let used = self.get(limit);
            (wanted > 0 && used.saturating_add(wanted) > maximum).then_some(Shortfall {
                limit,
                used,
                needed: wanted,
                maximum,
            })
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shortfall {
    pub limit: Limit,

    pub used: u64,

    pub needed: u64,

    pub maximum: u64,
}

impl Shortfall {
    pub fn describe(&self, project: &str) -> String {
        format!(
            "project {project} uses {} of {} {}; this needs {}",
            self.used,
            self.maximum,
            self.limit.unit(),
            self.needed
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EgressMode {
    None,
    Policies,
    Public,
}

impl EgressMode {
    pub fn allows(self, egress: &EgressPolicy) -> bool {
        match egress {
            EgressPolicy::None => true,
            EgressPolicy::Restricted(_) | EgressPolicy::Brokered(_) => self != Self::None,
            EgressPolicy::Public => self == Self::Public,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeChoice {
    pub runtime: Runtime,

    pub isolation: Isolation,
}

// `RUNTIME` or `RUNTIME/ISOLATION`, such as `docker/gvisor`.
impl std::str::FromStr for RuntimeChoice {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (runtime, isolation) = value.split_once('/').unwrap_or((value, "standard"));
        Ok(Self {
            runtime: runtime.parse()?,
            isolation: isolation.parse()?,
        })
    }
}

impl fmt::Display for RuntimeChoice {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.runtime, self.isolation)
    }
}

impl std::str::FromStr for EgressMode {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "none" => Ok(Self::None),
            "policies" => Ok(Self::Policies),
            "public" => Ok(Self::Public),
            _ => Err(Error::invalid(
                "project egress is none, policies, or public",
            )),
        }
    }
}

// A quota size: a bare number of MiB, or a number with MiB, GiB, or TiB.
pub fn parse_mib(value: &str) -> Result<u64> {
    let invalid = || Error::invalid("a size is an integer with MiB, GiB, or TiB, such as 32GiB");
    let (number, multiplier) = [("MiB", 1), ("GiB", 1024), ("TiB", 1024 * 1024)]
        .into_iter()
        .find_map(|(unit, multiplier)| value.strip_suffix(unit).map(|number| (number, multiplier)))
        .unwrap_or((value, 1));
    number
        .parse::<u64>()
        .ok()
        .and_then(|number| number.checked_mul(multiplier))
        .ok_or_else(invalid)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortRange {
    pub first: u16,

    pub last: u16,
}

impl PortRange {
    pub fn range(self) -> RangeInclusive<u16> {
        self.first..=self.last
    }
}

impl std::str::FromStr for PortRange {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || Error::invalid("a host port range is FIRST-LAST, such as 20000-20999");
        let (first, last) = value.split_once('-').unwrap_or((value, value));
        let range = Self {
            first: first.parse().map_err(|_| invalid())?,
            last: last.parse().map_err(|_| invalid())?,
        };
        if range.first == 0 || range.first > range.last {
            return Err(invalid());
        }
        Ok(range)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub runtimes: BTreeSet<RuntimeChoice>,

    pub gpus: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_ports: Option<PortRange>,

    pub public_bind: bool,

    pub egress: EgressMode,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub placement: Labels,
}

impl Default for Policy {
    // New projects start closed on what tenants share: runc, host ports, and GPUs.
    fn default() -> Self {
        Self {
            runtimes: BTreeSet::from([
                RuntimeChoice {
                    runtime: Runtime::Firecracker,
                    isolation: Isolation::Standard,
                },
                RuntimeChoice {
                    runtime: Runtime::Docker,
                    isolation: Isolation::Gvisor,
                },
            ]),
            gpus: false,
            host_ports: None,
            public_bind: false,
            egress: EgressMode::Public,
            placement: Labels::default(),
        }
    }
}

impl Policy {
    pub fn unrestricted() -> Self {
        Self {
            runtimes: [Runtime::Firecracker, Runtime::Docker]
                .into_iter()
                .flat_map(|runtime| {
                    [Isolation::Standard, Isolation::Gvisor]
                        .into_iter()
                        .map(move |isolation| RuntimeChoice { runtime, isolation })
                })
                .collect(),
            gpus: true,
            host_ports: Some(PortRange {
                first: 1,
                last: u16::MAX,
            }),
            public_bind: true,
            egress: EgressMode::Public,
            placement: Labels::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub name: String,

    #[serde(default)]
    pub quota: Quota,

    #[serde(default)]
    pub policy: Option<Policy>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateRequest {
    // Limits to set; `None` clears a limit.
    pub limits: Vec<(Limit, Option<u64>)>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtimes: Option<BTreeSet<RuntimeChoice>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<bool>,

    // `Some(None)` closes host ports.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_ports: Option<Option<PortRange>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_bind: Option<bool>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressMode>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement: Option<Labels>,
}

impl UpdateRequest {
    pub fn apply(&self, project: &mut Project) -> Result<()> {
        for (limit, value) in &self.limits {
            project.quota.set(*limit, *value)?;
        }

        let policy = &mut project.policy;
        if let Some(runtimes) = &self.runtimes {
            policy.runtimes.clone_from(runtimes);
        }

        if let Some(gpus) = self.gpus {
            policy.gpus = gpus;
        }

        if let Some(host_ports) = self.host_ports {
            policy.host_ports = host_ports;
        }

        if let Some(public_bind) = self.public_bind {
            policy.public_bind = public_bind;
        }

        if let Some(egress) = self.egress {
            policy.egress = egress;
        }

        if let Some(placement) = &self.placement {
            policy.placement.clone_from(placement);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub project: Project,

    pub usage: Usage,

    pub tokens: u64,
}

// What keeps a project from being removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Remaining {
    pub kind: String,

    pub names: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_project_names_are_dns_labels() {
        assert!(PROJECT_NAME.validate("team-a").is_ok());
        assert!(PROJECT_NAME.validate("Team").is_err());
        assert!(PROJECT_NAME.validate("a_b").is_err());
        assert!(PROJECT_NAME.validate("-a").is_err());
    }

    #[test]
    fn test_a_shortfall_names_the_first_exceeded_limit() -> std::result::Result<(), &'static str> {
        let quota = Quota {
            vcpus: Some(16),
            ..Quota::default()
        };
        let used = Usage {
            vcpus: 14,
            memory_mib: 100_000,
            ..Usage::default()
        };
        let needed = Usage {
            vcpus: 4,
            memory_mib: 512,
            ..Usage::default()
        };
        let shortfall = used.exceeds(&needed, &quota).ok_or("within the quota")?;
        assert_eq!(shortfall.limit, Limit::Vcpus);
        assert_eq!(
            shortfall.describe("ci"),
            "project ci uses 14 of 16 vCPUs; this needs 4"
        );
        assert!(used.exceeds(&Usage::default(), &quota).is_none());
        Ok(())
    }

    #[test]
    fn test_egress_modes_and_port_ranges() {
        assert!(!EgressMode::Policies.allows(&EgressPolicy::Public));
        assert!(EgressMode::None.allows(&EgressPolicy::None));
        assert_eq!(
            "20000-20999".parse::<PortRange>().ok(),
            Some(PortRange {
                first: 20000,
                last: 20999
            })
        );
        assert!("9-8".parse::<PortRange>().is_err());
    }
}
