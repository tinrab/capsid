use std::{collections::BTreeSet, fmt, ops::RangeInclusive, str::FromStr};

use capsid_core::{is_default, named_enum};
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Isolation, Runtime,
    cluster::Labels,
    error::{Error, Result},
    placement::Tolerations,
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum EgressMode {
        None = "none",
        Policies = "policies",
        Public = "public",
    }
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
impl FromStr for RuntimeChoice {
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

impl FromStr for PortRange {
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

    // The worker taints the project's instances may tolerate.
    #[serde(default, skip_serializing_if = "is_default")]
    pub tolerations: Tolerations,

    // Where the project's issuers may connect: `any`, `public` for any
    // address outside the blocked ranges, or an exact `HOST:PORT`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub issuer_destinations: BTreeSet<String>,
}

pub const ANY_DESTINATION: &str = "any";

pub const PUBLIC_DESTINATION: &str = "public";

const MAX_ISSUER_DESTINATIONS: usize = 16;

pub fn validate_issuer_destinations(destinations: &BTreeSet<String>) -> Result<()> {
    let valid = |entry: &str| {
        entry == ANY_DESTINATION
            || entry == PUBLIC_DESTINATION
            || entry.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty()
                    && host.len() <= 253
                    && !host.contains(|c: char| c.is_whitespace() || c.is_control() || c == '/')
                    && port.parse::<u16>().is_ok_and(|port| port > 0)
            })
    };
    if destinations.len() > MAX_ISSUER_DESTINATIONS
        || !destinations.iter().all(|entry| valid(entry))
    {
        return Err(Error::invalid(
            "issuer destinations are at most 16 of any, public, or HOST:PORT",
        ));
    }
    Ok(())
}

// Whether `destinations` allows an issuer `entry` too.
fn covers(destinations: &BTreeSet<String>, entry: &str) -> bool {
    destinations.contains(ANY_DESTINATION) || destinations.contains(entry)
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
            tolerations: Tolerations::default(),
            issuer_destinations: BTreeSet::new(),
        }
    }
}

impl Policy {
    // What both allow: a child level can only narrow its parent's policy.
    // Placement labels accumulate, and the parent's value wins a conflict.
    pub fn narrow(&self, child: &Self) -> Self {
        let host_ports = match (self.host_ports, child.host_ports) {
            (Some(parent), Some(child)) => {
                let first = parent.first.max(child.first);
                let last = parent.last.min(child.last);
                (first <= last).then_some(PortRange { first, last })
            }
            _ => None,
        };
        Self {
            runtimes: self
                .runtimes
                .intersection(&child.runtimes)
                .copied()
                .collect(),
            gpus: self.gpus && child.gpus,
            host_ports,
            public_bind: self.public_bind && child.public_bind,
            egress: self.egress.min(child.egress),
            placement: self.placement.under(&child.placement),
            tolerations: self.tolerations.narrow(&child.tolerations),
            issuer_destinations: child
                .issuer_destinations
                .iter()
                .filter(|entry| covers(&self.issuer_destinations, entry))
                .chain(
                    self.issuer_destinations
                        .iter()
                        .filter(|entry| covers(&child.issuer_destinations, entry)),
                )
                .cloned()
                .collect(),
        }
    }

    // Whether an issuer may connect to `host`:`port`, which resolved to
    // `public` when the address is outside the blocked ranges.
    pub fn allows_issuer(&self, host: &str, port: u16, public: bool) -> bool {
        let destinations = &self.issuer_destinations;
        destinations.contains(ANY_DESTINATION)
            || (public && destinations.contains(PUBLIC_DESTINATION))
            || destinations.contains(&format!("{host}:{port}"))
    }

    pub(crate) fn unrestricted() -> Self {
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
            tolerations: Tolerations::Any,
            issuer_destinations: BTreeSet::from([ANY_DESTINATION.to_owned()]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
