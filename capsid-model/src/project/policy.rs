use std::{collections::BTreeSet, ops::RangeInclusive, str::FromStr};

use capsid_core::{is_default, named_enum};
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, Runtime,
    cluster::Labels,
    edge::Hosts,
    error::{Error, Result},
    gpu::Kinds,
    placement::Tolerations,
    standby::{MIN_EVERY_MS, Standby},
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            first: first
                .parse()
                .map_err(|error| invalid().with_source(error))?,
            last: last.parse().map_err(|error| invalid().with_source(error))?,
        };
        if range.first == 0 || range.first > range.last {
            return Err(invalid());
        }
        Ok(range)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub runtimes: BTreeSet<Runtime>,

    // The kinds of GPU that instances may ask for, and the runtimes they may
    // have one in.
    pub gpu_kinds: Kinds,

    pub gpu_runtimes: BTreeSet<Runtime>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_ports: Option<PortRange>,

    pub public_bind: bool,

    // The host names that the project's routes may have.
    pub hosts: Hosts,

    // Whether a route may be open to callers without a key.
    pub public_routes: bool,

    pub egress: EgressMode,

    // How much one instance may send, and how much receive, in a second.
    pub network_mib: u32,

    // The most that its sandboxes may ask for, and the shortest time between
    // two saves of one.
    pub standby: Standby,

    pub standby_every_ms: u64,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub placement: Labels,

    // The worker taints the project's instances may tolerate.
    #[serde(default, skip_serializing_if = "is_default")]
    pub tolerations: Tolerations,

    // Where the project's issuers and log sink may connect: `any`, `public` for
    // any address outside the blocked ranges, or an exact `HOST:PORT`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub destinations: BTreeSet<String>,
}

pub const DEFAULT_NETWORK_MIB: u32 = 8;

pub(crate) const MAX_NETWORK_MIB: u32 = 1024;

const ANY_DESTINATION: &str = "any";

const PUBLIC_DESTINATION: &str = "public";

const MAX_DESTINATIONS: usize = 16;

const MAX_HOST_BYTES: usize = 253;

pub(crate) fn validate_destinations(destinations: &BTreeSet<String>) -> Result<()> {
    let valid = |entry: &str| {
        entry == ANY_DESTINATION
            || entry == PUBLIC_DESTINATION
            || entry.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty()
                    && host.len() <= MAX_HOST_BYTES
                    && !host.contains(|c: char| c.is_whitespace() || c.is_control() || c == '/')
                    && port.parse::<u16>().is_ok_and(|port| port > 0)
            })
    };
    if destinations.len() > MAX_DESTINATIONS || !destinations.iter().all(|entry| valid(entry)) {
        return Err(Error::invalid(format!(
            "destinations are at most {MAX_DESTINATIONS} of {ANY_DESTINATION}, {PUBLIC_DESTINATION}, or HOST:PORT"
        )));
    }
    Ok(())
}

// Whether `destinations` allows `entry` too.
fn covers(destinations: &BTreeSet<String>, entry: &str) -> bool {
    destinations.contains(ANY_DESTINATION) || destinations.contains(entry)
}

impl Default for Policy {
    // New projects start closed on what tenants share: Docker, host ports, and GPUs.
    fn default() -> Self {
        Self {
            runtimes: BTreeSet::from([Runtime::Firecracker, Runtime::Gvisor]),
            gpu_kinds: Kinds::NONE,
            gpu_runtimes: BTreeSet::from([Runtime::Gvisor]),
            host_ports: None,
            public_bind: false,
            hosts: Hosts::None,
            public_routes: true,
            egress: EgressMode::Public,
            network_mib: DEFAULT_NETWORK_MIB,
            standby: Standby::Always,
            standby_every_ms: MIN_EVERY_MS,
            placement: Labels::default(),
            tolerations: Tolerations::default(),
            destinations: BTreeSet::new(),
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
            gpu_kinds: self.gpu_kinds.narrow(&child.gpu_kinds),
            gpu_runtimes: &self.gpu_runtimes & &child.gpu_runtimes,
            host_ports,
            public_bind: self.public_bind && child.public_bind,
            hosts: self.hosts.narrow(&child.hosts),
            public_routes: self.public_routes && child.public_routes,
            egress: self.egress.min(child.egress),
            network_mib: self.network_mib.min(child.network_mib),
            standby: self.standby.min(child.standby),
            standby_every_ms: self.standby_every_ms.max(child.standby_every_ms),
            placement: self.placement.under(&child.placement),
            tolerations: self.tolerations.narrow(&child.tolerations),
            destinations: child
                .destinations
                .iter()
                .filter(|entry| covers(&self.destinations, entry))
                .chain(
                    self.destinations
                        .iter()
                        .filter(|entry| covers(&child.destinations, entry)),
                )
                .cloned()
                .collect(),
        }
    }

    // Whether an issuer or the log sink may connect to `host`:`port`, which
    // resolved to `public` when the address is outside the blocked ranges.
    pub fn allows_destination(&self, host: &str, port: u16, public: bool) -> bool {
        let destinations = &self.destinations;
        destinations.contains(ANY_DESTINATION)
            || (public && destinations.contains(PUBLIC_DESTINATION))
            || destinations.contains(&format!("{host}:{port}"))
    }

    pub(crate) fn unrestricted() -> Self {
        Self {
            runtimes: BTreeSet::from([Runtime::Firecracker, Runtime::Gvisor, Runtime::Docker]),
            gpu_kinds: Kinds::ALL,
            gpu_runtimes: BTreeSet::from([Runtime::Gvisor, Runtime::Docker]),
            host_ports: Some(PortRange {
                first: 1,
                last: u16::MAX,
            }),
            public_bind: true,
            hosts: Hosts::Any,
            public_routes: true,
            egress: EgressMode::Public,
            network_mib: MAX_NETWORK_MIB,
            standby: Standby::Always,
            standby_every_ms: MIN_EVERY_MS,
            placement: Labels::default(),
            tolerations: Tolerations::Any,
            destinations: BTreeSet::from([ANY_DESTINATION.to_owned()]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_child_gets_the_stricter_standby_and_the_longer_interval() {
        let policy = |standby, standby_every_ms| Policy {
            standby,
            standby_every_ms,
            ..Policy::default()
        };
        let parent = policy(Standby::Asleep, 3 * MIN_EVERY_MS);
        for child in [
            policy(Standby::Always, MIN_EVERY_MS),
            policy(Standby::Asleep, 2 * MIN_EVERY_MS),
        ] {
            let both = parent.narrow(&child);
            assert_eq!(both.standby, Standby::Asleep);
            assert_eq!(both.standby_every_ms, 3 * MIN_EVERY_MS);
        }
        assert_eq!(
            parent.narrow(&policy(Standby::None, MIN_EVERY_MS)).standby,
            Standby::None
        );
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
