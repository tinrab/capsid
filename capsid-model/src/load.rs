use std::{collections::BTreeMap, fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, NodeId, WorkloadId,
    error::{Error, Result},
};

// Whoever accepts connections for a service counts them, and nobody else does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reporter {
    // The published ports on the leader's host.
    Publisher,

    Proxy { node: NodeId },

    // Private calls to the replicas on a worker.
    Worker { node: NodeId },
}

impl fmt::Display for Reporter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Publisher => formatter.write_str("publisher"),
            Self::Proxy { node } => write!(formatter, "proxy {node}"),
            Self::Worker { node } => write!(formatter, "worker {node}"),
        }
    }
}

// What one reporter holds for one service right now. These are totals, so a
// lost report is made good by the next one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Load {
    // The route these counts belong to.
    pub route: u64,

    // The admission it follows.
    pub admission: u64,

    // Accepted, and not yet given to a replica.
    pub waiting: u32,

    pub active: BTreeMap<AttemptId, u32>,
}

// What a caller waits for: a replica of a workload, or one sandbox that sleeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub enum Wakes {
    Workload(WorkloadId),

    Instance(InstanceId),
}

impl FromStr for Wakes {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let wakes = match value.split_once('/') {
            Some(("workload", id)) => id.parse().ok().map(Self::Workload),
            Some(("instance", id)) => id.parse().ok().map(Self::Instance),
            _ => None,
        };
        wakes.ok_or_else(|| Error::invalid("a call waits for workload/ID or instance/ID"))
    }
}

impl fmt::Display for Wakes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Workload(id) => write!(formatter, "workload/{id}"),
            Self::Instance(id) => write!(formatter, "instance/{id}"),
        }
    }
}

impl TryFrom<String> for Wakes {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Wakes> for String {
    fn from(value: Wakes) -> Self {
        value.to_string()
    }
}

// The private calls that a worker knows of. Each is counted once: by the
// caller's worker while it waits, then by the worker of the replica it reached.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Calls {
    // With the connections to the published ports of sandboxes that sleep.
    pub waiting: BTreeMap<Wakes, u32>,

    // With an entry for each attempt that can still get calls, even if it has
    // none. One without an entry is done with them.
    pub active: BTreeMap<AttemptId, u32>,
}

// What an attempt used of its worker lately.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Usage {
    // Thousandths of one CPU.
    pub cpu_milli: u32,

    pub memory_mib: u32,
}

impl Load {
    pub fn total(&self) -> u64 {
        u64::from(self.waiting) + self.active.values().copied().map(u64::from).sum::<u64>()
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_report_names_what_its_callers_wait_for() -> Result {
        let calls = Calls {
            waiting: BTreeMap::from([
                (Wakes::Workload(WorkloadId::new()), 2),
                (Wakes::Instance(InstanceId::new()), 1),
            ]),
            active: BTreeMap::new(),
        };
        let read: Calls = serde_json::from_str(&serde_json::to_string(&calls)?)?;
        assert_eq!(read, calls);
        for wrong in ["web", "workload/web", "instance/"] {
            assert!(wrong.parse::<Wakes>().is_err(), "{wrong}");
        }
        Ok(())
    }
}
