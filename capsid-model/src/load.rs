use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};

use crate::{AttemptId, NodeId, WorkloadId};

// Whoever accepts connections for a service counts them, and nobody else does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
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

// The private calls that a worker knows of. Each is counted once: by the
// caller's worker while it waits, then by the worker of the replica it reached.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Calls {
    pub waiting: BTreeMap<WorkloadId, u32>,

    // With an entry for each attempt that can still get calls, even if it has
    // none. One without an entry is done with them.
    pub active: BTreeMap<AttemptId, u32>,
}

// What an attempt used of its worker lately.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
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
