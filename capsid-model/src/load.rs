use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{AttemptId, NodeId};

// Whoever accepts connections for a service counts them, and nobody else does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reporter {
    // The published ports on the leader's host.
    Publisher,

    Proxy { node: NodeId },

    // Private calls from the sandboxes of a worker.
    Worker { node: NodeId },
}

// What one reporter holds for one service right now. These are totals, so a
// lost report is made good by the next one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Load {
    // The route these counts belong to.
    pub route: u64,

    // Accepted, and not yet given to a replica.
    pub waiting: u32,

    pub active: BTreeMap<AttemptId, u32>,
}

impl Load {
    pub fn total(&self) -> u64 {
        u64::from(self.waiting) + self.active.values().copied().map(u64::from).sum::<u64>()
    }
}
