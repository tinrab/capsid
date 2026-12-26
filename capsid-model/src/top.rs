use std::collections::BTreeMap;

use capsid_core::is_default;
use serde::{Deserialize, Serialize};

use crate::{NodeId, ProjectId, load::Usage, placement::Kind};

// What runs on the cluster now, as far as the caller may see it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Top {
    pub workers: Vec<Worker>,

    pub groups: Vec<Group>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub node: NodeId,

    pub online: bool,

    pub cores: usize,

    // What placement may hand out, with the overcommit.
    pub vcpus: u64,

    pub memory_mib: u64,

    // What the sizes of its sandboxes may add up to, with the overcommit.
    pub memory_sizes_mib: u64,

    // What sandboxes have now beyond the memory that they reserved.
    pub memory_granted_mib: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub gpus: usize,

    pub held: Held,
}

// Sandboxes that belong together: the replicas of a service, the jobs of a
// group, the members of a pool, or the sandboxes of a function.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub project: ProjectId,

    pub kind: Kind,

    pub name: String,

    // How many more wait for room.
    #[serde(default, skip_serializing_if = "is_default")]
    pub waiting: usize,

    // The calls of a function.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calls: Option<Calls>,

    // By online worker.
    pub workers: BTreeMap<NodeId, Held>,

    // How many sandboxes are on workers that are offline.
    #[serde(default, skip_serializing_if = "is_default")]
    pub offline: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Calls {
    pub queued: u64,

    pub running: u64,
}

// What sandboxes were given, and what they used of it lately.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Held {
    pub starting: usize,

    pub running: usize,

    // How many of those that run stand still until there is memory for them.
    #[serde(default, skip_serializing_if = "is_default")]
    pub stalled: usize,

    pub vcpus: u64,

    pub memory_mib: u64,

    // What of their memory they have for sure.
    pub memory_reserved_mib: u64,

    pub used: Usage,

    #[serde(default, skip_serializing_if = "is_default")]
    pub gpus: Gpus,
}

// GPUs that sandboxes have, and what they did with them, added up.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Gpus {
    pub count: u32,

    pub busy_percent: u32,

    pub memory_mib: u64,
}

impl Gpus {
    pub fn add(&mut self, other: &Self) {
        self.count += other.count;
        self.busy_percent += other.busy_percent;
        self.memory_mib += other.memory_mib;
    }
}

impl Held {
    pub fn sandboxes(&self) -> usize {
        self.starting + self.running
    }

    pub fn add(&mut self, other: &Self) {
        self.starting += other.starting;
        self.running += other.running;
        self.stalled += other.stalled;
        self.vcpus += other.vcpus;
        self.memory_mib += other.memory_mib;
        self.memory_reserved_mib += other.memory_reserved_mib;
        self.used.cpu_milli = self.used.cpu_milli.saturating_add(other.used.cpu_milli);
        self.used.memory_mib = self.used.memory_mib.saturating_add(other.used.memory_mib);
        self.gpus.add(&other.gpus);
    }
}

impl Group {
    pub fn held(&self) -> Held {
        let mut total = Held::default();
        for held in self.workers.values() {
            total.add(held);
        }
        total
    }
}
