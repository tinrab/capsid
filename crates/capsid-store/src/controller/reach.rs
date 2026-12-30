// Which workers can hold replicas of a durable class's shards and of ledgers.

use std::collections::BTreeMap;

use capsid_database::Result;
use capsid_model::{
    NodeId,
    cluster::{Labels, majority},
};
use capsid_placement::replicas::Candidate;
use rusqlite::Connection;

use crate::controller::{drain, failure, leaving};

// What the leader knows of a worker's contact with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerContact {
    pub node: NodeId,

    pub online: bool,

    // How long the leader has gone without hearing from it, at least.
    pub silent_ms: u64,

    pub labels: Labels,

    // Other workers can connect to it, to call what it keeps; a worker that
    // only reaches its controller keeps no replicas.
    pub ingress: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reach {
    // Online, enrolled, and not draining: it may take replicas.
    Live,

    // Online, but emptying; its replicas move elsewhere.
    Draining,

    // Out of contact for this long, and not given up yet.
    Silent(u64),

    // Out of contact for so long, or lost, that its replicas are replaced.
    Gone,
}

impl Reach {
    fn reachable(self) -> bool {
        matches!(self, Self::Live | Self::Draining)
    }
}

// When a worker that is out of contact counts as gone.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Patience {
    pub(crate) gone_ms: u64,

    // Whether it may act on its own until then. An operator who declares a
    // worker lost doesn't prove that its lease ran out, so it is waited for
    // all the same; without a lease it is gone at once.
    pub(crate) leased: bool,
}

// What is left of the replicas that hold every acknowledged write, once one of
// their workers is forgotten.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Remains {
    Enough,

    // Fewer than a majority, so that writes which only the others held may be
    // gone.
    Few { left: usize },

    Nothing,
}

// Takes a forgotten worker out of the replicas. `previous` are the replicas
// before a change that isn't done, which hold everything until it is.
pub(crate) fn forget(
    replicas: &mut Vec<NodeId>,
    previous: &mut Vec<NodeId>,
    node: NodeId,
) -> Remains {
    let changing = !previous.is_empty();
    let holders = if changing { &previous } else { &replicas };
    let before = holders.len();
    let left = holders.iter().filter(|holder| **holder != node).count();
    replicas.retain(|replica| *replica != node);
    previous.retain(|replica| *replica != node);
    if left == before || left >= majority(before) {
        Remains::Enough
    } else if left > 0 {
        Remains::Few { left }
    } else {
        Remains::Nothing
    }
}

// Whether nobody would have what these replicas hold once a worker is
// forgotten.
pub(crate) fn keeps_alone(replicas: &[NodeId], previous: &[NodeId], node: NodeId) -> bool {
    let holders = if previous.is_empty() {
        replicas
    } else {
        previous
    };
    holders == [node]
}

// The workers as the leader sees them in one pass.
pub(crate) struct Workers {
    reach: BTreeMap<NodeId, Reach>,

    // The live ones, with how many replicas each keeps.
    candidates: Vec<Candidate>,
}

impl Workers {
    // `replicas` names the worker of every replica there is.
    pub(crate) fn observe(
        connection: &Connection,
        contacts: &[WorkerContact],
        patience: Patience,
        replicas: impl IntoIterator<Item = NodeId>,
    ) -> Result<Self> {
        let mut load: BTreeMap<NodeId, usize> = BTreeMap::new();
        for node in replicas {
            *load.entry(node).or_default() += 1;
        }

        let mut reach = BTreeMap::new();
        let mut candidates = Vec::new();
        for contact in contacts {
            let state = observed(connection, contact, patience)?;
            reach.insert(contact.node, state);
            if state == Reach::Live {
                candidates.push(Candidate {
                    node: contact.node,
                    load: load.get(&contact.node).copied().unwrap_or_default(),
                    labels: contact.labels.clone(),
                });
            }
        }
        Ok(Self { reach, candidates })
    }

    // A worker the leader has no report of counts as just gone silent.
    pub(crate) fn reach(&self, node: NodeId) -> Reach {
        self.reach.get(&node).copied().unwrap_or(Reach::Silent(0))
    }

    pub(crate) fn live(&self, node: NodeId) -> bool {
        self.reach(node) == Reach::Live
    }

    pub(crate) fn draining(&self, node: NodeId) -> bool {
        self.reach(node) == Reach::Draining
    }

    // How long a worker has been silent that isn't given up yet.
    pub(crate) fn silent_ms(&self, node: NodeId) -> Option<u64> {
        match self.reach(node) {
            Reach::Silent(ms) => Some(ms),
            Reach::Live | Reach::Draining | Reach::Gone => None,
        }
    }

    pub(crate) fn candidates(&self) -> &[Candidate] {
        &self.candidates
    }

    // Whether a majority of `replicas` answer the leader, or there are none.
    pub(crate) fn quorum(&self, replicas: &[NodeId]) -> bool {
        let reachable = replicas
            .iter()
            .filter(|node| self.reach(**node).reachable())
            .count();
        replicas.is_empty() || reachable >= majority(replicas.len())
    }

    // Counts replicas that moved from the workers `old` to `new`.
    pub(crate) fn replace(&mut self, old: &[NodeId], new: &[NodeId]) {
        for candidate in &mut self.candidates {
            if old.contains(&candidate.node) {
                candidate.load = candidate.load.saturating_sub(1);
            }

            if new.contains(&candidate.node) {
                candidate.load += 1;
            }
        }
    }
}

fn observed(connection: &Connection, contact: &WorkerContact, patience: Patience) -> Result<Reach> {
    let lost = failure::lost(connection, contact.node)?;
    if lost && !patience.leased {
        return Ok(Reach::Gone);
    }

    if lost || !contact.online || contact.silent_ms >= patience.gone_ms {
        return Ok(if contact.silent_ms >= patience.gone_ms {
            Reach::Gone
        } else {
            Reach::Silent(contact.silent_ms)
        });
    }

    if !contact.ingress
        || drain::draining(connection, contact.node)?.is_some()
        || leaving::get(connection, contact.node)?.is_some()
    {
        return Ok(Reach::Draining);
    }
    Ok(Reach::Live)
}

pub(crate) fn list(nodes: &[NodeId]) -> String {
    nodes
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}
