use std::collections::{BTreeMap, BTreeSet};

use capsid_core::ErrorReport as _;
use capsid_error::{Error, Result};
use capsid_model::{NodeId, cluster::majority};

// The replicas a claim asks. A majority of `replicas` must answer, and while a
// change of them is unsettled, a majority of `previous`, those before it, too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quorum {
    pub replicas: Vec<NodeId>,

    pub previous: Vec<NodeId>,
}

impl Quorum {
    pub fn members(&self) -> BTreeSet<NodeId> {
        self.replicas
            .iter()
            .chain(&self.previous)
            .copied()
            .collect()
    }

    // How many of a set answered and how many must, for the first set
    // without its majority.
    fn missing(&self, answered: impl Fn(&NodeId) -> bool) -> Option<(usize, usize)> {
        [&self.replicas, &self.previous]
            .into_iter()
            .filter(|set| !set.is_empty())
            .map(|set| {
                let held = set.iter().filter(|node| answered(node)).count();
                (held, majority(set.len()))
            })
            .find(|(held, needed)| held < needed)
    }
}

// The answers to a claim so far.
#[derive(Debug, Clone)]
pub struct ClaimAnswers<T> {
    quorum: Quorum,

    answers: BTreeMap<NodeId, T>,

    // Those of the answers whose replica lost some of what it held: it took
    // the generation, but can't tell what was acknowledged.
    damaged: BTreeSet<NodeId>,

    // The newest generation a replica refused the claim for.
    refused: Option<u64>,

    // Why each of the others gave no answer, for the error.
    missed: BTreeMap<NodeId, String>,
}

impl<T> ClaimAnswers<T> {
    pub fn new(quorum: Quorum) -> Self {
        Self {
            quorum,
            answers: BTreeMap::new(),
            damaged: BTreeSet::new(),
            refused: None,
            missed: BTreeMap::new(),
        }
    }

    pub fn answered(&mut self, node: NodeId, answer: T) {
        self.answers.insert(node, answer);
    }

    pub fn damaged(&mut self, node: NodeId, answer: T) {
        self.answers.insert(node, answer);
        self.damaged.insert(node);
    }

    pub fn refused(&mut self, generation: u64) {
        self.refused = self.refused.max(Some(generation));
    }

    pub fn missed(&mut self, node: NodeId, error: &Error) {
        self.missed.insert(node, error.report().to_string());
    }

    pub fn answers(&self) -> &BTreeMap<NodeId, T> {
        &self.answers
    }

    // The answers of replicas that still hold all they acknowledged.
    pub fn whole(&self) -> impl Iterator<Item = (NodeId, &T)> {
        self.answers
            .iter()
            .filter(|(node, _)| !self.damaged.contains(node))
            .map(|(node, answer)| (*node, answer))
    }

    pub fn damaged_replicas(&self) -> &BTreeSet<NodeId> {
        &self.damaged
    }

    // Why the whole replicas that answered may lack something acknowledged,
    // if they may. What a majority of a set acknowledged is on one of any
    // `len - majority + 1` of its replicas.
    pub fn uncertain(&self) -> Option<String> {
        [&self.quorum.replicas, &self.quorum.previous]
            .into_iter()
            .filter(|set| !set.is_empty())
            .find_map(|set| {
                let whole = set
                    .iter()
                    .filter(|node| self.answers.contains_key(node) && !self.damaged.contains(node))
                    .count();
                let needed = set.len() - majority(set.len()) + 1;
                (whole < needed).then(|| {
                    let damaged: Vec<String> = set
                        .iter()
                        .filter(|node| self.damaged.contains(node))
                        .map(ToString::to_string)
                        .collect();
                    format!(
                        "{whole} of the {needed} undamaged replicas it needs answered; damaged: {}",
                        damaged.join(", ")
                    )
                })
            })
    }

    pub fn replicas(&self) -> &[NodeId] {
        &self.quorum.replicas
    }

    // Whether the other answers can't change what the claim comes to: it was
    // refused, or it reached its majorities.
    pub fn is_decided(&self) -> bool {
        self.refused.is_some()
            || (self
                .quorum
                .missing(|node| self.answers.contains_key(node))
                .is_none()
                && self.uncertain().is_none())
    }

    // Fails when a replica refused the claim of `what`, or too few answered.
    pub fn check(&self, what: &str) -> Result<()> {
        if let Some(generation) = self.refused {
            return Err(Error::conflict(format!(
                "the claim of {what} was refused: it moved to generation {generation}"
            )));
        }

        let Some((held, needed)) = self.quorum.missing(|node| self.answers.contains_key(node))
        else {
            return Ok(());
        };
        let missed: Vec<String> = self
            .missed
            .iter()
            .map(|(node, reason)| format!("worker {node}: {reason}"))
            .collect();
        Err(Error::busy(format!(
            "the claim of {what} reached {held} of the {needed} replicas it needs ({})",
            missed.join("; ")
        )))
    }
}
