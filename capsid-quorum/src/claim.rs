use std::collections::{BTreeMap, BTreeSet};

use capsid_core::ErrorReport as _;
use capsid_error::{Error, Result};
use capsid_model::{NodeId, cluster::majority};

// The replicas a claim asks: a majority of `replicas` must answer, and while
// a change of them is unsettled one of `previous`, those before the change.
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
            refused: None,
            missed: BTreeMap::new(),
        }
    }

    pub fn answered(&mut self, node: NodeId, answer: T) {
        self.answers.insert(node, answer);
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

    pub fn replicas(&self) -> &[NodeId] {
        &self.quorum.replicas
    }

    // Whether the other answers can't change what the claim comes to: it was
    // refused, or it reached its majorities.
    pub fn is_decided(&self) -> bool {
        self.refused.is_some()
            || self
                .quorum
                .missing(|node| self.answers.contains_key(node))
                .is_none()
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

#[cfg(test)]
mod tests {
    use capsid_core::Category;

    use super::*;

    #[test]
    fn test_a_claim_needs_a_majority_of_the_replicas_and_of_those_before() {
        let nodes: Vec<NodeId> = (0..5).map(|_| NodeId::new()).collect();
        let mut claim = ClaimAnswers::new(Quorum {
            replicas: nodes[..3].to_vec(),
            previous: nodes[2..].to_vec(),
        });
        claim.answered(nodes[0], ());
        claim.answered(nodes[2], ());
        claim.missed(nodes[3], &Error::busy("it is down"));
        assert!(!claim.is_decided());
        let error = claim.check("a log").err();
        assert_eq!(error.as_ref().map(Error::category), Some(Category::Busy));
        assert!(error.is_some_and(|error| error.to_string().contains("it is down")));

        claim.answered(nodes[4], ());
        assert!(claim.is_decided());
        assert!(claim.check("a log").is_ok());

        claim.refused(7);
        claim.refused(6);
        let error = claim.check("a log").err();
        assert!(error.is_some_and(|error| error.to_string().contains("generation 7")));
    }
}
