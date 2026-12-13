use std::collections::{BTreeMap, BTreeSet};

use capsid_model::{NodeId, cluster::Labels};

// A worker that may take a replica: how many it keeps already, and its labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub node: NodeId,

    pub load: usize,

    pub labels: Labels,
}

// The replicas of something kept on `count` workers: those of `keep` that
// may stay, in order, then workers from `candidates`, each time the one whose
// value of the `spread` label the chosen hold least, then the one that keeps
// the fewest replicas. A worker without the label counts as a value of its
// own.
pub fn choose(
    keep: &[NodeId],
    candidates: &[Candidate],
    spread: Option<&str>,
    count: usize,
) -> Vec<NodeId> {
    let mut chosen: Vec<NodeId> = Vec::new();
    for node in keep {
        if chosen.len() < count && !chosen.contains(node) {
            chosen.push(*node);
        }
    }

    while chosen.len() < count {
        let mut held: BTreeMap<&str, usize> = BTreeMap::new();
        for candidate in candidates
            .iter()
            .filter(|candidate| chosen.contains(&candidate.node))
        {
            if let Some(value) = label(candidate, spread) {
                *held.entry(value).or_default() += 1;
            }
        }

        let next = candidates
            .iter()
            .filter(|candidate| !chosen.contains(&candidate.node))
            .min_by_key(|candidate| {
                let spread_held = label(candidate, spread)
                    .map_or(0, |value| held.get(value).copied().unwrap_or_default());
                (spread_held, candidate.load, candidate.node)
            });
        let Some(next) = next else {
            break;
        };
        chosen.push(next.node);
    }
    chosen
}

fn label<'a>(candidate: &'a Candidate, spread: Option<&str>) -> Option<&'a str> {
    candidate.labels.get(spread?)
}

// The replicas that must answer for a set of them to decide.
pub fn majority(replicas: usize) -> usize {
    replicas / 2 + 1
}

// Whether two lists of replicas name the same workers, in any order.
pub fn same_set(a: &[NodeId], b: &[NodeId]) -> bool {
    let a: BTreeSet<NodeId> = a.iter().copied().collect();
    let b: BTreeSet<NodeId> = b.iter().copied().collect();
    a == b
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn holders(zones: &[(&str, usize)]) -> Result<Vec<Candidate>> {
        let mut nodes: Vec<NodeId> = zones.iter().map(|_| NodeId::new()).collect();
        nodes.sort();
        zones
            .iter()
            .zip(nodes)
            .map(|((zone, load), node)| {
                Ok(Candidate {
                    node,
                    load: *load,
                    labels: if zone.is_empty() {
                        Labels::default()
                    } else {
                        format!("zone={zone}").parse()?
                    },
                })
            })
            .collect()
    }

    fn zones(chosen: &[NodeId], candidates: &[Candidate]) -> Vec<String> {
        let mut zones: Vec<String> = chosen
            .iter()
            .map(|node| {
                candidates
                    .iter()
                    .find(|holder| holder.node == *node)
                    .and_then(|holder| holder.labels.get("zone").map(str::to_owned))
                    .unwrap_or_default()
            })
            .collect();
        zones.sort();
        zones
    }

    #[test]
    fn test_three_zones_get_one_replica_each() -> Result {
        let candidates = holders(&[("a", 0), ("a", 0), ("b", 1), ("b", 0), ("c", 2)])?;
        let chosen = choose(&[], &candidates, Some("zone"), 3);
        assert_eq!(zones(&chosen, &candidates), ["a", "b", "c"]);

        Ok(())
    }

    #[test]
    fn test_two_zones_get_two_replicas_and_one() -> Result {
        let candidates = holders(&[("a", 0), ("a", 0), ("b", 0), ("b", 0)])?;
        let chosen = choose(&[], &candidates, Some("zone"), 3);
        assert_eq!(chosen.len(), 3);
        let zones = zones(&chosen, &candidates);
        assert!(zones == ["a", "a", "b"] || zones == ["a", "b", "b"]);

        Ok(())
    }

    #[test]
    fn test_kept_replicas_stay_first_and_load_breaks_ties() -> Result {
        let candidates = holders(&[("", 5), ("", 1), ("", 0), ("", 3)])?;
        let keep = [candidates[0].node];
        let chosen = choose(&keep, &candidates, None, 3);
        assert_eq!(
            chosen,
            [candidates[0].node, candidates[2].node, candidates[1].node]
        );
        assert_eq!(choose(&[], &candidates[..1], None, 3).len(), 1);
        assert_eq!(choose(&[], &[], None, 3), Vec::<NodeId>::new());

        Ok(())
    }
}
