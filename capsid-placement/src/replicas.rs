use std::collections::BTreeMap;

use capsid_model::{NodeId, cluster::Labels};

// A worker that may take a replica: how many it keeps already, and its labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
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
    candidates: &[Holder],
    spread: Option<&str>,
    count: usize,
) -> Vec<NodeId> {
    let mut chosen: Vec<NodeId> = Vec::new();
    for node in keep {
        if chosen.len() < count && !chosen.contains(node) {
            chosen.push(*node);
        }
    }

    let value = |node: NodeId| -> Option<String> {
        let key = spread?;
        candidates
            .iter()
            .find(|holder| holder.node == node)
            .and_then(|holder| holder.labels.get(key).map(str::to_owned))
    };
    while chosen.len() < count {
        let mut held: BTreeMap<Option<String>, usize> = BTreeMap::new();
        for node in &chosen {
            *held.entry(value(*node)).or_default() += 1;
        }

        let next = candidates
            .iter()
            .filter(|holder| !chosen.contains(&holder.node))
            .min_by_key(|holder| {
                let spread_held = match spread {
                    Some(key) => {
                        let label = holder.labels.get(key).map(str::to_owned);
                        if label.is_none() {
                            0
                        } else {
                            held.get(&label).copied().unwrap_or_default()
                        }
                    }
                    None => 0,
                };
                (spread_held, holder.load, holder.node)
            });
        match next {
            Some(holder) => chosen.push(holder.node),
            None => break,
        }
    }
    chosen
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn holders(zones: &[(&str, usize)]) -> Result<Vec<Holder>> {
        let mut nodes: Vec<NodeId> = zones.iter().map(|_| NodeId::new()).collect();
        nodes.sort();
        zones
            .iter()
            .zip(nodes)
            .map(|((zone, load), node)| {
                Ok(Holder {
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

    fn zones(chosen: &[NodeId], candidates: &[Holder]) -> Vec<String> {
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
