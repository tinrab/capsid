use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

use capsid_model::{
    InstanceId, NodeId,
    placement::{Priority, Rejection, Resource},
    time::UnixMillis,
};

use crate::score::{Inputs, Request, evaluate};

// A running sandbox that reserved less memory than its size, so it may have to
// sleep to make room for others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Giver {
    pub id: InstanceId,

    pub priority: Priority,

    // Since when nobody uses it; `None` for one that is busy.
    pub idle_since: Option<UnixMillis>,

    // Since when it stands still for want of memory.
    pub stalled_since: Option<UnixMillis>,

    // It woke a moment ago.
    pub fresh: bool,

    pub reserved_mib: u64,

    // What it has beyond that.
    pub granted_mib: u64,
}

impl Giver {
    pub fn freed_mib(&self) -> u64 {
        self.reserved_mib.saturating_add(self.granted_mib)
    }

    // The idle ones go first, the longest idle before the others. Of the busy
    // ones the least important goes first, then one that still runs, since one
    // that stands still falls asleep slowly, and then the largest.
    fn order(&self) -> impl Ord + use<> {
        (
            self.idle_since.is_none(),
            self.idle_since,
            self.priority,
            self.stalled_since.is_some(),
            Reverse(self.granted_mib),
            self.id,
        )
    }

    // Whether it makes room for something of priority `most`; an idle one does
    // for anything. One that just woke gets to do something first.
    fn yields_to(&self, most: Option<Priority>) -> bool {
        self.idle_since.is_some() || !self.fresh && most.is_some_and(|most| self.priority <= most)
    }
}

fn in_order<'a>(
    givers: impl IntoIterator<Item = &'a Giver>,
    most: Option<Priority>,
) -> Vec<&'a Giver> {
    let mut eligible: Vec<&Giver> = givers
        .into_iter()
        .filter(|giver| giver.yields_to(most))
        .collect();
    eligible.sort_by_key(|giver| giver.order());
    eligible
}

// The sandboxes of one worker that give way so that the others there get
// `missing_mib`. Busy ones do only for one that stands still, or that waits to
// start, whose highest priority is `starting`. The most important of those that
// stand still stays, unless one that starts is as important.
pub fn give_way(givers: &[Giver], missing_mib: u64, starting: Option<Priority>) -> Vec<InstanceId> {
    let kept = givers
        .iter()
        .filter_map(|giver| Some((giver.priority, Reverse(giver.stalled_since?), giver.id)))
        .max()
        .filter(|(priority, ..)| starting.is_none_or(|starting| starting < *priority));
    let most = kept.map(|(priority, ..)| priority).or(starting);
    let mut freed = 0_u64;
    let mut leaving = Vec::new();
    for giver in in_order(givers, most) {
        if freed >= missing_mib {
            break;
        }

        if kept.is_some_and(|(.., id)| id == giver.id) {
            continue;
        }

        freed = freed.saturating_add(giver.freed_mib());
        leaving.push(giver.id);
    }
    leaving
}

// The worker that has room for a request once these sandboxes sleep, beside
// those that leave already.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relief {
    pub node: NodeId,

    pub sleepers: Vec<InstanceId>,
}

// Where the fewest `givers` have to sleep so that a request finds the memory
// that alone it lacks, once the `leaving` ones are gone. Only idle ones do,
// unless `presses`. A worker whose memory is promised once has no givers.
pub fn make_room(
    inputs: &Inputs<'_>,
    request: &Request<'_>,
    givers: &BTreeMap<NodeId, Vec<Giver>>,
    leaving: &BTreeSet<InstanceId>,
    presses: bool,
) -> Option<Relief> {
    let most = presses.then_some(request.demand.priority);
    let mut found: Option<Relief> = None;
    for node in inputs.nodes.iter().filter(|node| request.allows(node)) {
        let worker = node.candidate.node;
        let mut excluded: Vec<InstanceId> = inputs
            .residents
            .iter()
            .filter(|resident| resident.worker == worker)
            .filter_map(|resident| resident.id)
            .filter(|id| leaving.contains(id))
            .collect();
        let gone = excluded.len();
        let mut candidates = in_order(givers.get(&worker).into_iter().flatten(), most)
            .into_iter()
            .filter(|giver| Some(giver.id) != request.restarting && !leaving.contains(&giver.id));
        loop {
            match evaluate(inputs, node, request, &excluded) {
                Ok(_) => {
                    let sleepers = excluded.split_off(gone);
                    if found
                        .as_ref()
                        .is_none_or(|best| sleepers.len() < best.sleepers.len())
                    {
                        found = Some(Relief {
                            node: worker,
                            sleepers,
                        });
                    }

                    break;
                }
                Err(Rejection::Capacity {
                    resource: Resource::Memory,
                }) => match candidates.next() {
                    Some(giver) => excluded.push(giver.id),
                    None => break,
                },
                Err(_) => break,
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn giver(priority: u8, granted_mib: u64) -> Result<Giver> {
        Ok(Giver {
            id: InstanceId::new(),
            priority: priority.try_into()?,
            idle_since: None,
            stalled_since: None,
            fresh: false,
            reserved_mib: 512,
            granted_mib,
        })
    }

    #[test]
    fn test_the_longest_idle_give_way_before_the_least_important_and_no_more_than_needed() -> Result
    {
        let longest = Giver {
            idle_since: Some(UnixMillis::from_ms(1)),
            ..giver(9, 0)?
        };
        let idle = Giver {
            idle_since: Some(UnixMillis::from_ms(2)),
            ..giver(9, 0)?
        };
        let (small, large) = (giver(1, 100)?, giver(1, 1000)?);
        let woken = Giver {
            fresh: true,
            ..giver(0, 1000)?
        };
        let important = giver(8, 1000)?;
        let stalled = Giver {
            stalled_since: Some(UnixMillis::from_ms(3)),
            ..giver(5, 1000)?
        };
        let mut givers = vec![
            important,
            small.clone(),
            woken,
            stalled,
            idle.clone(),
            large.clone(),
            longest.clone(),
        ];
        assert_eq!(give_way(&givers, 1, None), [longest.id]);
        assert_eq!(give_way(&givers, 513, None), [longest.id, idle.id]);
        assert_eq!(
            give_way(&givers, 10_000, None),
            [longest.id, idle.id, large.id, small.id]
        );

        // Nobody stands still, so no busy one has to go.
        givers.retain(|giver| giver.stalled_since.is_none());
        assert_eq!(give_way(&givers, 10_000, None), [longest.id, idle.id]);
        Ok(())
    }
}
