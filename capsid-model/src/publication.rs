use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeInclusive,
    time::Duration,
};

use capsid_core::{
    range,
    units::{HOUR_MS, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AttemptId, InstanceId, ProcessIdentity, RevisionId, Validate, error::Result, time::UnixMillis,
    versions, workload::MAX_REPLICAS,
};

pub const MAX_ROUTED_ATTEMPTS: usize = MAX_REPLICAS as usize;

// How old a publisher's connection sample may be before observers ignore it.
pub const SAMPLE_MAX_AGE_MS: u64 = 5_000;

// The most connections a published service may ask for, and the default for TCP.
pub const MAX_SERVICE_CONNECTIONS: u32 = 1024;

// Every hop on the way to a replica closes a connection that is silent for longer.
const MAX_IDLE_MS: u64 = 5 * MINUTE_MS;

// What everyone who accepts connections for a service does with one that has
// no replica to go to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Admission {
    // Of the autoscale policy that this follows.
    pub generation: u64,

    // Keep it until a replica is ready, rather than turn it away.
    pub hold: bool,

    // No worker has room for a replica, so holding it would not help.
    pub full: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Tcp {
    pub max_connections: u32,

    // Closes a connection on which nothing is sent for this long, so that it
    // doesn't keep the service up.
    pub idle_timeout_ms: u64,

    // Of those, how many may wait for a replica.
    pub max_waiting: u32,

    pub activation_timeout_ms: u64,
}

impl Tcp {
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_millis(self.idle_timeout_ms)
    }

    pub fn activation_timeout(&self) -> Duration {
        Duration::from_millis(self.activation_timeout_ms)
    }
}

impl Default for Tcp {
    fn default() -> Self {
        Self {
            max_connections: MAX_SERVICE_CONNECTIONS,
            idle_timeout_ms: MAX_IDLE_MS,
            max_waiting: 32,
            activation_timeout_ms: 60_000,
        }
    }
}

impl Validate for Tcp {
    fn validate(&self) -> Result<()> {
        range::check(
            "tcp max_connections",
            self.max_connections,
            1..=MAX_SERVICE_CONNECTIONS,
        )?;
        range::check(
            "tcp idle_timeout_ms",
            self.idle_timeout_ms,
            SECOND_MS..=MAX_IDLE_MS,
        )?;
        range::check(
            "tcp max_waiting",
            self.max_waiting,
            1..=MAX_SERVICE_CONNECTIONS,
        )?;
        range::check(
            "tcp activation_timeout_ms",
            self.activation_timeout_ms,
            1..=HOUR_MS,
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PublicationTarget {
    pub revision: RevisionId,

    pub instance: InstanceId,

    pub attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub sampled_at: Option<UnixMillis>,

    pub generation: Option<u64>,

    pub targets: Vec<PublicationTarget>,

    pub bound: bool,

    pub process: Option<ProcessIdentity>,

    pub waiting: u32,

    pub connections: BTreeMap<AttemptId, u32>,

    pub error: Option<String>,
}

// The percentages of traffic a canary revision may take.
pub const SPLIT_PERCENT: RangeInclusive<u8> = 1..=99;

// The share of new connections and requests an update's revision takes while
// its canaries wait for promotion; the other backends share the rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Split {
    pub revision: RevisionId,

    pub percent: u8,
}

impl Split {
    pub fn valid(&self) -> bool {
        SPLIT_PERCENT.contains(&self.percent)
    }
}

// How many of the first `turn` picks go to the canaries: `percent` of every
// hundred, spread so that ten percent is every tenth pick.
fn canary_picks(percent: u8, turn: usize) -> usize {
    let percent = usize::from(percent);
    (turn / 100)
        .wrapping_mul(percent)
        .wrapping_add(turn % 100 * percent / 100)
}

fn rotate<T>(items: &mut [T], turn: usize) {
    if !items.is_empty() {
        let start = turn % items.len();
        items.rotate_left(start);
    }
}

// A random pick number for `ordered`, for a caller that keeps no turn of
// its own, so its connections spread over the backends.
pub fn random_turn() -> usize {
    let mut bytes = [0; size_of::<usize>()];
    bytes.copy_from_slice(&Uuid::new_v4().as_bytes()[..size_of::<usize>()]);
    usize::from_ne_bytes(bytes)
}

// The order to try `backends` in for pick number `turn`. Without a split it is
// round robin over all of them. With one, the picks that fall to the canaries
// try them first and the others try the rest first, each group in its own
// round robin; the other group follows, so a busy or failed backend falls
// through to it and an empty group gives the other all traffic.
pub fn ordered<T>(
    mut backends: Vec<T>,
    turn: usize,
    percent: Option<u8>,
    canary: impl Fn(&T) -> bool,
) -> Vec<T> {
    let Some(percent) = percent else {
        rotate(&mut backends, turn);
        return backends;
    };
    let (mut canaries, mut others): (Vec<T>, Vec<T>) = backends.into_iter().partition(canary);
    let picks = canary_picks(percent, turn);
    rotate(&mut canaries, picks);
    rotate(&mut others, turn.wrapping_sub(picks));
    let (mut first, second) = if canary_picks(percent, turn.wrapping_add(1)) > picks {
        (canaries, others)
    } else {
        (others, canaries)
    };
    first.extend(second);
    first
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub version: u32,
    pub generation: u64,
    pub targets: Vec<PublicationTarget>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split: Option<Split>,
}

impl Route {
    pub fn valid(&self) -> bool {
        if self.version != versions::STATE_RECORD
            || self.targets.len() > MAX_ROUTED_ATTEMPTS
            || self.split.is_some_and(|split| !split.valid())
        {
            return false;
        }

        let mut attempts = BTreeSet::new();
        let mut instances = BTreeSet::new();
        self.targets
            .iter()
            .all(|target| attempts.insert(target.attempt) && instances.insert(target.instance))
    }

    pub fn follows(&self, previous: Option<&Self>) -> bool {
        self.version == versions::STATE_RECORD
            && previous.is_none_or(|old| self.generation > old.generation || self == old)
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn target() -> PublicationTarget {
        PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }

    #[test]
    fn test_a_route_to_the_most_replicas_fits_a_state_file() -> Result {
        const MAX_STATE_FILE_BYTES: usize = 512 * 1024;
        let route = Route {
            version: versions::STATE_RECORD,
            generation: u64::MAX,
            targets: (0..MAX_ROUTED_ATTEMPTS).map(|_| target()).collect(),
            split: None,
        };
        assert!(route.valid());
        assert!(serde_json::to_vec_pretty(&route)?.len() < MAX_STATE_FILE_BYTES / 4);
        Ok(())
    }

    #[test]
    fn test_route_generations_reject_backwards_and_same_generation_target_changes() {
        let current = Route {
            version: versions::STATE_RECORD,
            generation: 4,
            targets: vec![target()],
            split: None,
        };
        assert!(current.follows(Some(&current)));
        assert!(
            !Route {
                generation: 3,
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            !Route {
                targets: Vec::new(),
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            Route {
                generation: 5,
                targets: Vec::new(),
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            !Route {
                version: versions::STATE_RECORD + 1,
                generation: 5,
                ..current.clone()
            }
            .follows(Some(&current))
        );
    }

    // The backend each of the first `count` picks tries first, among two
    // canaries `c0` and `c1` and two others `o0` and `o1`.
    fn firsts(percent: Option<u8>, count: usize) -> Vec<&'static str> {
        (0..count)
            .map(|turn| {
                ordered(vec!["o0", "c0", "o1", "c1"], turn, percent, |backend| {
                    backend.starts_with('c')
                })[0]
            })
            .collect()
    }

    #[test]
    fn test_a_split_spreads_its_share_and_rotates_within_each_revision() {
        let picks = firsts(Some(10), 100);
        let canaries: Vec<usize> = (0..100)
            .filter(|turn| picks[*turn].starts_with('c'))
            .collect();
        assert_eq!(canaries, (0..10).map(|n| n * 10 + 9).collect::<Vec<_>>());
        assert_eq!(picks[9], "c0");
        assert_eq!(picks[19], "c1");
        assert_eq!(picks[29], "c0");
        assert_eq!(&picks[..3], ["o0", "o1", "o0"]);

        for percent in [1, 25, 50, 99] {
            let count = firsts(Some(percent), 1000)
                .iter()
                .filter(|backend| backend.starts_with('c'))
                .count();
            assert_eq!(count, usize::from(percent) * 10, "{percent}");
        }

        // Without a split, every backend takes its turn.
        assert_eq!(firsts(None, 4), ["o0", "c0", "o1", "c1"]);
    }

    #[test]
    fn test_a_split_with_an_empty_revision_sends_everything_to_the_other() {
        for turn in 0..100 {
            let order = ordered(vec!["o0", "o1"], turn, Some(50), |b| b.starts_with('c'));
            assert_eq!(order.len(), 2);
            let order = ordered(vec!["c0"], turn, Some(50), |b| b.starts_with('c'));
            assert_eq!(order, ["c0"]);
        }

        // The group a pick does not fall to still follows, for failover.
        assert_eq!(
            ordered(vec!["o0", "c0"], 0, Some(10), |b| b.starts_with('c')),
            ["o0", "c0"]
        );
        assert_eq!(
            ordered(vec!["o0", "c0"], 9, Some(10), |b| b.starts_with('c')),
            ["c0", "o0"]
        );
    }
}
