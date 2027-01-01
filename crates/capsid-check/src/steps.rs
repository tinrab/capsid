use std::{fmt, iter, str::FromStr};

use capsid_core::{
    is_default, named_enum,
    random::Rng,
    units::{MINUTE_MS, SECOND_MS},
};
use capsid_model::{Validate as _, fault};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    subject::Subject,
};

pub(crate) const MAX_STEPS: usize = 200;

const HOLDER: &str = "holder";

const FOLLOWER: &str = "follower";

const ALL: &str = "all";

// The first fault hits a database that worked for a while.
const FIRST_QUIET_MS: u64 = 5 * SECOND_MS;

// The end of a run without a step.
const LAST_QUIET_MS: u64 = 10 * SECOND_MS;

// About how long the database takes to answer again after a step.
const RECOVERY_MS: u64 = 2 * SECOND_MS;

// One of so many steps hits the follower, with these in turn. It has no
// connection to the replicas.
const FOLLOWER_TURN: u32 = 3;

const FOLLOWER_KINDS: [Kind; 2] = [Kind::Kill, Kind::ApiPartition];

// A run that is shorter may have no time for two steps, of which the second can
// split a shard.
pub(crate) const MIN_SEEDED_MS: u64 = MINUTE_MS;

// How often a step hits the holder, in percent.
const AIM: u64 = 70;

// How often a kill or the loss of writes hits all replicas, in percent.
const TOGETHER: u64 = 25;

// How long what is over at once may take. Capsid ends it once it is done.
const MOMENT_MS: u64 = 10 * SECOND_MS;

// The longest between a split and a kill after it.
const SPLIT_LEAD_MS: u64 = 1_000;

// Whom a step hits: one replica by its number, the one that holds the claim of a
// shard when the step starts, which can be another shard for each step, all of
// them at once, or the service that follows the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Holder,

    Replica(u16),

    All,

    Follower,
}

capsid_core::text_serde!(Target);

impl FromStr for Target {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            HOLDER => Ok(Self::Holder),
            FOLLOWER => Ok(Self::Follower),
            ALL => Ok(Self::All),
            _ => value.parse().map(Self::Replica).map_err(|error| {
                Error::invalid(
                    "a step's target is `holder`, `all`, `follower`, or a replica's number",
                )
                .with_source(error)
            }),
        }
    }
}

impl fmt::Display for Target {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Holder => formatter.write_str(HOLDER),
            Self::Replica(ordinal) => ordinal.fmt(formatter),
            Self::All => formatter.write_str(ALL),
            Self::Follower => formatter.write_str(FOLLOWER),
        }
    }
}

// Not `deny_unknown_fields`, which serde can't keep with `flatten`; `Action`
// refuses what neither knows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    // How long nothing happens before it, once the database recovered from the
    // step before.
    pub quiet_ms: u64,

    #[serde(flatten)]
    pub action: Action,

    // Nothing for one that is over at once.
    #[serde(default, skip_serializing_if = "is_default")]
    pub duration_ms: u64,

    // The database is to split a shard so long after the step began, or before
    // one that is over at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    // The process ends at once, and starts again by its policy.
    Kill { target: Target },

    // The VM stands still.
    Pause { target: Target },

    // The VM's clock is wrong.
    Clock { target: Target, offset_ms: i64 },

    // The replica's volume is slow.
    DiskSlow { target: Target, per_second: u32 },

    // The replica's volume fails every read and write, and the replica starts
    // again at the end.
    DiskFail { target: Target },

    // The replica's volume has no free space.
    DiskFull { target: Target },

    // The replica's disks get only what it syncs, and at the end it's killed.
    LoseWrites { target: Target },

    // The replica starts again with empty volumes.
    LoseVolumes { target: Target },

    // The replica and the others can't reach each other.
    Partition { target: Target },

    // What the replica and the others send each other is late.
    Delay { target: Target, ms: u32 },

    // The replica can't reach Capsid, while it answers its clients.
    ApiPartition { target: Target },

    // The replica's calls to Capsid are late.
    ApiDelay { target: Target, ms: u32 },

    // Of the replica's writes to Capsid, one of each `one_in` is done and
    // answered with a timeout.
    LostAnswers { target: Target, one_in: u32 },

    // The holder can't reach Capsid, and loses its claim meanwhile, so it
    // doesn't know when another replica takes over.
    TakeClaim,

    // Another worker takes a shard's writes.
    LedgerMove,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Kind {
        Kill = "kill",
        Pause = "pause",
        Clock = "clock",
        DiskSlow = "disk_slow",
        DiskFail = "disk_fail",
        DiskFull = "disk_full",
        LoseWrites = "lose_writes",
        LoseVolumes = "lose_volumes",
        Partition = "partition",
        Delay = "delay",
        ApiPartition = "api_partition",
        ApiDelay = "api_delay",
        LostAnswers = "lost_answers",
        TakeClaim = "take_claim",
        LedgerMove = "ledger_move",
    }
}

impl Kind {
    // Whether it may hit all replicas at once, as a power cut does.
    fn hits_all(self) -> bool {
        matches!(self, Self::Kill | Self::LoseWrites)
    }
}

impl Action {
    pub(crate) fn kind(&self) -> Kind {
        match self {
            Self::Kill { .. } => Kind::Kill,
            Self::Pause { .. } => Kind::Pause,
            Self::Clock { .. } => Kind::Clock,
            Self::DiskSlow { .. } => Kind::DiskSlow,
            Self::DiskFail { .. } => Kind::DiskFail,
            Self::DiskFull { .. } => Kind::DiskFull,
            Self::LoseWrites { .. } => Kind::LoseWrites,
            Self::LoseVolumes { .. } => Kind::LoseVolumes,
            Self::Partition { .. } => Kind::Partition,
            Self::Delay { .. } => Kind::Delay,
            Self::ApiPartition { .. } => Kind::ApiPartition,
            Self::ApiDelay { .. } => Kind::ApiDelay,
            Self::LostAnswers { .. } => Kind::LostAnswers,
            Self::TakeClaim => Kind::TakeClaim,
            Self::LedgerMove => Kind::LedgerMove,
        }
    }

    // Whether it is over at once.
    pub(crate) fn momentary(&self) -> bool {
        matches!(
            self,
            Self::Kill { .. } | Self::LoseVolumes { .. } | Self::LedgerMove
        )
    }

    // Nothing for a move, which hits the ledger and no replica.
    pub(crate) fn target(&self) -> Option<Target> {
        match self {
            Self::Kill { target }
            | Self::Pause { target }
            | Self::Clock { target, .. }
            | Self::DiskSlow { target, .. }
            | Self::DiskFail { target }
            | Self::DiskFull { target }
            | Self::LoseWrites { target }
            | Self::LoseVolumes { target }
            | Self::Partition { target }
            | Self::Delay { target, .. }
            | Self::ApiPartition { target }
            | Self::ApiDelay { target, .. }
            | Self::LostAnswers { target, .. } => Some(*target),
            Self::TakeClaim => Some(Target::Holder),
            Self::LedgerMove => None,
        }
    }
}

impl Step {
    // The fault that hits the replica `ordinal`, the follower, or `shard`.
    pub(crate) fn fault(&self, subject: &Subject, ordinal: u16, shard: u32) -> Result<fault::Spec> {
        let replica = |ordinal| fault::Target::Replica {
            workload: subject.workload.clone(),
            ordinal,
        };
        let follower = subject
            .follower
            .as_ref()
            .filter(|_| self.action.target() == Some(Target::Follower))
            .map(|follower| fault::Target::Replica {
                workload: follower.clone(),
                ordinal: 0,
            });
        let others = || {
            (0..subject.replicas)
                .filter(|other| follower.is_some() || *other != ordinal)
                .map(replica)
                .collect()
        };
        let instance = follower.clone().unwrap_or_else(|| replica(ordinal));
        let api = || vec![fault::Target::Api];
        let volume = subject.volume.clone();
        let kind = match self.action {
            Action::Kill { .. } => fault::Kind::Kill { instance },
            Action::Pause { .. } => fault::Kind::Pause { instance },
            Action::Clock { offset_ms, .. } => fault::Kind::Clock {
                instance,
                offset_ms,
            },
            Action::DiskSlow { per_second, .. } => fault::Kind::DiskSlow {
                instance,
                volume,
                per_second,
            },
            Action::DiskFail { .. } => fault::Kind::DiskFail { instance, volume },
            Action::DiskFull { .. } => fault::Kind::DiskFull { instance, volume },
            Action::LoseWrites { .. } => fault::Kind::LoseWrites { instance },
            Action::LoseVolumes { .. } => fault::Kind::LoseVolumes { instance },
            Action::Partition { .. } => fault::Kind::Partition {
                between: vec![instance],
                and: others(),
            },
            Action::Delay { ms, .. } => fault::Kind::Delay {
                between: vec![instance],
                and: others(),
                ms,
            },
            Action::ApiPartition { .. } | Action::TakeClaim => fault::Kind::Partition {
                between: vec![instance],
                and: api(),
            },
            Action::ApiDelay { ms, .. } => fault::Kind::Delay {
                between: vec![instance],
                and: api(),
                ms,
            },
            Action::LostAnswers { one_in, .. } => fault::Kind::LostAnswers { instance, one_in },
            Action::LedgerMove => fault::Kind::LedgerMove {
                ledger: subject
                    .ledger
                    .clone()
                    .ok_or_else(|| Error::invalid("a ledger moves only if the check names it"))?,
                shard,
            },
        };
        Ok(fault::Spec {
            kind,
            duration_ms: if self.action.momentary() {
                MOMENT_MS
            } else {
                self.duration_ms
            },
        })
    }

    pub(crate) fn check(&self, subject: &Subject) -> Result<()> {
        let kind = self.action.kind();
        if subject.without.contains(&kind) {
            return Err(Error::invalid(format!("{kind} can't hit this database")));
        }

        let ordinal = match self.action.target() {
            Some(Target::Holder) if subject.ledger.is_none() => {
                return Err(Error::invalid(format!(
                    "{kind} hits the holder of a ledger, which the check doesn't name"
                )));
            }
            Some(Target::Follower) if subject.follower.is_none() => {
                return Err(Error::invalid(format!(
                    "{kind} hits the follower, which the check doesn't name"
                )));
            }
            Some(Target::All) if !kind.hits_all() => {
                return Err(Error::invalid(format!("{kind} can't hit all replicas")));
            }
            Some(Target::Replica(ordinal)) if ordinal >= subject.replicas => {
                return Err(Error::invalid(format!(
                    "there is no replica {ordinal}; they count from 0"
                )));
            }
            Some(Target::Replica(ordinal)) => ordinal,
            Some(Target::Holder | Target::All | Target::Follower) | None => 0,
        };
        Ok(self.fault(subject, ordinal, 0)?.validate()?)
    }

    fn total_ms(&self) -> u64 {
        let lead = self.split_ms.filter(|_| self.action.momentary());
        self.quiet_ms + self.duration_ms + lead.unwrap_or_default() + RECOVERY_MS
    }
}

// The steps of a seed, for about `duration_ms`: half of the kinds that are
// possible, so that each seed tries another mix. First comes what every run needs:
// where replicas claim shards, the loss of a claim while its holder is alive, and
// otherwise a kill of each replica. With `splits`, every second step splits a
// shard too, and of three steps one hits the follower, if there is one.
pub(crate) fn seeded(seed: u64, subject: &Subject, splits: bool, duration_ms: u64) -> Vec<Step> {
    let mut random = Rng::new(seed);
    let mut possible: Vec<_> = Kind::ALL
        .iter()
        .copied()
        .filter(|kind| !subject.without.contains(kind))
        .filter(|kind| match kind {
            Kind::Kill | Kind::ApiPartition | Kind::ApiDelay | Kind::LostAnswers => true,
            Kind::Pause | Kind::Clock => subject.virtual_machines,
            Kind::DiskSlow | Kind::DiskFail | Kind::DiskFull | Kind::LoseWrites => {
                subject.virtual_machines && subject.volume.is_some()
            }
            Kind::LoseVolumes => subject.rebuilds,
            Kind::Partition | Kind::Delay => subject.replicas > 1,
            Kind::LedgerMove => subject.movable,
            Kind::TakeClaim => false,
        })
        .collect();
    let mut kinds: Vec<_> = subject
        .claimed
        .then_some(Kind::TakeClaim)
        .into_iter()
        .collect();
    for _ in 0..possible.len().div_ceil(2) {
        kinds.push(possible.swap_remove(random.index(possible.len())));
    }

    let mut first = if subject.claimed {
        vec![Kind::TakeClaim]
    } else {
        vec![Kind::Kill; usize::from(subject.replicas)]
    }
    .into_iter()
    .filter(|kind| !subject.without.contains(kind));
    // Without a holder, every replica has its turn.
    let mut turn = random.below(u64::from(subject.replicas));
    let mut quiet_ms = FIRST_QUIET_MS;
    let mut left = duration_ms.saturating_sub(LAST_QUIET_MS);
    let mut follows = FOLLOWER_KINDS.iter().copied().cycle();
    let mut split = false;
    let mut number = 0;
    // One that keeps nothing may lose everything.
    let durable = subject.ledger.is_some() || subject.volume.is_some();
    iter::from_fn(|| {
        number += 1;
        let (kind, target) = if subject.follower.is_some() && number % FOLLOWER_TURN == 0 {
            (follows.next()?, Target::Follower)
        } else {
            let kind = first
                .next()
                .unwrap_or_else(|| kinds[random.index(kinds.len())]);
            let target = if durable && kind.hits_all() && random.chance(TOGETHER) {
                Target::All
            } else if subject.claimed && random.chance(AIM) {
                Target::Holder
            } else {
                // A move hits no replica.
                turn += u64::from(kind != Kind::LedgerMove);
                Target::Replica(small(turn % u64::from(subject.replicas)))
            };
            (kind, target)
        };
        let mut step = random_step(kind, target, quiet_ms, &mut random);
        if split {
            let longest = if step.action.momentary() {
                SPLIT_LEAD_MS
            } else {
                step.duration_ms / 2
            };
            step.split_ms = Some(between(&mut random, 0, longest));
        }

        split = splits && !split;
        quiet_ms = between(&mut random, 2_000, 5_000);
        left = left.checked_sub(step.total_ms())?;
        Some(step)
    })
    .take(MAX_STEPS)
    .collect()
}

fn random_step(kind: Kind, target: Target, quiet_ms: u64, random: &mut Rng) -> Step {
    let duration_ms = match kind {
        Kind::Kill | Kind::LoseVolumes | Kind::LedgerMove => 0,
        Kind::Pause => between(random, 1_000, 8_000),
        // The others take over before the holder hears of it. Capsid gives its
        // shards to them after 10 seconds.
        Kind::TakeClaim => between(random, 13_000, 16_000),
        _ => between(random, 3_000, 8_000),
    };
    let action = match kind {
        Kind::Kill => Action::Kill { target },
        Kind::Pause => Action::Pause { target },
        Kind::Clock => {
            let offset_ms = i64::from(small::<u32>(between(random, 1_000, 120_000)));
            Action::Clock {
                target,
                offset_ms: if random.chance(50) {
                    offset_ms
                } else {
                    -offset_ms
                },
            }
        }
        Kind::DiskSlow => Action::DiskSlow {
            target,
            per_second: small(between(random, 20, 200)),
        },
        Kind::DiskFail => Action::DiskFail { target },
        Kind::DiskFull => Action::DiskFull { target },
        Kind::LoseWrites => Action::LoseWrites { target },
        Kind::LoseVolumes => Action::LoseVolumes { target },
        Kind::Partition => Action::Partition { target },
        Kind::Delay => Action::Delay {
            target,
            ms: small(between(random, 50, 1_000)),
        },
        Kind::ApiPartition => Action::ApiPartition { target },
        Kind::ApiDelay => Action::ApiDelay {
            target,
            ms: small(between(random, 50, 1_000)),
        },
        Kind::LostAnswers => Action::LostAnswers {
            target,
            one_in: small(between(random, 1, 5)),
        },
        Kind::TakeClaim => Action::TakeClaim,
        Kind::LedgerMove => Action::LedgerMove,
    };
    Step {
        quiet_ms,
        action,
        duration_ms,
        split_ms: None,
    }
}

fn between(random: &mut Rng, low: u64, high: u64) -> u64 {
    low + random.below(high - low + 1)
}

// A number that was drawn small enough for its type.
fn small<T: TryFrom<u64> + Default>(value: u64) -> T {
    T::try_from(value).unwrap_or_default()
}
