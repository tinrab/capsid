use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    str::FromStr,
};

use capsid_core::{
    is_default, named_enum, range,
    units::{DAY_MS, HOUR_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, FaultId, InstanceId, Name, NodeId, ProjectId, RequestId, ShardId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

// The longest a fault lasts; Capsid undoes it then.
pub const MAX_DURATION_MS: u64 = HOUR_MS;

// The longest wait a delay adds to each piece of a call, or to each send to a
// replica.
pub(crate) const MAX_DELAY_MS: u32 = 10_000;

// The furthest a guest's clock steps either way.
const MAX_CLOCK_OFFSET_MS: u64 = DAY_MS;

// The most instances one side of a partition or a delay names.
const MAX_TARGETS: usize = 64;

const MAX_ONE_IN: u32 = 1_000;

// A disk that is faster than this isn't slow.
const MAX_REQUESTS_PER_SECOND: u32 = 10_000;

// Capsid itself, as the instances reach it through the guest API.
const API: &str = "capsid/api";

// What a fault names: one instance by name or ID, every replica of a workload
// (`workload/NAME`), one replica (`workload/NAME/ORDINAL`), or for a side of
// calls, the guest API (`capsid/api`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Target {
    Api,

    Instance(String),

    Workload(Name),

    Replica { workload: Name, ordinal: u16 },
}

capsid_core::text_serde!(Target);

impl FromStr for Target {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == API {
            return Ok(Self::Api);
        }

        let Some(rest) = value.strip_prefix("workload/") else {
            if value.is_empty() || value.contains('/') {
                return Err(Error::invalid(
                    "a target is an instance, workload/NAME, workload/NAME/ORDINAL, or capsid/api",
                ));
            }
            return Ok(Self::Instance(value.to_owned()));
        };
        match rest.split_once('/') {
            None => Ok(Self::Workload(rest.parse()?)),
            Some((workload, ordinal)) => Ok(Self::Replica {
                workload: workload.parse()?,
                ordinal: ordinal.parse().map_err(|error| {
                    Error::invalid("a replica's ordinal is a number").with_source(error)
                })?,
            }),
        }
    }
}

impl fmt::Display for Target {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api => formatter.write_str(API),
            Self::Instance(instance) => formatter.write_str(instance),
            Self::Workload(workload) => write!(formatter, "workload/{workload}"),
            Self::Replica { workload, ordinal } => {
                write!(formatter, "workload/{workload}/{ordinal}")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Kind {
    // Private calls between the two sets are refused, and open ones are cut,
    // and so are calls to the guest API.
    Partition {
        between: Vec<Target>,

        and: Vec<Target>,
    },

    // Each piece of a private call between the two sets waits `ms`, and each
    // call to the guest API before it is made.
    Delay {
        between: Vec<Target>,

        and: Vec<Target>,

        ms: u32,
    },

    // Of the writes that the instance makes through the guest API, one of each
    // `one_in` is done, and the instance hears that it took too long.
    LostAnswers {
        instance: Target,

        one_in: u32,
    },

    // The instance's VM is paused.
    Pause {
        instance: Target,
    },

    // The instance's attempt stops at once, without a handover or its
    // `pre_stop`, and restarts by its policy; the fault ends with it.
    Kill {
        instance: Target,
    },

    // The guest's clock steps by `offset_ms`, and back at the end.
    Clock {
        instance: Target,
        offset_ms: i64,
    },

    // The volume at the path `volume` takes `per_second` reads, writes, and
    // flushes a second. Like the next two, it's the instance's only volume if
    // none is named.
    DiskSlow {
        instance: Target,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        volume: Option<String>,

        per_second: u32,
    },

    // The volume fails every read and write. Its filesystem can't recover from
    // it, so the attempt is killed at the end.
    DiskFail {
        instance: Target,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        volume: Option<String>,
    },

    // The volume has no free space.
    DiskFull {
        instance: Target,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        volume: Option<String>,
    },

    // The instance's disks get only what its programs sync, and at the end the
    // attempt is killed, so that the rest is gone.
    LoseWrites {
        instance: Target,
    },

    // The replica's attempt is killed, and another replica takes its place with
    // empty volumes, as after the loss of a worker. Only for one whose volumes
    // have `rebuild`.
    LoseVolumes {
        instance: Target,
    },

    // The shard gets a new generation with another sequencer, and the fault
    // ends.
    LedgerMove {
        ledger: Name,

        #[serde(default, skip_serializing_if = "is_default")]
        shard: u32,
    },

    // The shard's sequencer stops sending to the replica on `node`, or waits
    // `ms` before each send to it.
    LedgerReplica {
        ledger: Name,

        #[serde(default, skip_serializing_if = "is_default")]
        shard: u32,

        node: NodeId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        ms: Option<u32>,
    },
}

// Not `deny_unknown_fields`, which serde can't keep with `flatten`; `Kind`
// refuses what neither knows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Spec {
    #[serde(flatten)]
    pub kind: Kind,

    pub duration_ms: u64,
}

fn check_delay(ms: u32) -> Result<()> {
    range::check("ms", ms, 1..=MAX_DELAY_MS)?;
    Ok(())
}

fn check_sides(between: &[Target], and: &[Target]) -> Result<()> {
    for side in [between, and] {
        if side.is_empty() || side.len() > MAX_TARGETS {
            return Err(Error::invalid(format!(
                "each side names 1 to {MAX_TARGETS} targets"
            )));
        }
    }
    Ok(())
}

fn check_instance(target: &Target) -> Result<()> {
    if *target == Target::Api {
        return Err(Error::invalid(format!(
            "{API} is only a side of a partition or a delay"
        )));
    }
    Ok(())
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        range::check("duration_ms", self.duration_ms, 1..=MAX_DURATION_MS)?;
        match &self.kind {
            Kind::Partition { between, and } => check_sides(between, and),
            Kind::Delay { between, and, ms } => {
                check_sides(between, and)?;
                check_delay(*ms)
            }
            Kind::LostAnswers { instance, one_in } => {
                range::check("one_in", *one_in, 1..=MAX_ONE_IN)?;
                check_instance(instance)
            }
            Kind::Clock {
                instance,
                offset_ms,
            } => {
                check_instance(instance)?;
                if *offset_ms == 0 || offset_ms.unsigned_abs() > MAX_CLOCK_OFFSET_MS {
                    return Err(Error::invalid(format!(
                        "offset_ms is at most {MAX_CLOCK_OFFSET_MS} either way, and not 0"
                    )));
                }
                Ok(())
            }
            Kind::LedgerReplica { ms, .. } => ms.map_or(Ok(()), check_delay),
            Kind::DiskSlow {
                instance,
                per_second,
                ..
            } => {
                range::check("per_second", *per_second, 1..=MAX_REQUESTS_PER_SECOND)?;
                check_instance(instance)
            }
            Kind::Pause { instance }
            | Kind::Kill { instance }
            | Kind::DiskFail { instance, .. }
            | Kind::DiskFull { instance, .. }
            | Kind::LoseWrites { instance }
            | Kind::LoseVolumes { instance } => check_instance(instance),
            Kind::LedgerMove { .. } => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum EndReason {
        // Its duration passed.
        Expired = "expired",
        // Someone removed it.
        Removed = "removed",
        // It did all it does.
        Done = "done",
        // What it names went away.
        Gone = "gone",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Active,

    Ended { at: UnixMillis, reason: EndReason },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Fault {
    pub id: FaultId,

    pub project: ProjectId,

    pub spec: Spec,

    pub reach: Reach,

    // How often a fault of calls took effect on each worker so far: a call that
    // was refused or cut, a piece that was held, or an answer that was lost.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effects: BTreeMap<NodeId, u64>,

    pub created_at: UnixMillis,

    pub ends_at: UnixMillis,

    pub state: State,
}

// What the fault's targets were when it started; a replica that replaces one
// later is not reached.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reach {
    Instance {
        instance: InstanceId,
    },

    Calls {
        between: BTreeSet<Party>,

        and: BTreeSet<Party>,
    },

    LedgerShard {
        shard: ShardId,
    },
}

impl Fault {
    pub fn active(&self) -> bool {
        self.state == State::Active
    }
}

// What the worker of an instance does for a fault, until `ends_at` at the
// latest, even if the controller can't tell it the fault ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InstanceFault {
    pub fault: FaultId,

    pub ends_at: UnixMillis,

    pub action: InstanceAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InstanceAction {
    Pause,

    // Kills `attempt`, and no later one.
    Kill { attempt: AttemptId },

    Clock { offset_ms: i64 },

    // `volume` counts from 0 in the instance's mounts.
    DiskSlow { volume: u8, per_second: u32 },

    // Only for `attempt`, which ends with the fault.
    DiskFail { attempt: AttemptId, volume: u8 },

    DiskFull { volume: u8 },

    // Only for `attempt`, which ends with the fault.
    LoseWrites { attempt: AttemptId },

    // Kills `attempt`, which nothing starts again.
    LoseVolumes { attempt: AttemptId },
}

impl InstanceAction {
    // The attempt that it hits, if it does nothing to a later one.
    pub fn attempt(self) -> Option<AttemptId> {
        match self {
            Self::Kill { attempt }
            | Self::DiskFail { attempt, .. }
            | Self::LoseWrites { attempt }
            | Self::LoseVolumes { attempt } => Some(attempt),
            Self::Pause | Self::Clock { .. } | Self::DiskSlow { .. } | Self::DiskFull { .. } => {
                None
            }
        }
    }

    pub fn hits_disks(self) -> bool {
        matches!(
            self,
            Self::DiskSlow { .. }
                | Self::DiskFail { .. }
                | Self::DiskFull { .. }
                | Self::LoseWrites { .. }
        )
    }
}

// One end of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Party {
    Api,

    Instance(InstanceId),
}

capsid_core::text_serde!(Party);

impl FromStr for Party {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == API {
            return Ok(Self::Api);
        }

        let instance = value.parse().map_err(|error| {
            Error::invalid(format!("a party is an instance's ID or {API}")).with_source(error)
        })?;
        Ok(Self::Instance(instance))
    }
}

impl fmt::Display for Party {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api => formatter.write_str(API),
            Self::Instance(instance) => instance.fmt(formatter),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CallEffect {
    Cut,

    Hold { ms: u32 },

    LoseAnswer { one_in: u32 },
}

// What workers do to the calls between two sets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CallFault {
    pub fault: FaultId,

    pub ends_at: UnixMillis,

    pub between: BTreeSet<Party>,

    pub and: BTreeSet<Party>,

    pub effect: CallEffect,
}

impl CallFault {
    // Whether the fault holds for a call from `caller` to `called` at `now`.
    pub fn covers(&self, caller: Party, called: Party, now: UnixMillis) -> bool {
        !self.ends_at.reached_by(now)
            && (self.between.contains(&caller) && self.and.contains(&called)
                || self.and.contains(&caller) && self.between.contains(&called))
    }
}

// What a shard's sequencer does to its replica on `node`: skips it, or with
// `delay_ms`, waits that long before each send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplicaFault {
    pub fault: FaultId,

    pub ends_at: UnixMillis,

    pub node: NodeId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<u32>,
}

#[cfg(test)]
mod tests;
