use std::{collections::BTreeSet, fmt, str::FromStr};

use capsid_core::{
    named_enum,
    units::{DAY_MS, HOUR_MS, MINUTE_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, FaultId, InstanceId, LedgerId, Name, NodeId, ProjectId, RequestId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

// The longest a fault lasts; Capsid undoes it then.
pub const MAX_DURATION_MS: u64 = HOUR_MS;

// The longest wait a delay adds to each piece of a call, or to each send to a
// replica.
pub const MAX_DELAY_MS: u32 = 10_000;

// The furthest a guest's clock steps either way.
pub const MAX_CLOCK_OFFSET_MS: u64 = DAY_MS;

// The most instances one side of a partition or a delay names.
pub const MAX_TARGETS: usize = 64;

// The instances a fault names: one instance by name or ID, every replica of
// a workload (`workload/NAME`), or one replica (`workload/NAME/ORDINAL`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub enum Target {
    Instance(String),

    Workload(Name),

    Replica { workload: Name, ordinal: u16 },
}

impl FromStr for Target {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let Some(rest) = value.strip_prefix("workload/") else {
            if value.is_empty() || value.contains('/') {
                return Err(Error::invalid(
                    "a target is an instance, workload/NAME, or workload/NAME/ORDINAL",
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

impl TryFrom<String> for Target {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl fmt::Display for Target {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Instance(instance) => formatter.write_str(instance),
            Self::Workload(workload) => write!(formatter, "workload/{workload}"),
            Self::Replica { workload, ordinal } => {
                write!(formatter, "workload/{workload}/{ordinal}")
            }
        }
    }
}

impl From<Target> for String {
    fn from(target: Target) -> Self {
        target.to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Kind {
    // Private calls between the two sets are refused, and open ones are cut.
    Partition {
        between: Vec<Target>,

        and: Vec<Target>,
    },

    // Each piece of a private call between the two sets waits `ms`.
    Delay {
        between: Vec<Target>,

        and: Vec<Target>,

        ms: u32,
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

    // The ledger gets a new generation with another sequencer, and the fault
    // ends.
    LedgerMove {
        ledger: Name,
    },

    // The ledger's sequencer stops sending to the replica on `node`, or waits
    // `ms` before each send to it.
    LedgerReplica {
        ledger: Name,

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
    if !(1..=MAX_DELAY_MS).contains(&ms) {
        return Err(Error::invalid(format!("a delay is 1 to {MAX_DELAY_MS} ms")));
    }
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

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        if !(1..=MAX_DURATION_MS).contains(&self.duration_ms) {
            return Err(Error::invalid(format!(
                "a fault lasts 1 ms to {} minutes",
                MAX_DURATION_MS / MINUTE_MS
            )));
        }

        match &self.kind {
            Kind::Partition { between, and } => check_sides(between, and),
            Kind::Delay { between, and, ms } => {
                check_sides(between, and)?;
                check_delay(*ms)
            }
            Kind::Clock { offset_ms, .. } => {
                if *offset_ms == 0 || offset_ms.unsigned_abs() > MAX_CLOCK_OFFSET_MS {
                    return Err(Error::invalid(
                        "a clock steps by a nonzero offset of at most a day",
                    ));
                }
                Ok(())
            }
            Kind::LedgerReplica { ms, .. } => ms.map_or(Ok(()), check_delay),
            Kind::Pause { .. } | Kind::Kill { .. } | Kind::LedgerMove { .. } => Ok(()),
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
        between: BTreeSet<InstanceId>,

        and: BTreeSet<InstanceId>,
    },

    Ledger {
        ledger: LedgerId,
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
}

// What workers do to the private calls between two sets of instances: refuse
// them, or with `delay_ms`, hold each piece that long.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CallFault {
    pub fault: FaultId,

    pub ends_at: UnixMillis,

    pub between: BTreeSet<InstanceId>,

    pub and: BTreeSet<InstanceId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<u32>,
}

impl CallFault {
    // Whether the fault holds for a call from `caller` to `backend` at `now`.
    pub fn covers(&self, caller: InstanceId, backend: InstanceId, now: UnixMillis) -> bool {
        !self.ends_at.reached_by(now)
            && (self.between.contains(&caller) && self.and.contains(&backend)
                || self.and.contains(&caller) && self.between.contains(&backend))
    }
}

// What a ledger's sequencer does to its replica on `node`: skips it, or with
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
