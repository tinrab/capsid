use std::{
    fmt::{Display, Formatter},
    str::FromStr,
};

use capsid_core::units::DAY_MS;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, NodeId, ProjectId, ReplicaId, RevisionId,
    admission::Outcome,
    error::{Error, Result},
    run::RunStage,
    time::UnixMillis,
};

// Events older than a day, or past the newest 100,000, are dropped; a reader
// that falls that far behind re-reads the records it follows.
pub const RETENTION_MS: u64 = DAY_MS;

pub const MAX_EVENTS: u64 = 100_000;

pub const DEFAULT_LIMIT: u32 = 100;

pub const MAX_LIMIT: u32 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Instance,

    Workload,

    JobRun,

    Run,

    Volume,

    Durable,

    JobGroup,

    // A request that admission hooks refused or changed, or that met a hook
    // that could not answer.
    Admission,
}

impl Kind {
    pub const ALL: [Self; 8] = [
        Self::Instance,
        Self::Workload,
        Self::JobRun,
        Self::Run,
        Self::Volume,
        Self::Durable,
        Self::JobGroup,
        Self::Admission,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Instance => "instance",
            Self::Workload => "workload",
            Self::JobRun => "job_run",
            Self::Run => "run",
            Self::Volume => "volume",
            Self::Durable => "durable",
            Self::JobGroup => "job_group",
            Self::Admission => "admission",
        }
    }
}

impl Display for Kind {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Kind {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|kind| kind.as_str() == value)
            .ok_or_else(|| {
                let expected = Self::ALL.map(Self::as_str).join(", ");
                Error::invalid(format!(
                    "unknown event kind {value:?}; expected one of {expected}"
                ))
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Created,

    Updated,

    Removed,
}

impl Display for Change {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Removed => "removed",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Preparing,

    Starting,

    Switching,

    Draining,

    Retiring,

    Aborting,

    Succeeded,

    Failed,
}

impl Display for Phase {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Preparing => "preparing",
            Self::Starting => "starting",
            Self::Switching => "switching",
            Self::Draining => "draining",
            Self::Retiring => "retiring",
            Self::Aborting => "aborting",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        })
    }
}

// What changed in a record besides its state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Detail {
    Worker {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker: Option<NodeId>,
    },

    Attempt {
        attempt: AttemptId,
    },

    Instance {
        instance: InstanceId,
    },

    Revision {
        revision: RevisionId,
    },

    Replicas {
        replicas: u16,
    },

    // The workload's update changed state: progressing, paused, succeeded,
    // failed, or reverting.
    Update {
        revision: RevisionId,

        state: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },

    // The canaries' share of traffic changed; `None` once the split ends.
    Traffic {
        revision: RevisionId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        percent: Option<u8>,
    },

    // A credential an issuer made for the instance's attempt changed state,
    // or an operation on it failed.
    Credential {
        binding: String,

        username: String,

        state: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },

    ReplicaBound {
        replica: ReplicaId,

        ordinal: u16,

        revision: RevisionId,

        instance: InstanceId,
    },

    Rollout {
        replica: ReplicaId,

        ordinal: u16,

        revision: RevisionId,

        phase: Phase,
    },

    ReplicaBlocked {
        replica: ReplicaId,

        ordinal: u16,

        reason: String,
    },

    ReplicaUnblocked {
        replica: ReplicaId,

        ordinal: u16,
    },

    ReplicaRemoved {
        replica: ReplicaId,

        ordinal: u16,
    },

    // Someone ran one of the workload's actions in a replica.
    Action {
        action: String,

        ordinal: u16,

        instance: InstanceId,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        by: Option<String>,
    },

    Stage {
        stage: RunStage,
    },

    // What one admission hook did to the request.
    Admission {
        outcome: Outcome,
    },

    Attempts {
        attempts: u16,
    },

    // Why the record waits, or why it failed.
    Reason {
        reason: String,
    },
}

impl Display for Detail {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Worker {
                worker: Some(worker),
            } => write!(formatter, "worker={worker}"),
            Self::Worker { worker: None } => formatter.write_str("worker=-"),
            Self::Attempt { attempt } => write!(formatter, "attempt={attempt}"),
            Self::Instance { instance } => write!(formatter, "instance={instance}"),
            Self::Revision { revision } => write!(formatter, "revision={revision}"),
            Self::Replicas { replicas } => write!(formatter, "replicas={replicas}"),
            Self::Update {
                revision,
                state,
                reason: Some(reason),
            } => write!(formatter, "update={state} revision={revision}: {reason}"),
            Self::Update {
                revision,
                state,
                reason: None,
            } => write!(formatter, "update={state} revision={revision}"),
            Self::Traffic {
                revision,
                percent: Some(percent),
            } => write!(formatter, "traffic={percent}% revision={revision}"),
            Self::Traffic {
                revision,
                percent: None,
            } => write!(formatter, "traffic=ended revision={revision}"),
            Self::Credential {
                binding,
                username,
                state,
                error,
            } => {
                write!(formatter, "credential={binding} user={username} {state}")?;
                match error {
                    Some(error) => write!(formatter, ": {error}"),
                    None => Ok(()),
                }
            }
            Self::ReplicaBound {
                ordinal, instance, ..
            } => write!(formatter, "replica={ordinal} bound instance={instance}"),
            Self::Rollout { ordinal, phase, .. } => {
                write!(formatter, "replica={ordinal} rollout={phase}")
            }
            Self::ReplicaBlocked {
                ordinal, reason, ..
            } => write!(formatter, "replica={ordinal} blocked: {reason}"),
            Self::ReplicaUnblocked { ordinal, .. } => {
                write!(formatter, "replica={ordinal} unblocked")
            }
            Self::ReplicaRemoved { ordinal, .. } => write!(formatter, "replica={ordinal} removed"),
            Self::Action {
                action,
                ordinal,
                by,
                ..
            } => {
                write!(formatter, "replica={ordinal} action={action}")?;
                match by {
                    Some(by) => write!(formatter, " by={by}"),
                    None => Ok(()),
                }
            }
            Self::Stage { stage } => write!(formatter, "stage={stage}"),
            Self::Admission { outcome } => write!(formatter, "{outcome}"),
            Self::Attempts { attempts } => write!(formatter, "attempts={attempts}"),
            Self::Reason { reason } => write!(formatter, "reason: {reason}"),
        }
    }
}

// One change to a record, in commit order across the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    #[serde(default)]
    pub sequence: u64,

    pub at: UnixMillis,

    pub project: ProjectId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,

    pub kind: Kind,

    // The record's ID; a run is named by its request ID.
    pub object: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    pub change: Change,

    pub state: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<Detail>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    // The `next` of the previous page; absent to start from the oldest kept
    // event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<u64>,

    // Kinds separated by commas; absent for every kind the caller may read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,

    // How long to wait for a matching event when there is none yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
}

impl Query {
    pub fn kinds(&self) -> Result<Vec<Kind>> {
        let Some(kinds) = &self.kinds else {
            return Ok(Kind::ALL.to_vec());
        };
        let mut parsed = kinds
            .split(',')
            .map(str::parse)
            .collect::<Result<Vec<Kind>>>()?;
        parsed.sort_unstable();
        parsed.dedup();
        Ok(parsed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub events: Vec<Event>,

    // The cursor for the next read: past every event this page considered,
    // matching or not.
    pub next: u64,

    // Events after `after` were dropped before this read, so the reader
    // missed changes.
    pub truncated: bool,
}
