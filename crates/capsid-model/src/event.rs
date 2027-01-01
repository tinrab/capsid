use std::{collections::BTreeSet, fmt};

use capsid_core::{UnknownName, named_enum, units::DAY_MS};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, Name, NodeId, ProjectId, ReplicaId, RevisionId, SleepReason,
    access::ObjectKind, admission::Outcome, durable::MoveReason, error::Result,
    ledger::SegmentReason, run::RunStage, time::UnixMillis,
};

// Events older than a day are dropped, and those past the newest 100,000, or
// past the share of one top-level project. A reader that falls that far behind
// re-reads the records it follows.
pub const RETENTION_MS: u64 = DAY_MS;

pub const MAX_EVENTS: u64 = 100_000;

// What the tree of one top-level project may keep of them.
pub const MAX_SHARE: u64 = MAX_EVENTS / 4;

pub const DEFAULT_LIMIT: u32 = 100;

pub const MAX_LIMIT: u32 = 1_000;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "EventKind"))]
    pub enum Kind {
        Instance = "instance",
        Workload = "workload",
        JobRun = "job_run",
        Run = "run",
        Volume = "volume",
        // A checkpoint that an operator took. Those Capsid takes for a sandbox
        // that sleeps, moves, or is saved have none.
        Checkpoint = "checkpoint",
        Backup = "backup",
        // A backup of the whole cluster to its bucket.
        ClusterBackup = "cluster_backup",
        Workspace = "workspace",
        Durable = "durable",
        // A shard of a durable class with storage got a new owner.
        DurableShard = "durable_shard",
        Ledger = "ledger",
        // A shard of a ledger, also when it got a new generation, with a new
        // sequencer or replicas.
        LedgerShard = "ledger_shard",
        JobGroup = "job_group",
        Function = "function",
        ScriptVersion = "script_version",
        Pool = "pool",
        Route = "route",
        Gpu = "gpu",
        // A project passed a mark of one of its budgets, or a budget suspended
        // it, or the suspension ended.
        Budget = "budget",
        // A request that admission hooks refused or changed, or that met a
        // hook that could not answer.
        Admission = "admission",
        // An object of a kind that a project declared.
        Object = "object",
        Fault = "fault",
    }
}

impl Kind {
    // The kind of record whose read action lets a caller read these events.
    pub fn object_kind(self) -> ObjectKind {
        match self {
            Self::Instance | Self::Run => ObjectKind::Instance,
            Self::Workload | Self::JobRun => ObjectKind::Workload,
            Self::Volume => ObjectKind::Volume,
            Self::Checkpoint => ObjectKind::Checkpoint,
            Self::Backup => ObjectKind::Backup,
            Self::Workspace => ObjectKind::Workspace,
            Self::Durable | Self::DurableShard => ObjectKind::Durable,
            Self::Ledger | Self::LedgerShard => ObjectKind::Ledger,
            Self::JobGroup => ObjectKind::JobGroup,
            Self::Function => ObjectKind::Function,
            Self::ScriptVersion => ObjectKind::Script,
            Self::Pool => ObjectKind::Pool,
            Self::Route => ObjectKind::Route,
            Self::Gpu | Self::ClusterBackup => ObjectKind::Cluster,
            Self::Budget => ObjectKind::Usage,
            Self::Admission => ObjectKind::Hook,
            Self::Object => ObjectKind::Object,
            Self::Fault => ObjectKind::Fault,
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Change {
        Created = "created",
        Updated = "updated",
        Removed = "removed",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "EventPhase"))]
    pub enum Phase {
        Preparing = "preparing",
        Starting = "starting",
        Switching = "switching",
        Draining = "draining",
        Retiring = "retiring",
        Aborting = "aborting",
        Succeeded = "succeeded",
        Failed = "failed",
    }
}

// What changed in a record besides its state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Detail {
    Worker {
        worker: NodeId,
    },

    Attempt {
        attempt: AttemptId,
    },

    // The sandbox goes on from a save, and not from where it was.
    Restored {
        taken_at: UnixMillis,
    },

    // The sandbox falls asleep.
    Asleep {
        reason: SleepReason,
    },

    // The sandbox stands still until its worker has memory for it.
    Stalled,

    // It goes on after a stall.
    Resumed {
        stalled_since: UnixMillis,
    },

    // The volume has little room left.
    NearlyFull,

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

    // A function or a pool got a new version.
    Deployed {
        revision: u32,
    },

    // How many sandboxes a function keeps ready, and has at most.
    Sandboxes {
        warm: u16,

        max: u16,
    },

    // Where a route is, and what it leads to.
    Route {
        address: String,

        target: String,
    },

    // Why the record waits, or why it failed.
    Reason {
        reason: String,
    },

    // A durable shard's new owner, a host attempt's instance, and the
    // generation it serves at.
    ShardMoved {
        reason: MoveReason,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<InstanceId>,

        to: InstanceId,

        before: u64,

        generation: u64,
    },

    // A ledger shard's sequencer before and after a new generation.
    SegmentMoved {
        reason: SegmentReason,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<NodeId>,

        to: NodeId,

        before: u64,

        generation: u64,
    },

    // A replica of a service is to hold a ledger's shard in place of another.
    ShardAssigned {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<InstanceId>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<InstanceId>,
    },

    // A worker's copy of a ledger's shard is damaged, and gets replaced by
    // another's.
    ReplicaDamaged {
        worker: NodeId,
    },

    // Too few of the workers that keep a shard are left to tell whether they
    // have its newest writes.
    ReplicasForgotten {
        left: usize,
    },

    // An object's spec changed.
    Generation {
        generation: u64,
    },

    // The reconciler wrote an object's status.
    Status,

    // The names that hold an object's removal.
    Finalizers {
        finalizers: BTreeSet<Name>,
    },

    // A durable sandbox's worker was gone, and the key starts elsewhere.
    FailedOver {
        worker: NodeId,

        instance: InstanceId,
    },
}

impl fmt::Display for Detail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Worker { worker } => write!(formatter, "worker={worker}"),
            Self::Attempt { attempt } => write!(formatter, "attempt={attempt}"),
            Self::Restored { taken_at } => write!(formatter, "taken_at={}", taken_at.timestamp()),
            Self::Asleep { reason } => write!(formatter, "asleep={reason}"),
            Self::Stalled => formatter.write_str("stalled for want of memory"),
            Self::Resumed { stalled_since } => {
                write!(formatter, "stalled_since={}", stalled_since.timestamp())
            }
            Self::NearlyFull => formatter.write_str("nearly full"),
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
            Self::Deployed { revision } => write!(formatter, "revision={revision}"),
            Self::Sandboxes { warm, max } => write!(formatter, "warm={warm} max={max}"),
            Self::Route { address, target } => write!(formatter, "{address} to {target}"),
            Self::Reason { reason } => write!(formatter, "reason: {reason}"),
            Self::Generation { generation } => write!(formatter, "generation={generation}"),
            Self::Status => formatter.write_str("status"),
            Self::Finalizers { finalizers } => {
                let names: Vec<&str> = finalizers.iter().map(Name::as_str).collect();
                write!(formatter, "finalizers={}", names.join(","))
            }
            Self::ShardMoved {
                reason,
                from,
                to,
                before,
                generation,
            } => {
                write!(formatter, "{reason} ")?;
                if let Some(from) = from {
                    write!(formatter, "from={from} ")?;
                }
                write!(formatter, "to={to} generation={before}->{generation}")
            }
            Self::SegmentMoved {
                reason,
                from,
                to,
                before,
                generation,
            } => {
                write!(formatter, "{reason} ")?;
                if let Some(from) = from {
                    write!(formatter, "from={from} ")?;
                }
                write!(formatter, "to={to} generation={before}->{generation}")
            }
            Self::ShardAssigned { from, to } => {
                formatter.write_str("holder")?;
                if let Some(from) = from {
                    write!(formatter, " from={from}")?;
                }

                match to {
                    Some(to) => write!(formatter, " to={to}"),
                    None => formatter.write_str(" to=none"),
                }
            }
            Self::ReplicaDamaged { worker } => {
                write!(formatter, "the copy of worker {worker} is damaged")
            }
            Self::ReplicasForgotten { left } => write!(
                formatter,
                "replicas left={left}; the newest writes may be missing"
            ),
            Self::FailedOver { worker, instance } => write!(
                formatter,
                "failover from worker={worker} instance={instance}"
            ),
        }
    }
}

// One change to a record, in commit order across the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            .collect::<Result<Vec<Kind>, UnknownName>>()?;

        parsed.sort_unstable();
        parsed.dedup();
        Ok(parsed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
