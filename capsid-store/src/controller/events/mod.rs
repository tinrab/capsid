use capsid_core::len_u64;
use capsid_database::{
    Result,
    records::{self, decode, encode},
};
use capsid_model::{
    Instance, InstanceId, ObservedState, ProjectId, RequestId, RevisionId,
    durable::Durable,
    event::{Change, Detail, Event, Kind, MAX_EVENTS, Page, Phase, RETENTION_MS},
    issuer::Credential,
    job::{self, Run, group::Group},
    run::{self, RunIntent},
    time::UnixMillis,
    volume::Volume,
    workload::{Replica, State, UpdatePhase, UpdateState, UpdateStatus, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, gpus::Observed, projects::Notice},
    conversion::to_u64,
    scope::{Scope, in_scope},
};

const REMOVED: &str = "removed";

const INSERT_EVENT: &str = "
    INSERT INTO events (at, project, kind, object, name, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const TRIM: &str = "DELETE FROM events WHERE at < ?1 OR sequence <= ?2";

const JOB_WORKLOAD: &str =
    "SELECT project, json_extract(record, '$.name') FROM workloads WHERE id = ?1";

const BOUNDS: &str = "SELECT MIN(sequence), MAX(sequence) FROM events";

const PAGE: &str = concat!(
    "
    SELECT events.sequence, events.record, projects.path FROM events
    LEFT JOIN projects ON projects.id = events.project
    WHERE events.sequence > ?1 AND events.sequence <= ?2
        AND (",
    in_scope!("events.project", "?3"),
    ")
        AND events.kind IN (SELECT value FROM json_each(?4))
        AND (?5 IS NULL OR events.name = ?5)
    ORDER BY events.sequence LIMIT ?6"
);

// Which events a reader sees; the API narrows the kinds to those the
// caller may read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventFilter {
    pub scope: Scope,

    pub after: Option<u64>,

    pub kinds: Vec<Kind>,

    pub name: Option<String>,

    pub limit: u32,
}

// A change a record write makes visible, before it is compared with the
// record it replaces.
struct Draft {
    project: ProjectId,

    kind: Kind,

    object: String,

    name: Option<String>,

    state: String,

    details: Vec<Detail>,
}

// A record whose writes append events: how an event names it, and what
// changed against the record it replaces.
pub(crate) trait Evented {
    const KIND: Kind;

    fn project(&self) -> ProjectId;

    fn object(&self) -> String;

    fn name(&self) -> Option<String>;

    fn state(&self) -> String;

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail>;
}

impl Evented for Instance {
    const KIND: Kind = Kind::Instance;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.observed.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.worker != after.worker) {
            details.push(Detail::Worker {
                worker: after.worker,
            });
        }

        if before.is_some_and(|before| before.attempt != after.attempt) {
            details.push(Detail::Attempt {
                attempt: after.attempt,
            });
        }

        // How the application ended, once, when the instance stops or fails.
        if before.is_none_or(|before| before.observed != after.observed) {
            let reason = match &after.observed {
                ObservedState::Stopped {
                    outcome: Some(outcome),
                } => Some(format!("ended with {outcome}")),
                ObservedState::Failed { stage, reason, .. } => {
                    Some(format!("{stage} failed: {reason}"))
                }
                _ => None,
            };
            if let Some(reason) = reason {
                details.push(Detail::Reason { reason });
            }
        }
        details
    }
}

impl Evented for Workload {
    const KIND: Kind = Kind::Workload;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let Some(before) = before else {
            return Vec::new();
        };
        let mut details = update_details(before, after);
        details.extend(replica_details(before, after));
        details
    }
}

impl Evented for RunIntent {
    const KIND: Kind = Kind::Run;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.request_id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.run.name.to_string())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        match &after.state {
            run::State::Pending { stage, blocked } => {
                let (old_stage, old_reason) = match before.map(|before| &before.state) {
                    Some(run::State::Pending { stage, blocked }) => (
                        Some(*stage),
                        blocked.as_ref().map(|blocked| blocked.reason.as_str()),
                    ),
                    _ => (None, None),
                };
                if old_stage != Some(*stage) {
                    details.push(Detail::Stage { stage: *stage });
                }

                if let Some(blocked) = blocked
                    && old_reason != Some(blocked.reason.as_str())
                {
                    details.push(Detail::Reason {
                        reason: blocked.reason.clone(),
                    });
                }
            }
            // A settled run's details are news only when it settles.
            _ if before.is_some_and(|before| before.state() == after.state()) => {}
            run::State::Created { instance } => details.push(Detail::Instance {
                instance: *instance,
            }),
            run::State::Failed { reason } => details.push(Detail::Reason {
                reason: reason.clone(),
            }),
            run::State::Cancelled => {}
        }
        details
    }
}

impl Evented for Volume {
    const KIND: Kind = Kind::Volume;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.worker != after.worker) {
            details.push(Detail::Worker {
                worker: after.worker,
            });
        }
        details
    }
}

impl Evented for Durable {
    const KIND: Kind = Kind::Durable;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.key.clone())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if let Some(instance) = after.instance
            && before.and_then(|before| before.instance) != Some(instance)
        {
            details.push(Detail::Instance { instance });
        }
        details
    }
}

impl Evented for Group {
    const KIND: Kind = Kind::JobGroup;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(_before: Option<&Self>, _after: &Self) -> Vec<Detail> {
        Vec::new()
    }
}

// GPUs belong to the operator, whose project is the default one.
impl Evented for Observed {
    const KIND: Kind = Kind::Gpu;

    fn project(&self) -> ProjectId {
        ProjectId::DEFAULT
    }

    fn object(&self) -> String {
        self.uuid.clone()
    }

    fn name(&self) -> Option<String> {
        Some(self.kind.to_string())
    }

    fn state(&self) -> String {
        self.state.name().to_owned()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.node != after.node) {
            details.push(Detail::Worker { worker: after.node });
        }

        if let Some(reason) = after.state.reason()
            && before.and_then(|before| before.state.reason()) != Some(reason)
        {
            details.push(Detail::Reason {
                reason: reason.to_owned(),
            });
        }
        details
    }
}

impl Evented for Notice {
    const KIND: Kind = Kind::Budget;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.project.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    fn state(&self) -> String {
        self.state.clone()
    }

    fn details(_before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let reason = after.reason.clone();
        reason
            .into_iter()
            .map(|reason| Detail::Reason { reason })
            .collect()
    }
}

// The event for a write of `after`, which replaced `before`.
pub(crate) fn record<T: Evented>(
    connection: &Connection,
    before: Option<&T>,
    after: &T,
    at: UnixMillis,
) -> Result<()> {
    append(
        connection,
        before.map(T::state),
        Draft {
            project: after.project(),
            kind: T::KIND,
            object: after.object(),
            name: after.name(),
            state: after.state(),
            details: T::details(before, after),
        },
        at,
    )
}

// Something done to a record that changes no field of it, such as a
// preemption or one of a workload's actions.
pub(crate) fn noted<T: Evented>(
    connection: &Connection,
    record: &T,
    detail: Detail,
    at: UnixMillis,
) -> Result<()> {
    let state = record.state();
    append(
        connection,
        Some(state.clone()),
        Draft {
            project: record.project(),
            kind: T::KIND,
            object: record.object(),
            name: record.name(),
            state,
            details: vec![detail],
        },
        at,
    )
}

// A credential's change, as an event of the instance it was issued for.
pub(crate) fn credential(
    connection: &Connection,
    instance: Option<&Instance>,
    credential: &Credential,
    at: UnixMillis,
) -> Result<()> {
    let state = match instance {
        Some(instance) => instance.state(),
        None => REMOVED.to_owned(),
    };
    append(
        connection,
        Some(state.clone()),
        Draft {
            project: credential.project,
            kind: Kind::Instance,
            object: credential.instance.to_string(),
            name: instance.and_then(Evented::name),
            state,
            details: vec![Detail::Credential {
                binding: credential.binding.clone(),
                username: credential.username.clone(),
                state: credential.state.as_str().to_owned(),
                error: credential.error.clone(),
            }],
        },
        at,
    )
}

// Records what admission hooks did to one request, which wrote no record of
// its own when they refused it.
pub(crate) fn admission(
    connection: &Connection,
    project: ProjectId,
    request: RequestId,
    name: Option<String>,
    state: &str,
    details: Vec<Detail>,
    at: UnixMillis,
) -> Result<()> {
    append(
        connection,
        None,
        Draft {
            project,
            kind: Kind::Admission,
            object: request.to_string(),
            name,
            state: state.to_owned(),
            details,
        },
        at,
    )
}

// A job run's event names the workload it runs in, which holds its project
// and name.
pub(crate) fn job_run(
    connection: &Connection,
    before: Option<&Run>,
    after: &Run,
    at: UnixMillis,
) -> Result<()> {
    let (project, name) = records::one_row(connection, JOB_WORKLOAD, [after.workload], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    let mut details = Vec::new();
    if before.is_some_and(|before| before.attempts != after.attempts) {
        details.push(Detail::Attempts {
            attempts: after.attempts,
        });
    }

    let blocked = |run: &Run| match &run.state {
        job::State::Retrying {
            blocked: Some(blocked),
            ..
        } => Some(blocked.reason.clone()),
        _ => None,
    };
    if let Some(reason) = blocked(after)
        && before.and_then(blocked) != Some(reason.clone())
    {
        details.push(Detail::Reason { reason });
    }

    append(
        connection,
        before.map(|before| before.state.kind().to_string()),
        Draft {
            project,
            kind: Kind::JobRun,
            object: after.id.to_string(),
            name,
            state: after.state.kind().to_string(),
            details,
        },
        at,
    )
}

// Appends the event for a write: created when there was no record, removed
// when the state becomes `removed`, and updated when the state changed or
// there are details. Anything else appends nothing.
fn append(
    connection: &Connection,
    previous: Option<String>,
    draft: Draft,
    at: UnixMillis,
) -> Result<()> {
    let change = match previous.as_deref() {
        None => Change::Created,
        Some(previous) if previous != REMOVED && draft.state == REMOVED => Change::Removed,
        Some(previous) if previous == draft.state && draft.details.is_empty() => return Ok(()),
        Some(_) => Change::Updated,
    };
    let event = Event {
        sequence: 0,
        at,
        project: draft.project,
        project_name: None,
        kind: draft.kind,
        object: draft.object,
        name: draft.name,
        change,
        state: draft.state,
        details: draft.details,
    };
    records::execute(
        connection,
        INSERT_EVENT,
        params![
            event.at,
            event.project,
            event.kind.as_str(),
            event.object,
            event.name,
            encode(&event)?,
        ],
    )?;
    let sequence = to_u64(connection.last_insert_rowid(), "event sequence")?;
    records::execute(
        connection,
        TRIM,
        params![
            event.at.before(RETENTION_MS),
            sequence.saturating_sub(MAX_EVENTS),
        ],
    )?;
    Ok(())
}

// What changed in a workload's revision, scale, update, and traffic split.
fn update_details(before: &Workload, after: &Workload) -> Vec<Detail> {
    let mut details = Vec::new();
    if before.revision != after.revision {
        details.push(Detail::Revision {
            revision: after.revision,
        });
    }

    if before.desired_replicas != after.desired_replicas {
        details.push(Detail::Replicas {
            replicas: after.desired_replicas,
        });
    }

    if let Some(status) = &after.update_status {
        let old = before.update_status.as_ref();
        // The update failed and reverted in one commit.
        if let Some(revert) = &status.reverts
            && old.is_some_and(|old| {
                old.template_generation == revert.template_generation
                    && !matches!(old.state, UpdateState::Reverting { .. })
            })
        {
            details.push(Detail::Update {
                revision: revert.revision,
                state: "reverting".to_owned(),
                reason: Some(revert.reason.clone()),
            });
        }

        if old.is_none_or(|old| {
            old.template_generation != status.template_generation || old.state != status.state
        }) {
            let reason = match &status.state {
                UpdateState::Failed { reason } | UpdateState::Reverting { reason, .. } => {
                    Some(reason.clone())
                }
                _ => None,
            };
            details.push(Detail::Update {
                revision: status.revision,
                state: status.state.kind().as_str().to_owned(),
                reason,
            });
        }
    }

    let split = |workload: &Workload| {
        workload
            .update_status
            .as_ref()
            .and_then(UpdateStatus::split)
    };
    match (split(before), split(after)) {
        (old, Some(new)) if old != Some(new) => details.push(Detail::Traffic {
            revision: new.revision,
            percent: Some(new.percent),
        }),
        (Some(old), None) => details.push(Detail::Traffic {
            revision: old.revision,
            percent: None,
        }),
        _ => {}
    }
    details
}

// What changed in a workload's replicas.
fn replica_details(before: &Workload, after: &Workload) -> Vec<Detail> {
    let mut details = Vec::new();
    for replica in &after.replicas {
        let previous = before.replicas.iter().find(|old| old.id == replica.id);
        if let Some(instance) = bound(replica)
            && previous.and_then(bound) != Some(instance)
        {
            details.push(Detail::ReplicaBound {
                replica: replica.id,
                ordinal: replica.ordinal,
                revision: replica.revision,
                instance,
            });
        }

        let phase = rollout_phase(replica);
        if let Some((revision, phase)) = phase
            && previous.and_then(rollout_phase) != Some((revision, phase))
        {
            details.push(Detail::Rollout {
                replica: replica.id,
                ordinal: replica.ordinal,
                revision,
                phase,
            });
        }

        let reason = replica.blocked.as_ref().map(|blocked| &blocked.reason);
        let previous_reason = previous
            .and_then(|old| old.blocked.as_ref())
            .map(|blocked| &blocked.reason);
        match (previous_reason, reason) {
            (previous, Some(reason)) if previous != Some(reason) => {
                details.push(Detail::ReplicaBlocked {
                    replica: replica.id,
                    ordinal: replica.ordinal,
                    reason: reason.clone(),
                });
            }
            (Some(_), None) => details.push(Detail::ReplicaUnblocked {
                replica: replica.id,
                ordinal: replica.ordinal,
            }),
            _ => {}
        }
    }

    for replica in &before.replicas {
        if !after.replicas.iter().any(|new| new.id == replica.id) {
            details.push(Detail::ReplicaRemoved {
                replica: replica.id,
                ordinal: replica.ordinal,
            });
        }
    }
    details
}

fn bound(replica: &Replica) -> Option<InstanceId> {
    match replica.state {
        State::Bound { instance } => Some(instance),
        _ => None,
    }
}

fn rollout_phase(replica: &Replica) -> Option<(RevisionId, Phase)> {
    replica
        .rollout
        .as_ref()
        .map(|rollout| (rollout.selection.revision, phase(&rollout.phase)))
}

fn phase(phase: &UpdatePhase) -> Phase {
    match phase {
        UpdatePhase::Preparing { .. } => Phase::Preparing,
        UpdatePhase::Starting { .. } => Phase::Starting,
        UpdatePhase::Switching => Phase::Switching,
        UpdatePhase::Draining { .. } => Phase::Draining,
        UpdatePhase::Retiring => Phase::Retiring,
        UpdatePhase::Aborting { .. } => Phase::Aborting,
        UpdatePhase::Succeeded => Phase::Succeeded,
        UpdatePhase::Failed { .. } => Phase::Failed,
    }
}

impl ControllerStore {
    // The events after the filter's cursor, oldest first. The page's `next`
    // passes every event this read considered, so a reader that filters
    // most events out still moves forward.
    pub fn list_events(&self, filter: &EventFilter) -> Result<Page> {
        let tx = self.connection.snapshot()?;
        let (first, last): (Option<u64>, Option<u64>) =
            records::one_row(&tx, BOUNDS, [], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let last = last.unwrap_or(0);
        let after = filter.after.unwrap_or(0);
        let truncated =
            filter.after.is_some() && first.is_some_and(|first| after.saturating_add(1) < first);
        let kinds = serde_json::to_string(
            &filter
                .kinds
                .iter()
                .map(|kind| kind.as_str())
                .collect::<Vec<_>>(),
        )?;
        let rows = records::rows(
            &tx,
            PAGE,
            // A cursor past the newest event reads nothing either way, and
            // the caller's cursor may not fit an SQLite integer.
            params![
                after.min(last),
                last,
                filter.scope.glob(),
                kinds,
                filter.name,
                filter.limit,
            ],
            |row| {
                Ok((
                    row.get::<_, u64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?;
        let mut events = Vec::new();
        for (sequence, record, path) in rows {
            let mut event: Event = decode(&record)?;
            event.sequence = sequence;
            event.project_name = path;
            events.push(event);
        }

        let full = len_u64(events.len()) >= u64::from(filter.limit);
        let next = match events.last() {
            Some(event) if full => event.sequence,
            _ => last.max(after),
        };
        Ok(Page {
            events,
            next,
            truncated,
        })
    }
}

#[cfg(test)]
mod tests;
