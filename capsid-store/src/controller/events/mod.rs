use capsid_database::{
    Result,
    records::{self, decode, encode},
};
use capsid_model::{
    Instance, InstanceId, NodeId, ObservedState, ProjectId, RequestId, RevisionId,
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
use serde::Serialize;
use serde_json::Value;

use crate::{controller::ControllerStore, scope::Scope};

const REMOVED: &str = "removed";

const INSERT: &str = "
    INSERT INTO events (at, project, kind, object, name, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const TRIM: &str = "DELETE FROM events WHERE at < ?1 OR sequence <= ?2";

const JOB_WORKLOAD: &str =
    "SELECT project, json_extract(record, '$.name') FROM workloads WHERE id = ?1";

const BOUNDS: &str = "SELECT MIN(sequence), MAX(sequence) FROM events";

const PAGE: &str = "
    SELECT events.sequence, events.record, projects.path FROM events
    LEFT JOIN projects ON projects.id = events.project
    WHERE events.sequence > ?1 AND events.sequence <= ?2
        AND (?3 IS NULL OR events.project IN (SELECT id FROM projects WHERE ancestry GLOB ?3))
        AND events.kind IN (SELECT value FROM json_each(?4))
        AND (?5 IS NULL OR events.name = ?5)
    ORDER BY events.sequence LIMIT ?6";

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

pub(crate) fn instance(
    connection: &Connection,
    before: Option<&Instance>,
    after: &Instance,
    at: UnixMillis,
) -> Result<()> {
    let mut details = Vec::new();
    if moved(before.map(|before| before.worker), after.worker) {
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

    append(
        connection,
        before
            .map(|before| state_name(&before.observed))
            .transpose()?,
        Draft {
            project: after.project,
            kind: Kind::Instance,
            object: after.id.to_string(),
            name: Some(after.spec.name.to_string()),
            state: state_name(&after.observed)?,
            details,
        },
        at,
    )
}

// A preemption, as an event of the instance it stops.
pub(crate) fn preempted(
    connection: &Connection,
    instance: &Instance,
    reason: String,
    at: UnixMillis,
) -> Result<()> {
    let state = state_name(&instance.observed)?;
    append(
        connection,
        Some(state.clone()),
        Draft {
            project: instance.project,
            kind: Kind::Instance,
            object: instance.id.to_string(),
            name: Some(instance.spec.name.to_string()),
            state,
            details: vec![Detail::Reason { reason }],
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
        Some(instance) => state_name(&instance.observed)?,
        None => REMOVED.to_owned(),
    };
    append(
        connection,
        Some(state.clone()),
        Draft {
            project: credential.project,
            kind: Kind::Instance,
            object: credential.instance.to_string(),
            name: instance.map(|instance| instance.spec.name.to_string()),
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

pub(crate) fn workload(
    connection: &Connection,
    before: Option<&Workload>,
    after: &Workload,
    at: UnixMillis,
) -> Result<()> {
    let details = match before {
        Some(before) => workload_details(before, after),
        None => Vec::new(),
    };
    append(
        connection,
        before.map(|before| state_name(&before.state)).transpose()?,
        Draft {
            project: after.project,
            kind: Kind::Workload,
            object: after.id.to_string(),
            name: Some(after.name.clone()),
            state: state_name(&after.state)?,
            details,
        },
        at,
    )
}

// Records something done to a workload that changes no field of it, such as
// running one of its actions.
pub(crate) fn action(
    connection: &Connection,
    workload: &Workload,
    detail: Detail,
    at: UnixMillis,
) -> Result<()> {
    let state = state_name(&workload.state)?;
    append(
        connection,
        Some(state.clone()),
        Draft {
            project: workload.project,
            kind: Kind::Workload,
            object: workload.id.to_string(),
            name: Some(workload.name.clone()),
            state,
            details: vec![detail],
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

pub(crate) fn job_run(
    connection: &Connection,
    before: Option<&Run>,
    after: &Run,
    at: UnixMillis,
) -> Result<()> {
    let (project, name) = connection
        .prepare_cached(JOB_WORKLOAD)?
        .query_row([after.workload], |row| Ok((row.get(0)?, row.get(1)?)))?;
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
        before.map(|before| state_name(&before.state)).transpose()?,
        Draft {
            project,
            kind: Kind::JobRun,
            object: after.id.to_string(),
            name,
            state: state_name(&after.state)?,
            details,
        },
        at,
    )
}

pub(crate) fn run(
    connection: &Connection,
    before: Option<&RunIntent>,
    after: &RunIntent,
    at: UnixMillis,
) -> Result<()> {
    let previous = before.map(|before| state_name(&before.state)).transpose()?;
    let state = state_name(&after.state)?;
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
        _ if previous.as_deref() == Some(state.as_str()) => {}
        run::State::Created { instance } => details.push(Detail::Instance {
            instance: *instance,
        }),
        run::State::Failed { reason } => details.push(Detail::Reason {
            reason: reason.clone(),
        }),
        run::State::Cancelled => {}
    }

    append(
        connection,
        previous,
        Draft {
            project: after.project,
            kind: Kind::Run,
            object: after.request_id.to_string(),
            name: Some(after.run.name.to_string()),
            state,
            details,
        },
        at,
    )
}

pub(crate) fn volume(
    connection: &Connection,
    before: Option<&Volume>,
    after: &Volume,
    at: UnixMillis,
) -> Result<()> {
    let mut details = Vec::new();
    if moved(before.map(|before| before.worker), after.worker) {
        details.push(Detail::Worker {
            worker: after.worker,
        });
    }

    append(
        connection,
        before.map(|before| state_name(&before.state)).transpose()?,
        Draft {
            project: after.project,
            kind: Kind::Volume,
            object: after.id.to_string(),
            name: Some(after.spec.name.to_string()),
            state: state_name(&after.state)?,
            details,
        },
        at,
    )
}

pub(crate) fn durable(
    connection: &Connection,
    before: Option<&Durable>,
    after: &Durable,
    at: UnixMillis,
) -> Result<()> {
    let mut details = Vec::new();
    if let Some(instance) = after.instance
        && before.and_then(|before| before.instance) != Some(instance)
    {
        details.push(Detail::Instance { instance });
    }

    append(
        connection,
        before.map(|before| state_name(&before.state)).transpose()?,
        Draft {
            project: after.project,
            kind: Kind::Durable,
            object: after.id.to_string(),
            name: Some(after.key.clone()),
            state: state_name(&after.state)?,
            details,
        },
        at,
    )
}

pub(crate) fn job_group(
    connection: &Connection,
    before: Option<&Group>,
    after: &Group,
    at: UnixMillis,
) -> Result<()> {
    append(
        connection,
        before.map(|before| state_name(&before.state)).transpose()?,
        Draft {
            project: after.project,
            kind: Kind::JobGroup,
            object: after.id.to_string(),
            name: Some(after.spec.name.to_string()),
            state: state_name(&after.state)?,
            details: Vec::new(),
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
    connection.prepare_cached(INSERT)?.execute(params![
        event.at,
        event.project,
        event.kind.as_str(),
        event.object,
        event.name,
        encode(&event)?,
    ])?;
    let sequence = records::unsigned(connection.last_insert_rowid())?;
    connection.prepare_cached(TRIM)?.execute(params![
        UnixMillis::from_ms(event.at.as_ms().saturating_sub(RETENTION_MS)),
        records::signed(sequence.saturating_sub(MAX_EVENTS))?,
    ])?;
    Ok(())
}

// Whether a record's worker is news: a new record placed on one, or an
// existing record whose worker changed.
fn moved(before: Option<Option<NodeId>>, after: Option<NodeId>) -> bool {
    match before {
        Some(before) => before != after,
        None => after.is_some(),
    }
}

// The name of a record's state: a plain string, or the `kind` of a tagged
// one.
fn state_name<T: Serialize>(state: &T) -> Result<String> {
    Ok(match serde_json::to_value(state)? {
        Value::String(name) => name,
        Value::Object(fields) => fields
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        _ => String::new(),
    })
}

fn workload_details(before: &Workload, after: &Workload) -> Vec<Detail> {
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
                state: status.state.as_str().to_owned(),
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
        let (first, last): (Option<i64>, Option<i64>) = self
            .connection
            .prepare_cached(BOUNDS)?
            .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let first = first.map(records::unsigned).transpose()?;
        let last = last.map(records::unsigned).transpose()?.unwrap_or(0);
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
        let mut statement = self.connection.prepare_cached(PAGE)?;
        let rows = statement.query_map(
            params![
                records::signed(after)?,
                records::signed(last)?,
                filter.scope.glob(),
                kinds,
                filter.name,
                filter.limit,
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?;
        let mut events = Vec::new();
        for row in rows {
            let (sequence, record, path) = row?;
            let mut event: Event = decode(&record)?;
            event.sequence = records::unsigned(sequence)?;
            event.project_name = path;
            events.push(event);
        }

        let full = events.len() >= usize::try_from(filter.limit).unwrap_or(usize::MAX);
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
