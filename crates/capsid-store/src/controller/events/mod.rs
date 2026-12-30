use capsid_core::len_u64;
use capsid_database::{Result, records};
use capsid_model::{
    Instance, ProjectId, RequestId,
    durable::DurableClass,
    event::{Change, Detail, Event, Kind, MAX_EVENTS, MAX_SHARE, Page, RETENTION_MS},
    issuer::Credential,
    job::{self, Run},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, projects, reach::Remains},
    conversion::to_u64,
    scope::{Scope, in_scope},
};

pub(crate) const REMOVED: &str = "removed";

// The state of a durable shard's event, which only an owner change writes.
const OWNED: &str = "owned";

const LOST: &str = "lost";

const RESET: &str = "reset";

const INSERT_EVENT: &str = "
    INSERT INTO events (recorded_at, project, kind, object, name, record, top)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

// How many events are written between two looks for those to drop.
const TRIM_EVERY: u64 = 64;

const LAST_EXPIRED_EVENT: &str = "SELECT MAX(sequence) FROM events WHERE recorded_at < ?1";

const DELETE_EXPIRED_EVENTS: &str = "DELETE FROM events WHERE recorded_at < ?1";

// The newest event of a tree that is one too many.
const EVENT_BEYOND: &str = "
    SELECT sequence FROM events WHERE top = ?1 ORDER BY sequence DESC LIMIT 1 OFFSET ?2";

const DELETE_EVENTS_THROUGH: &str = "DELETE FROM events WHERE top = ?1 AND sequence <= ?2";

const LARGEST_TREE: &str = "
    SELECT top, COUNT(*) AS held, SUM(COUNT(*)) OVER () FROM events
    GROUP BY top ORDER BY held DESC LIMIT 1";

// Up to where events of a tree are gone; those that expired are under no tree.
const PUT_EVENT_TRIM: &str = "
    INSERT INTO event_trims (top, sequence) VALUES (?1, ?2)
    ON CONFLICT(top) DO UPDATE SET sequence = MAX(sequence, excluded.sequence)";

const EVERY_TREE: &str = "";

const JOB_WORKLOAD: &str =
    "SELECT project, json_extract(record, '$.name') FROM workloads WHERE id = ?1";

const LAST_EVENT: &str = "SELECT COALESCE(MAX(sequence), 0) FROM events";

const LAST_TRIMMED_EVENT: &str = "
    SELECT COALESCE(MAX(sequence), 0) FROM event_trims WHERE ?1 IS NULL OR top IN ('', ?1)";

const LIST_EVENTS: &str = concat!(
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

// A reason that is new.
pub(crate) fn new_reason(before: Option<&String>, after: Option<&String>) -> Option<Detail> {
    after
        .filter(|reason| before != Some(reason))
        .map(|reason| Detail::Reason {
            reason: reason.clone(),
        })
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

// The event of a record that is gone.
pub(crate) fn removed<T: Evented>(
    connection: &Connection,
    record: &T,
    at: UnixMillis,
) -> Result<()> {
    append(
        connection,
        Some(record.state()),
        Draft {
            project: record.project(),
            kind: T::KIND,
            object: record.object(),
            name: record.name(),
            state: REMOVED.to_owned(),
            details: Vec::new(),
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

// A shard of a durable class got a new owner.
pub(crate) fn shard_moved(
    connection: &Connection,
    class: &DurableClass,
    shard: u16,
    detail: Detail,
    at: UnixMillis,
) -> Result<()> {
    about_shard(connection, class, shard, OWNED, vec![detail], at)
}

// Too few of the workers that keep a shard are left, or none.
pub(crate) fn shard_forgotten(
    connection: &Connection,
    class: &DurableClass,
    shard: u16,
    remains: Remains,
    at: UnixMillis,
) -> Result<()> {
    match remains {
        Remains::Enough => Ok(()),
        Remains::Few { left } => {
            let details = vec![Detail::ReplicasForgotten { left }];
            about_shard(connection, class, shard, OWNED, details, at)
        }
        Remains::Nothing => about_shard(connection, class, shard, LOST, Vec::new(), at),
    }
}

// An event names the class and the shard, as `CLASS/SHARD`.
fn about_shard(
    connection: &Connection,
    class: &DurableClass,
    shard: u16,
    state: &str,
    details: Vec<Detail>,
    at: UnixMillis,
) -> Result<()> {
    append(
        connection,
        Some(OWNED.to_owned()),
        Draft {
            project: class.project,
            kind: Kind::DurableShard,
            object: class.id.to_string(),
            name: Some(format!("{}/{shard}", class.spec.name)),
            state: state.to_owned(),
            details,
        },
        at,
    )
}

// An object of a script class was reset; the event names its class's ID and
// its key, as a sandbox durable's names the key.
pub(crate) fn object_reset(
    connection: &Connection,
    class: &DurableClass,
    key: &str,
    reason: String,
    at: UnixMillis,
) -> Result<()> {
    append(
        connection,
        Some(RESET.to_owned()),
        Draft {
            project: class.project,
            kind: Kind::Durable,
            object: class.id.to_string(),
            name: Some(key.to_owned()),
            state: RESET.to_owned(),
            details: vec![Detail::Reason { reason }],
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
            records::encode(&event)?,
            top(connection, event.project)?,
        ],
    )?;
    let sequence = to_u64(connection.last_insert_rowid(), "event sequence")?;
    if sequence.is_multiple_of(TRIM_EVERY) {
        trim(connection, event.project, event.at)?;
    }
    Ok(())
}

// The top-level project of a project, which may be gone.
fn top(connection: &Connection, project: ProjectId) -> Result<ProjectId> {
    match projects::path_ids(connection, project) {
        Ok(path) => Ok(path.first().copied().unwrap_or(project)),
        Err(error) if error.is_not_found() => Ok(project),
        Err(error) => Err(error),
    }
}

fn trim(connection: &Connection, project: ProjectId, now: UnixMillis) -> Result<()> {
    let old = now.before(RETENTION_MS);
    let expired: Option<u64> = records::one(connection, LAST_EXPIRED_EVENT, [old])?;
    if let Some(expired) = expired {
        records::execute(connection, DELETE_EXPIRED_EVENTS, [old])?;
        records::execute(connection, PUT_EVENT_TRIM, params![EVERY_TREE, expired])?;
    }

    keep(connection, top(connection, project)?, MAX_SHARE)?;
    let largest: Option<(ProjectId, u64, u64)> =
        records::row(connection, LARGEST_TREE, [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    if let Some((largest, held, total)) = largest
        && total > MAX_EVENTS
    {
        keep(connection, largest, held.saturating_sub(total - MAX_EVENTS))?;
    }
    Ok(())
}

// Keeps the newest events of a tree.
fn keep(connection: &Connection, top: ProjectId, count: u64) -> Result<()> {
    let beyond: Option<u64> = records::value(connection, EVENT_BEYOND, params![top, count])?;
    if let Some(beyond) = beyond {
        records::execute(connection, DELETE_EVENTS_THROUGH, params![top, beyond])?;
        records::execute(connection, PUT_EVENT_TRIM, params![top, beyond])?;
    }
    Ok(())
}

// The sequence of the newest event in the cluster.
pub(crate) fn last_sequence(connection: &Connection) -> Result<u64> {
    records::one(connection, LAST_EVENT, [])
}

impl ControllerStore {
    // The events after the filter's cursor, oldest first. The page's `next`
    // passes every event this read considered, so a reader that filters
    // most events out still moves forward.
    pub fn list_events(&self, filter: &EventFilter) -> Result<Page> {
        let tx = self.connection.snapshot()?;
        let last = last_sequence(&tx)?;
        let after = filter.after.unwrap_or(0);
        let tree = filter
            .scope
            .project()
            .map(|project| top(&tx, project))
            .transpose()?;
        let gone: u64 = records::one(&tx, LAST_TRIMMED_EVENT, [tree])?;
        let truncated = filter.after.is_some() && after < gone;
        let kinds = serde_json::to_string(
            &filter
                .kinds
                .iter()
                .map(|kind| kind.as_str())
                .collect::<Vec<_>>(),
        )?;
        let rows = records::rows(
            &tx,
            LIST_EVENTS,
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
            let mut event: Event = records::decode(&record)?;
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
