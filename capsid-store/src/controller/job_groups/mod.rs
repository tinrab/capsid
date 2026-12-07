mod dispatch;
mod manage;
mod submit;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    Instance, JobGroupId, JobRunId, ObservedState, RequestId, WorkloadId,
    job::group::{self, Group, State},
    time::UnixMillis,
    workload::{Spec, Workload},
};
use rusqlite::{
    Connection, Error::FromSqlConversionFailure, OptionalExtension, Params, Row, params,
    types::Type,
};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{ControllerStore, dispatch::terminated, events, jobs, workloads},
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
};

pub use self::dispatch::Observation;

#[derive(Debug, Clone)]
pub struct Membership {
    pub group: JobGroupId,
    pub workload: WorkloadId,
    pub submission: RequestId,
    pub queue_order: u64,
    pub slot: Option<JobRunId>,
    pub slot_order: Option<u64>,
    pub cancel: RequestId,
    pub remove: RequestId,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Create {
        spec: group::Spec,
        group: JobGroupId,
    },
    Submit {
        target: String,
        group: JobGroupId,
        spec: Box<Spec>,
        workload: WorkloadId,
    },
    Cancel {
        target: String,
        group: JobGroupId,
    },
    Remove {
        target: String,
        group: JobGroupId,
    },
}

const RESERVED_RECEIPTS: &str = "
    SELECT COALESCE(SUM(
        CASE json_extract(record, '$.state')
            WHEN 'active' THEN 2
            WHEN 'cancelling' THEN 1
            WHEN 'cancelled' THEN 1
            ELSE 0
        END
    ), 0)
    FROM job_groups WHERE project = ?1";

const MEMBERS: &str = "
    SELECT group_id, workload, submission, queue_order, slot_run, slot_order, cancel_request,
        remove_request
    FROM job_group_members";

const LAUNCH_GROUP: &str = "
    SELECT m.group_id FROM job_group_members m
    JOIN workload_launches l ON l.workload = m.workload
    WHERE l.request = ?1";

const RELEASED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM job_group_members m
        JOIN workload_launches l ON l.workload = m.workload
        JOIN instances i ON i.creation_request = l.request
        WHERE i.id = ?1 AND m.group_id = ?2 AND m.slot_run IS NULL
    )";

const RETRYING: &str = "
    SELECT EXISTS(
        SELECT 1 FROM job_group_members m
        JOIN workloads w ON w.id = m.workload
        JOIN job_runs j ON j.id = w.job
        JOIN workload_launches l ON l.workload = w.id
        JOIN instances i ON i.creation_request = l.request
        WHERE i.id = ?1 AND m.group_id = ?2 AND j.state = 'retrying'
    )";

const MEMBER_RECEIPTS: &str = "
    SELECT COUNT(*) FROM requests
    WHERE kind = ?1 AND json_extract(record, '$.workload') = ?2 AND created >= ?3";

const DISPATCH_ORDER: &str = "
    SELECT w.record FROM workloads w
    LEFT JOIN job_group_members m ON m.workload = w.id
    WHERE w.name IS NOT NULL
    ORDER BY
        CASE
            WHEN m.workload IS NULL THEN 0
            WHEN m.slot_order IS NOT NULL THEN 1
            ELSE 2
        END,
        m.slot_order,
        w.rowid";

const INSERT_MEMBER: &str = "
    INSERT INTO job_group_members
        (workload, group_id, submission, queue_order, cancel_request, remove_request)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

impl Named for Group {
    type Id = JobGroupId;

    const RESOURCE: Resource = Resource::JobGroup;

    const BY_ID: &'static str = "
        SELECT record FROM job_groups
        WHERE id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM job_groups
        WHERE name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

fn insert_receipt(
    connection: &Connection,
    scope: Scope,
    id: RequestId,
    receipt: &Request,
) -> Result<()> {
    // Preserve room for each of the scope's groups' first cancellation and
    // removal. The caller changes group intent in this same transaction before
    // writing its receipt, so those operations consume their reserved room.
    // Repeated new mutation IDs cannot spend another group's cleanup budget.
    let reserved = records::count(connection, RESERVED_RECEIPTS, [receipts::owner(scope)])?;
    receipts::ensure_capacity(
        connection,
        RequestKind::JobGroup,
        scope,
        reserved,
        group::MAX_REQUESTS as u64,
    )?;
    receipts::insert(connection, scope, RequestKind::JobGroup, id, receipt)
}

pub(crate) fn find(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<JobGroupId>>,
) -> Result<Group> {
    named::find_named(connection, scope, target)
}

fn find_by_id(connection: &Connection, id: JobGroupId) -> Result<Group> {
    named::find_id::<Group>(connection, &id)
}

const UPDATE_GROUP: &str = "UPDATE job_groups SET name = ?1, record = ?2 WHERE id = ?3";

pub(crate) fn update_group(connection: &Connection, group: &Group) -> Result<()> {
    let before: Option<Group> = named::get_id(connection, &group.id)?;
    if before.as_ref() == Some(group) {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_GROUP,
        params![
            (group.state != State::Removed).then_some(&group.spec.name),
            records::encode(group)?,
            group.id
        ],
        Resource::JobGroup,
        group.id,
    )?;
    events::job_group(connection, before.as_ref(), group, UnixMillis::now())
}

fn member(row: &Row<'_>) -> rusqlite::Result<Membership> {
    let ordinal = |index: usize| -> rusqlite::Result<u64> {
        let value: i64 = row.get(index)?;
        u64::try_from(value)
            .map_err(|error| FromSqlConversionFailure(index, Type::Integer, Box::new(error)))
    };
    Ok(Membership {
        group: row.get(0)?,
        workload: row.get(1)?,
        submission: row.get(2)?,
        queue_order: ordinal(3)?,
        slot: row.get(4)?,
        slot_order: row
            .get::<_, Option<i64>>(5)?
            .map(|_| ordinal(5))
            .transpose()?,
        cancel: row.get(6)?,
        remove: row.get(7)?,
    })
}

fn read_members(
    connection: &Connection,
    filter: &str,
    parameters: impl Params,
) -> Result<Vec<Membership>> {
    Ok(connection
        .prepare_cached(&format!("{MEMBERS} {filter} ORDER BY queue_order"))?
        .query_map(parameters, member)?
        .collect::<Result<_, _>>()?)
}

pub(crate) fn members(
    connection: &Connection,
    group: Option<JobGroupId>,
) -> Result<Vec<Membership>> {
    match group {
        Some(group) => read_members(connection, "WHERE group_id = ?1", [group]),
        None => read_members(
            connection,
            "WHERE EXISTS(
                SELECT 1 FROM job_groups g WHERE g.id = group_id AND g.name IS NOT NULL
            )",
            params![],
        ),
    }
}

pub(crate) fn membership(
    connection: &Connection,
    workload: WorkloadId,
) -> Result<Option<Membership>> {
    Ok(read_members(connection, "WHERE workload = ?1", [workload])?.pop())
}

pub(crate) fn admitted(connection: &Connection, workload: WorkloadId) -> Result<bool> {
    let row: Option<(JobGroupId, Option<JobRunId>)> = connection
        .query_row(
            "SELECT group_id, slot_run FROM job_group_members WHERE workload = ?1",
            [workload],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((group, slot)) = row else {
        return Ok(true);
    };
    let workload = workloads::find_by_id(connection, workload)?;
    Ok(find_by_id(connection, group)?.state == State::Active
        && slot.is_some_and(|slot| workload.job == Some(slot))
        && workload
            .job
            .map(|run| jobs::find(connection, run))
            .transpose()?
            .is_some_and(|run| {
                matches!(
                    run.state,
                    capsid_model::job::State::Pending | capsid_model::job::State::Retrying { .. }
                )
            }))
}

pub(crate) fn group_for_launch(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<JobGroupId>> {
    records::value(connection, LAUNCH_GROUP, [request])
}

pub(crate) fn dormant(connection: &Connection, instance: &Instance) -> Result<bool> {
    let Some(group) = instance.job_group else {
        return Ok(false);
    };
    if !matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. } | ObservedState::Removed
    ) {
        return Ok(false);
    }

    if records::exists(connection, RELEASED, params![instance.id, group])? {
        return Ok(true);
    }

    // A group slot is not a worker reservation. A queued retry must reacquire
    // compute atomically at start, without charging its terminated predecessor.
    let retrying = records::exists(connection, RETRYING, params![instance.id, group])?;
    Ok(retrying && terminated(connection, instance)?)
}

pub(crate) fn retry_member(
    connection: &Connection,
    workload: WorkloadId,
    run: JobRunId,
) -> Result<()> {
    let Some(member) = membership(connection, workload)? else {
        return Ok(());
    };
    if find_by_id(connection, member.group)?.state != State::Active {
        return Err(StoreError::conflict(
            "cancelled or removing groups cannot retry members",
        ));
    }

    // The caller has inserted the new run in this transaction. Rejecting here
    // rolls it back together with the selection and retry receipt.
    let retained = records::count(
        connection,
        "SELECT COUNT(*) FROM job_runs WHERE workload = ?1",
        [workload],
    )?;
    if retained > group::MAX_RETAINED_RUNS as u64 {
        return Err(StoreError::quota_exceeded(
            "group member retained-run limit reached; submit a new member",
        ));
    }

    if member.slot.is_some() {
        connection.execute(
            "UPDATE job_group_members SET slot_run = ?1 WHERE workload = ?2",
            params![run, workload],
        )?;
    } else {
        let order = next_order(connection)?;
        connection.execute(
            "UPDATE job_group_members SET queue_order = ?1 WHERE workload = ?2",
            params![order, workload],
        )?;
    }
    Ok(())
}

pub(crate) fn admit_member_removal(connection: &Connection, workload: WorkloadId) -> Result<()> {
    if membership(connection, workload)?.is_none() {
        return Ok(());
    }

    records::ensure_capacity(
        connection,
        MEMBER_RECEIPTS,
        params![RequestKind::Workload, workload, receipts::horizon()],
        group::MAX_MEMBER_REQUESTS as u64,
        StoreError::quota_exceeded(
            "group member receipt history is full; replay the original removal request",
        ),
    )
}

fn next_order(connection: &Connection) -> Result<i64> {
    let last: i64 = connection.query_row(
        "SELECT COALESCE(MAX(queue_order), 0) FROM job_group_members",
        [],
        |row| row.get(0),
    )?;
    let next = records::next_sequence(records::unsigned(last)?, "job-group queue order")?;
    records::signed(next)
}

impl ControllerStore {
    pub fn dispatch_workloads(&self) -> Result<Vec<Workload>> {
        records::list(&self.connection, DISPATCH_ORDER, [])
    }

    pub fn list_group_memberships(&self) -> Result<Vec<Membership>> {
        members(&self.connection, None)
    }

    pub fn group_launch_admitted(&self, workload: WorkloadId) -> Result<bool> {
        admitted(&self.connection, workload)
    }

    pub fn find_job_group(&self, target: impl Into<Target<JobGroupId>>) -> Result<Group> {
        find(&self.connection, self.scope, target)
    }

    pub fn list_job_groups(&self) -> Result<Vec<Group>> {
        records::list(
            &self.connection,
            "SELECT record FROM job_groups
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
            ORDER BY rowid",
            [self.scope.glob()],
        )
    }
}

#[cfg(test)]
mod tests;
