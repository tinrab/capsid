//! Group membership and slot ownership share ordinary job transactions.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::{
    domain::{Instance, JobGroupId, JobRunId, ObservedState, RequestId, RunSource, WorkloadId},
    job_group::{self, Group, State},
    workload::{Kind, Spec, Workload},
};

use super::{ControllerStore, StoreError, workloads};

mod dispatch;
mod manage;
pub(crate) use dispatch::Observation;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS job_groups (
            id TEXT PRIMARY KEY, name TEXT UNIQUE, record TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS job_group_members (
            workload TEXT PRIMARY KEY REFERENCES workloads(id),
            group_id TEXT NOT NULL REFERENCES job_groups(id),
            submission TEXT UNIQUE NOT NULL,
            queue_order INTEGER UNIQUE NOT NULL CHECK (queue_order > 0),
            slot_run TEXT REFERENCES job_runs(id),
            slot_order INTEGER,
            cancel_request TEXT NOT NULL,
            remove_request TEXT NOT NULL,
            CHECK ((slot_run IS NULL) = (slot_order IS NULL)),
            CHECK (slot_order IS NULL OR slot_order > 0)
         );
         CREATE INDEX IF NOT EXISTS job_group_queue ON job_group_members(group_id,queue_order);",
    )?;
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct Membership {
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
#[serde(tag = "kind", rename_all = "snake_case")]
enum Request {
    Create {
        spec: job_group::Spec,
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

fn request(connection: &Connection, id: RequestId) -> Result<Option<Request>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM requests WHERE kind='job_group' AND request=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn receipt(connection: &Connection, id: RequestId, value: &Request) -> Result<(), StoreError> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM requests WHERE kind='job_group'",
        [],
        |row| row.get(0),
    )?;
    // Preserve room for each group's first cancellation and removal. The
    // caller changes group intent in this same transaction before writing its
    // receipt, so those operations consume their reserved room. Repeated new
    // mutation IDs cannot spend another group's cleanup budget.
    let reserved_receipts: i64 = connection.query_row(
        "SELECT COALESCE(SUM(CASE json_extract(record,'$.state') WHEN 'active'
            THEN 2 WHEN 'cancelling' THEN 1 WHEN 'cancelled' THEN 1 ELSE 0 END),0)
            FROM job_groups",
        [],
        |row| row.get(0),
    )?;
    if count >= job_group::MAX_REQUESTS as i64 - reserved_receipts {
        return Err(StoreError::Busy("job-group receipt history is full"));
    }
    connection.execute(
        "INSERT INTO requests(kind,request,record) VALUES('job_group',?1,?2)",
        params![id.to_string(), serde_json::to_string(value)?],
    )?;
    Ok(())
}

fn submission(
    connection: &Connection,
    target: &str,
    id: RequestId,
    spec: &Spec,
) -> Result<Option<Workload>, StoreError> {
    match request(connection, id)? {
        Some(Request::Submit {
            target: accepted,
            group,
            spec: original,
            workload,
        }) if (target == accepted || target == group.to_string()) && *original == *spec => {
            Ok(Some(workloads::find(connection, &workload.to_string())?))
        }
        Some(_) => Err(StoreError::Conflict(
            "group request ID already used with different input".into(),
        )),
        None => Ok(None),
    }
}

pub(crate) fn find(connection: &Connection, target: &str) -> Result<Group, StoreError> {
    let query = if target.parse::<JobGroupId>().is_ok() {
        "SELECT record FROM job_groups WHERE id=?1"
    } else {
        "SELECT record FROM job_groups WHERE name=?1"
    };
    let record: String = connection
        .query_row(query, [target], |row| row.get(0))
        .optional()?
        .ok_or_else(|| StoreError::Conflict(format!("job group not found: {target}")))?;
    Ok(serde_json::from_str(&record)?)
}

pub(crate) fn save(connection: &Connection, group: &Group) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE job_groups SET name=?1,record=?2 WHERE id=?3",
        params![
            (group.state != State::Removed).then_some(&group.spec.name),
            serde_json::to_string(group)?,
            group.id.to_string()
        ],
    )?;
    Ok(())
}

fn read_members(
    connection: &Connection,
    group: Option<JobGroupId>,
    workload: Option<WorkloadId>,
) -> Result<Vec<Membership>, StoreError> {
    let (filter, parameter) = if let Some(workload) = workload {
        ("WHERE workload=?1", Some(workload.to_string()))
    } else if let Some(group) = group {
        ("WHERE group_id=?1", Some(group.to_string()))
    } else {
        (
            "WHERE ?1 IS NULL AND EXISTS(SELECT 1 FROM job_groups g WHERE g.id=group_id AND g.name IS NOT NULL)",
            None,
        )
    };
    let mut query = connection.prepare(&format!(
        "SELECT
        group_id,workload,submission,queue_order,slot_run,slot_order,cancel_request,remove_request
        FROM job_group_members {filter} ORDER BY queue_order"
    ))?;
    let rows = query.query_map([parameter], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<i64>>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, String>(7)?,
        ))
    })?;
    rows.map(|row| {
        let (group, workload, submission, queue_order, slot, slot_order, cancel, remove) = row?;
        let parse =
            |error| StoreError::Conflict(format!("invalid persisted group identity: {error}"));
        Ok(Membership {
            group: group.parse().map_err(parse)?,
            workload: workload.parse().map_err(parse)?,
            submission: submission.parse().map_err(parse)?,
            queue_order: ordinal(queue_order)?,
            slot: slot.map(|id| id.parse().map_err(parse)).transpose()?,
            slot_order: slot_order.map(ordinal).transpose()?,
            cancel: cancel.parse().map_err(parse)?,
            remove: remove.parse().map_err(parse)?,
        })
    })
    .collect()
}

pub(crate) fn members(
    connection: &Connection,
    group: Option<JobGroupId>,
) -> Result<Vec<Membership>, StoreError> {
    read_members(connection, group, None)
}

pub(crate) fn membership(
    connection: &Connection,
    workload: WorkloadId,
) -> Result<Option<Membership>, StoreError> {
    Ok(read_members(connection, None, Some(workload))?.pop())
}

pub(crate) fn admitted(connection: &Connection, workload: WorkloadId) -> Result<bool, StoreError> {
    let row: Option<(String, Option<String>)> = connection
        .query_row(
            "SELECT group_id,slot_run FROM job_group_members WHERE workload=?1",
            [workload.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((group, slot)) = row else {
        return Ok(true);
    };
    let workload = workloads::find(connection, &workload.to_string())?;
    Ok(find(connection, &group)?.state == State::Active
        && slot.is_some_and(|slot| workload.job.is_some_and(|run| run.to_string() == slot))
        && workload
            .job
            .map(|run| super::jobs::read(connection, run))
            .transpose()?
            .is_some_and(|run| {
                matches!(
                    run.state,
                    crate::job::State::Pending | crate::job::State::Retrying { .. }
                )
            }))
}

pub(super) fn group_for_launch(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<JobGroupId>, StoreError> {
    let group: Option<String> = connection
        .query_row(
            "SELECT m.group_id FROM job_group_members m JOIN workload_launches l ON
        l.workload=m.workload WHERE l.request=?1",
            [request.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    group
        .map(|group| {
            group
                .parse()
                .map_err(|error| StoreError::Conflict(format!("invalid group identity: {error}")))
        })
        .transpose()
}

pub(crate) fn dormant(connection: &Connection, instance: &Instance) -> Result<bool, StoreError> {
    let Some(group) = instance.job_group else {
        return Ok(false);
    };
    if !matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. } | ObservedState::Removed
    ) {
        return Ok(false);
    }
    let released = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM job_group_members m JOIN workload_launches l
        ON l.workload=m.workload JOIN instances i ON
        i.creation_request=l.request WHERE i.id=?1 AND m.group_id=?2 AND
        m.slot_run IS NULL)",
        params![instance.id.to_string(), group.to_string()],
        |row| row.get(0),
    )?;
    if released {
        return Ok(true);
    }
    // A group slot is not a worker reservation. A queued retry must reacquire
    // compute atomically at start, without charging its terminated predecessor.
    let retrying: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM job_group_members m JOIN workloads w ON
        w.id=m.workload JOIN job_runs j ON j.id=json_extract(w.record,'$.job')
        JOIN workload_launches l ON l.workload=w.id JOIN instances i ON
        i.creation_request=l.request WHERE i.id=?1 AND m.group_id=?2 AND
        json_extract(j.record,'$.state.kind')='retrying')",
        params![instance.id.to_string(), group.to_string()],
        |row| row.get(0),
    )?;
    Ok(retrying && super::dispatch::terminated(connection, instance)?)
}

pub(super) fn retry_member(
    connection: &Connection,
    workload: WorkloadId,
    run: JobRunId,
) -> Result<(), StoreError> {
    let Some(member) = membership(connection, workload)? else {
        return Ok(());
    };
    if find(connection, &member.group.to_string())?.state != State::Active {
        return Err(StoreError::Conflict(
            "cancelled or removing groups cannot retry members".into(),
        ));
    }
    // The caller has inserted the new run in this transaction. Rejecting here
    // rolls it back together with the selection and retry receipt.
    let retained: i64 = connection.query_row(
        "SELECT COUNT(*) FROM job_runs WHERE workload=?1",
        [workload.to_string()],
        |row| row.get(0),
    )?;
    if retained > job_group::MAX_RETAINED_RUNS as i64 {
        return Err(StoreError::Conflict(
            "group member retained-run limit reached; submit a new member".into(),
        ));
    }
    if member.slot.is_some() {
        connection.execute(
            "UPDATE job_group_members SET slot_run=?1 WHERE workload=?2",
            params![run.to_string(), workload.to_string()],
        )?;
    } else {
        let order = next_order(connection)?;
        connection.execute(
            "UPDATE job_group_members SET queue_order=?1 WHERE workload=?2",
            params![order, workload.to_string()],
        )?;
    }
    Ok(())
}

pub(super) fn admit_member_removal(
    connection: &Connection,
    workload: WorkloadId,
) -> Result<(), StoreError> {
    if membership(connection, workload)?.is_none() {
        return Ok(());
    }
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM requests WHERE kind='workload' AND
            json_extract(record,'$.workload')=?1",
        [workload.to_string()],
        |row| row.get(0),
    )?;
    if count >= job_group::MAX_MEMBER_REQUESTS as i64 {
        return Err(StoreError::Busy(
            "group member receipt history is full; replay the original removal request",
        ));
    }
    Ok(())
}

fn ordinal(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value)
        .map_err(|_| StoreError::Conflict("invalid persisted group queue ordinal".into()))
}

fn next_order(connection: &Connection) -> Result<i64, StoreError> {
    let last: i64 = connection.query_row(
        "SELECT COALESCE(MAX(queue_order),0) FROM job_group_members",
        [],
        |row| row.get(0),
    )?;
    last.checked_add(1)
        .ok_or_else(|| StoreError::Conflict("job-group queue order exhausted".into()))
}

impl ControllerStore {
    /// Resolve accepted submission identity before mutable live preflight.
    pub(crate) fn group_submission(
        &self,
        target: &str,
        id: RequestId,
        spec: &Spec,
    ) -> Result<Option<Workload>, StoreError> {
        submission(&self.connection, target, id, spec)
    }
    /// Give waiting admitted jobs priority over new group reservations.
    pub(crate) fn dispatch_workloads(&self) -> Result<Vec<Workload>, StoreError> {
        let mut query = self.connection.prepare(
            "SELECT w.record FROM workloads w LEFT JOIN job_group_members m ON
            m.workload=w.id WHERE w.name IS NOT NULL ORDER BY CASE WHEN m.workload
            IS NULL THEN 0 WHEN m.slot_order IS NOT NULL THEN 1 ELSE 2
            END,m.slot_order,w.rowid",
        )?;
        query
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|record| serde_json::from_str(&record?).map_err(StoreError::from))
            .collect()
    }
    /// Snapshot bounded group membership for execution observation.
    pub(crate) fn group_memberships(&self) -> Result<Vec<Membership>, StoreError> {
        members(&self.connection, None)
    }
    /// Whether a grouped launch owns its current run's durable reservation.
    pub(crate) fn group_launch_admitted(&self, workload: WorkloadId) -> Result<bool, StoreError> {
        admitted(&self.connection, workload)
    }
    /// Read a retained group by its current name or immutable identity.
    pub fn job_group(&self, target: &str) -> Result<Group, StoreError> {
        find(&self.connection, target)
    }

    /// List groups that still own their names, including cancellation and cleanup.
    pub fn job_groups(&self) -> Result<Vec<Group>, StoreError> {
        let mut query = self
            .connection
            .prepare("SELECT record FROM job_groups WHERE name IS NOT NULL ORDER BY rowid")?;
        query
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|record| serde_json::from_str(&record?).map_err(StoreError::from))
            .collect()
    }

    /// Atomically accept immutable configuration and its replay receipt.
    pub fn create_job_group(
        &mut self,
        id: RequestId,
        spec: job_group::Spec,
    ) -> Result<Group, StoreError> {
        spec.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = request(&tx, id)? {
            return match old {
                Request::Create {
                    spec: accepted,
                    group,
                } if accepted == spec => find(&tx, &group.to_string()),
                _ => Err(StoreError::Conflict(
                    "group request ID already used with different input".into(),
                )),
            };
        }
        let count: i64 = tx.query_row("SELECT COUNT(*) FROM job_groups", [], |row| row.get(0))?;
        if count >= job_group::MAX_GROUPS as i64 {
            return Err(StoreError::Busy("retained job-group history is full"));
        }
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM job_groups WHERE name=?1)",
            [&spec.name],
            |row| row.get(0),
        )?;
        if exists {
            return Err(StoreError::Conflict(
                "job-group name is already in use".into(),
            ));
        }
        let group = Group {
            id: JobGroupId::new(),
            spec: spec.clone(),
            state: State::Active,
            last_dispatch: 0,
        };
        tx.execute(
            "INSERT INTO job_groups(id,name,record) VALUES(?1,?2,?3)",
            params![
                group.id.to_string(),
                group.spec.name,
                serde_json::to_string(&group)?
            ],
        )?;
        receipt(
            &tx,
            id,
            &Request::Create {
                spec,
                group: group.id,
            },
        )?;
        tx.commit()?;
        Ok(group)
    }

    #[cfg(test)]
    pub(crate) fn submit_group_job(
        &mut self,
        target: &str,
        id: RequestId,
        spec: Spec,
    ) -> Result<Workload, StoreError> {
        self.submit_group_job_with_source(target, id, spec, None)
    }

    /// Create a fresh ordinary job and immutable membership in the same transaction,
    /// pinning a preflighted template before the member waits for its group slot.
    pub(crate) fn submit_group_job_with_source(
        &mut self,
        target: &str,
        id: RequestId,
        spec: Spec,
        source: Option<RunSource>,
    ) -> Result<Workload, StoreError> {
        spec.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        if spec.kind != Kind::Job {
            return Err(StoreError::Conflict(
                "job groups accept finite jobs only".into(),
            ));
        }
        if serde_json::to_vec(&spec)?.len() > 64 * 1024 {
            return Err(StoreError::Conflict(
                "group job definition exceeds 64 KiB".into(),
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(workload) = submission(&tx, target, id, &spec)? {
            return Ok(workload);
        }
        let group = find(&tx, target)?;
        if group.state != State::Active {
            return Err(StoreError::Conflict(
                "job group no longer accepts submissions".into(),
            ));
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM job_group_members WHERE group_id=?1",
            [group.id.to_string()],
            |row| row.get(0),
        )?;
        if count >= job_group::MAX_MEMBERS as i64 {
            return Err(StoreError::Busy("retained job-group membership is full"));
        }
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM workloads WHERE name=?1)",
            [&spec.name],
            |row| row.get(0),
        )?;
        if exists {
            return Err(StoreError::Conflict(
                "group submission requires a new job name".into(),
            ));
        }
        if workloads::request(&tx, id)?.is_some() {
            return Err(StoreError::Conflict(
                "submission ID already belongs to an ordinary workload request".into(),
            ));
        }
        let workload = workloads::deploy_with_source(&tx, id, spec.clone(), source.as_ref())?;
        let order = next_order(&tx)?;
        tx.execute("INSERT INTO
            job_group_members(workload,group_id,submission,queue_order,cancel_request,remove_request)
            VALUES(?1,?2,?3,?4,?5,?6)",params![workload.id.to_string(),group.id.to_string(),id.to_string(),order,RequestId::internal().to_string(),RequestId::internal().to_string()])?;
        receipt(
            &tx,
            id,
            &Request::Submit {
                target: target.into(),
                group: group.id,
                spec: Box::new(spec),
                workload: workload.id,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }
}

#[cfg(test)]
mod tests;
