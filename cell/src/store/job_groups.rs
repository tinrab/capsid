//! Group membership and slot ownership share ordinary job transactions.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::domain::{JobGroupId, JobRunId, RequestId, WorkloadId};
use crate::job_group::{self, Group, State};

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
         CREATE INDEX IF NOT EXISTS job_group_queue ON job_group_members(group_id,queue_order);
         CREATE TABLE IF NOT EXISTS job_group_requests (
            request TEXT PRIMARY KEY, record TEXT NOT NULL
         );",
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
        spec: Box<crate::workload::Spec>,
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
            "SELECT record FROM job_group_requests WHERE request=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn receipt(connection: &Connection, id: RequestId, value: &Request) -> Result<(), StoreError> {
    let count: i64 =
        connection.query_row("SELECT COUNT(*) FROM job_group_requests", [], |row| {
            row.get(0)
        })?;
    // Preserve room for each group's first cancellation and removal. The
    // caller changes group intent in this same transaction before writing its
    // receipt, so those operations consume their reserved room. Repeated new
    // mutation IDs cannot spend another group's cleanup budget.
    let reserved_receipts: i64 = connection.query_row(
        "SELECT COALESCE(SUM(CASE json_extract(record,'$.state') WHEN 'active' THEN 2 WHEN 'cancelling' THEN 1 WHEN 'cancelled' THEN 1 ELSE 0 END),0) FROM job_groups",
        [], |row| row.get(0),
    )?;
    if count >= job_group::MAX_REQUESTS as i64 - reserved_receipts {
        return Err(StoreError::Busy("job-group receipt history is full"));
    }
    connection.execute(
        "INSERT INTO job_group_requests(request,record) VALUES(?1,?2)",
        params![id.to_string(), serde_json::to_string(value)?],
    )?;
    Ok(())
}

fn submission(
    connection: &Connection,
    target: &str,
    id: RequestId,
    spec: &crate::workload::Spec,
) -> Result<Option<crate::workload::Workload>, StoreError> {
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
    let mut query=connection.prepare(&format!("SELECT group_id,workload,submission,queue_order,slot_run,slot_order,cancel_request,remove_request FROM job_group_members {filter} ORDER BY queue_order"))?;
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
    let group:Option<String>=connection.query_row("SELECT m.group_id FROM job_group_members m JOIN workload_launches l ON l.workload=m.workload WHERE l.request=?1",[request.to_string()],|row|row.get(0)).optional()?;
    group
        .map(|group| {
            group
                .parse()
                .map_err(|error| StoreError::Conflict(format!("invalid group identity: {error}")))
        })
        .transpose()
}

pub(crate) fn dormant(
    connection: &Connection,
    instance: &crate::domain::Instance,
) -> Result<bool, StoreError> {
    let Some(group) = instance.job_group else {
        return Ok(false);
    };
    if !matches!(
        instance.observed,
        crate::domain::ObservedState::Stopped { .. }
            | crate::domain::ObservedState::Failed { .. }
            | crate::domain::ObservedState::Removed
    ) {
        return Ok(false);
    }
    let released = connection.query_row("SELECT EXISTS(SELECT 1 FROM job_group_members m JOIN workload_launches l ON l.workload=m.workload JOIN instances i ON i.creation_request=l.request WHERE i.id=?1 AND m.group_id=?2 AND m.slot_run IS NULL)",params![instance.id.to_string(),group.to_string()],|row|row.get(0))?;
    if released {
        return Ok(true);
    }
    // A group slot is not a worker reservation. A queued retry must reacquire
    // compute atomically at start, without charging its terminated predecessor.
    let retrying: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM job_group_members m JOIN workloads w ON w.id=m.workload JOIN job_runs j ON j.id=json_extract(w.record,'$.job') JOIN workload_launches l ON l.workload=w.id JOIN instances i ON i.creation_request=l.request WHERE i.id=?1 AND m.group_id=?2 AND json_extract(j.record,'$.state.kind')='retrying')",params![instance.id.to_string(),group.to_string()],|row|row.get(0))?;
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
        "SELECT COUNT(*) FROM workload_requests WHERE json_extract(record,'$.workload')=?1",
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
        spec: &crate::workload::Spec,
    ) -> Result<Option<crate::workload::Workload>, StoreError> {
        submission(&self.connection, target, id, spec)
    }
    /// Give waiting admitted jobs priority over new group reservations.
    pub(crate) fn dispatch_workloads(&self) -> Result<Vec<crate::workload::Workload>, StoreError> {
        let mut query=self.connection.prepare("SELECT w.record FROM workloads w LEFT JOIN job_group_members m ON m.workload=w.id WHERE w.name IS NOT NULL ORDER BY CASE WHEN m.workload IS NULL THEN 0 WHEN m.slot_order IS NOT NULL THEN 1 ELSE 2 END,m.slot_order,w.rowid")?;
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

    /// Create a fresh ordinary job and immutable membership in the same transaction.
    pub fn submit_group_job(
        &mut self,
        target: &str,
        id: RequestId,
        spec: crate::workload::Spec,
    ) -> Result<crate::workload::Workload, StoreError> {
        self.submit_group_job_with_source(target, id, spec, None)
    }

    /// Pin a preflighted template before the member waits for its group slot.
    pub(crate) fn submit_group_job_with_source(
        &mut self,
        target: &str,
        id: RequestId,
        spec: crate::workload::Spec,
        source: Option<crate::domain::RunSource>,
    ) -> Result<crate::workload::Workload, StoreError> {
        spec.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        if spec.kind != crate::workload::Kind::Job {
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
        tx.execute("INSERT INTO job_group_members(workload,group_id,submission,queue_order,cancel_request,remove_request) VALUES(?1,?2,?3,?4,?5,?6)",params![workload.id.to_string(),group.id.to_string(),id.to_string(),order,RequestId::internal().to_string(),RequestId::internal().to_string()])?;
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
mod tests {
    use super::*;

    type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn spec(name: &str) -> Result<job_group::Spec> {
        Ok(job_group::Spec {
            name: name.into(),
            concurrency: 4.try_into()?,
        })
    }

    fn job(name: &str) -> Result<crate::workload::Spec> {
        Ok(serde_json::from_value(
            serde_json::json!({"name":name,"kind":"job","image":"local","egress":"none"}),
        )?)
    }

    fn observations(store: &ControllerStore, terminated: bool) -> Result<Vec<Observation>> {
        store
            .group_memberships()?
            .into_iter()
            .map(|member| {
                let workload = store.workload(&member.workload.to_string())?;
                let run =
                    store.job_run(&workload.id.to_string(), workload.job.ok_or("missing run")?)?;
                let instance = store
                    .creation(workload.job_replica().ok_or("missing replica")?.run_request)?
                    .map(|creation| creation.instance);
                Ok(Observation {
                    member,
                    run,
                    instance,
                    terminated,
                })
            })
            .collect()
    }

    fn submit(store: &mut ControllerStore, group: &Group, count: usize) -> Result {
        for index in 0..count {
            store.submit_group_job(
                &group.id.to_string(),
                RequestId::new(),
                job(&format!("{}-{index}", group.spec.name))?,
            )?;
        }
        Ok(())
    }

    #[test]
    fn test_per_group_limits_and_stale_dispatch_snapshots_preserve_one_owner() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let mut first = spec("first")?;
        first.concurrency = 2.try_into()?;
        let first = store.create_job_group(RequestId::new(), first)?;
        let mut second = spec("second")?;
        second.concurrency = 3.try_into()?;
        let second = store.create_job_group(RequestId::new(), second)?;
        submit(&mut store, &first, 8)?;
        submit(&mut store, &second, 8)?;
        let snapshot = observations(&store, true)?;
        let now = crate::host::boot_time()?;
        store.reconcile_job_groups(&snapshot, &now)?;
        store.reconcile_job_groups(&snapshot, &now)?;
        assert_eq!(store.inspect_job_group("first")?.occupied, 2);
        assert_eq!(store.inspect_job_group("second")?.occupied, 3);
        for group in [first, second] {
            let members = members(&store.connection, Some(group.id))?;
            for (index, member) in members.iter().enumerate() {
                assert_eq!(
                    member.slot.is_some(),
                    index < usize::from(group.spec.concurrency.get())
                );
                assert_eq!(
                    store.group_launch_admitted(member.workload)?,
                    member.slot.is_some()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_dispatch_is_bounded_and_round_robin_across_groups() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        for name in ["first", "second"] {
            let mut configuration = spec(name)?;
            configuration.concurrency = 16.try_into()?;
            let group = store.create_job_group(RequestId::new(), configuration)?;
            submit(&mut store, &group, 8)?;
        }
        store.reconcile_job_groups(&observations(&store, true)?, &crate::host::boot_time()?)?;
        assert_eq!(store.inspect_job_group("first")?.occupied, 4);
        assert_eq!(store.inspect_job_group("second")?.occupied, 4);
        Ok(())
    }

    #[test]
    fn test_release_requires_fresh_termination_evidence() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
        submit(&mut store, &group, 6)?;
        let now = crate::host::boot_time()?;
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        let stale = observations(&store, true)?;
        let first = &stale[0];
        let mut finished = first.run.clone();
        finished.state = crate::job::State::Finished {
            result: crate::job::Outcome::Failed {
                code: None,
                attempt: None,
                reason: "image acquisition failed before VM creation".into(),
            },
        };
        assert!(store.observe_job(&first.run, &finished)?);
        store.reconcile_job_groups(&stale, &now)?;
        assert!(
            membership(&store.connection, first.member.workload)?
                .ok_or("missing member")?
                .slot
                .is_some()
        );
        store.reconcile_job_groups(&observations(&store, false)?, &now)?;
        assert!(
            membership(&store.connection, first.member.workload)?
                .ok_or("missing member")?
                .slot
                .is_some()
        );
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        assert!(
            membership(&store.connection, first.member.workload)?
                .ok_or("missing member")?
                .slot
                .is_none()
        );
        assert_eq!(store.inspect_job_group("batch")?.occupied, 4);
        assert!(
            membership(&store.connection, stale[4].member.workload)?
                .ok_or("missing member")?
                .slot
                .is_some()
        );
        store.reconcile_job_groups(&stale, &now)?;
        assert_eq!(store.inspect_job_group("batch")?.occupied, 4);
        Ok(())
    }

    #[test]
    fn test_queued_cancel_converges_and_old_receipts_cannot_target_a_reused_name() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
        submit(&mut store, &group, 6)?;
        let now = crate::host::boot_time()?;
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        assert!(store.remove_job_group("batch", RequestId::new()).is_err());
        let cancel = RequestId::new();
        store.cancel_job_group("batch", cancel)?;
        assert!(
            store
                .submit_group_job("batch", RequestId::new(), job("late")?)
                .is_err()
        );
        for member in store.inspect_job_group("batch")?.members {
            assert!(member.instance.is_none());
            assert!(matches!(
                member.run.state,
                crate::job::State::Finished {
                    result: crate::job::Outcome::Cancelled { attempt: None }
                }
            ));
            assert!(!store.group_launch_admitted(member.workload)?);
        }
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        assert_eq!(store.job_group("batch")?.state, State::Cancelled);
        let remove = RequestId::new();
        store.remove_job_group("batch", remove)?;
        for member in members(&store.connection, Some(group.id))? {
            let workload = store.remove_workload(&member.workload.to_string(), member.remove)?;
            let replica = workload.job_replica().ok_or("missing replica")?;
            store.observe_replica(
                workload.id,
                replica.id,
                &replica.state,
                crate::workload::State::Removed,
            )?;
            store.finish_workload_removal(workload.id)?;
        }
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        let replacement = store.create_job_group(RequestId::new(), spec("batch")?)?;
        assert_ne!(replacement.id, group.id);
        assert_eq!(store.cancel_job_group("batch", cancel)?.id, group.id);
        assert_eq!(store.remove_job_group("batch", remove)?.id, group.id);
        assert_eq!(store.job_group("batch")?, replacement);
        Ok(())
    }

    #[test]
    fn test_replay_and_reopen_keep_membership_and_launch_denied_without_a_slot() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let create = RequestId::new();
        let group = store.create_job_group(create, spec("batch")?)?;
        assert_eq!(store.create_job_group(create, spec("batch")?)?, group);
        assert!(store.create_job_group(create, spec("different")?).is_err());
        let submit = RequestId::new();
        let workload = store.submit_group_job("batch", submit, job("member")?)?;
        assert_eq!(
            store.submit_group_job("batch", submit, job("member")?)?,
            workload
        );
        assert!(
            store
                .submit_group_job("batch", submit, job("different")?)
                .is_err()
        );
        let launch = workload
            .job_replica()
            .ok_or("missing member replica")?
            .run_request;
        assert!(!workloads::launch_allowed(&store.connection, launch)?);
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.create_job_group(create, spec("batch")?)?, group);
        assert_eq!(
            store.submit_group_job(&group.id.to_string(), submit, job("member")?)?,
            workload
        );
        let membership = membership(&store.connection, workload.id)?.ok_or("missing membership")?;
        assert_eq!(membership.group, group.id);
        assert_eq!(membership.submission, submit);
        assert_eq!(membership.slot, None);
        assert_eq!(store.workloads()?.len(), 1);
        assert!(!workloads::launch_allowed(&store.connection, launch)?);
        Ok(())
    }

    #[test]
    fn test_full_receipt_history_preserves_cancellation_removal_and_original_replays() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        store.create_job_group(RequestId::new(), spec("batch")?)?;
        store.submit_group_job("batch", RequestId::new(), job("member")?)?;
        let now = crate::host::boot_time()?;
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        let retired = store.create_job_group(RequestId::new(), spec("retired")?)?;
        store.remove_job_group("retired", RequestId::new())?;
        store.reconcile_job_groups(&[], &now)?;
        assert_eq!(
            store.job_group(&retired.id.to_string())?.state,
            State::Removed
        );
        let tx = store
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count: i64 = tx.query_row("SELECT COUNT(*) FROM job_group_requests", [], |row| {
            row.get(0)
        })?;
        for _ in count..job_group::MAX_REQUESTS as i64 - 2 {
            receipt(
                &tx,
                RequestId::new(),
                &Request::Remove {
                    target: retired.id.to_string(),
                    group: retired.id,
                },
            )?;
        }
        tx.commit()?;
        let rejected = RequestId::new();
        assert!(
            store
                .submit_group_job("batch", rejected, job("excess")?)
                .is_err()
        );
        assert!(request(&store.connection, rejected)?.is_none());
        assert!(
            store
                .create_job_group(RequestId::new(), spec("excess")?)
                .is_err()
        );
        assert_eq!(store.workloads()?.len(), 1);
        assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
        let cancel = RequestId::new();
        store.cancel_job_group("batch", cancel)?;
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        assert_eq!(store.job_group("batch")?.state, State::Cancelled);
        assert!(store.cancel_job_group("batch", RequestId::new()).is_err());
        let remove = RequestId::new();
        let group = store.remove_job_group("batch", remove)?;
        for member in members(&store.connection, Some(group.id))? {
            let workload = store.remove_workload(&member.workload.to_string(), member.remove)?;
            let replica = workload.job_replica().ok_or("missing replica")?;
            store.observe_replica(
                workload.id,
                replica.id,
                &replica.state,
                crate::workload::State::Removed,
            )?;
            store.finish_workload_removal(workload.id)?;
        }
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        assert_eq!(
            store.job_group(&group.id.to_string())?.state,
            State::Removed
        );
        assert_eq!(store.cancel_job_group("batch", cancel)?.id, group.id);
        assert_eq!(store.remove_job_group("batch", remove)?.id, group.id);
        let count: i64 =
            store
                .connection
                .query_row("SELECT COUNT(*) FROM job_group_requests", [], |row| {
                    row.get(0)
                })?;
        assert_eq!(count, job_group::MAX_REQUESTS as i64);
        Ok(())
    }

    #[test]
    fn test_member_reapply_and_removal_receipts_cannot_grow_without_bound() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
        let original = RequestId::new();
        let workload = store.submit_group_job("batch", original, job("member")?)?;
        assert_eq!(store.deploy_workload(original, job("member")?)?, workload);
        let refused = RequestId::new();
        assert!(store.deploy_workload(refused, job("member")?).is_err());
        assert!(workloads::request(&store.connection, refused)?.is_none());
        let first = RequestId::new();
        store.remove_workload(&workload.id.to_string(), first)?;
        for _ in 2..job_group::MAX_MEMBER_REQUESTS {
            store.remove_workload(&workload.id.to_string(), RequestId::new())?;
        }
        assert!(
            store
                .remove_workload(&workload.id.to_string(), RequestId::new())
                .is_err()
        );
        let deleting = store.remove_workload(&workload.id.to_string(), first)?;
        let replica = deleting.job_replica().ok_or("missing replica")?;
        store.observe_replica(
            deleting.id,
            replica.id,
            &replica.state,
            crate::workload::State::Removed,
        )?;
        store.finish_workload_removal(deleting.id)?;
        store.remove_job_group("batch", RequestId::new())?;
        store.reconcile_job_groups(&observations(&store, true)?, &crate::host::boot_time()?)?;
        assert_eq!(
            store.job_group(&group.id.to_string())?.state,
            State::Removed
        );
        let count: i64 = store.connection.query_row(
            "SELECT COUNT(*) FROM workload_requests WHERE json_extract(record,'$.workload')=?1",
            [workload.id.to_string()],
            |row| row.get(0),
        )?;
        assert_eq!(count, job_group::MAX_MEMBER_REQUESTS as i64);
        Ok(())
    }

    #[test]
    fn test_member_limit_rejects_new_work_atomically_but_keeps_replay_available() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        store.create_job_group(RequestId::new(), spec("batch")?)?;
        let first = RequestId::new();
        let original = store.submit_group_job("batch", first, job("first")?)?;
        for index in 1..job_group::MAX_MEMBERS {
            store.submit_group_job("batch", RequestId::new(), job(&format!("member-{index}"))?)?;
        }
        let excess = RequestId::new();
        assert!(
            store
                .submit_group_job("batch", excess, job("excess")?)
                .is_err()
        );
        assert!(request(&store.connection, excess)?.is_none());
        assert_eq!(store.workloads()?.len(), job_group::MAX_MEMBERS);
        assert_eq!(
            store.inspect_job_group("batch")?.members.len(),
            job_group::MAX_MEMBERS
        );
        assert_eq!(
            store.submit_group_job("batch", first, job("first")?)?,
            original
        );
        assert!(store.list()?.is_empty());
        Ok(())
    }

    #[test]
    fn test_cancelling_a_reserved_member_rejects_delayed_creation() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        store.create_job_group(RequestId::new(), spec("batch")?)?;
        let workload = store.submit_group_job("batch", RequestId::new(), job("member")?)?;
        let now = crate::host::boot_time()?;
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        let delayed = observations(&store, true)?;
        assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
        let revision = store.workload_revision(workload.revision)?;
        let run = revision.spec.run(revision.id);
        let launch = workload.job_replica().ok_or("missing replica")?.run_request;
        store.cancel_job_group("batch", RequestId::new())?;
        let resolved = serde_json::from_value(
            serde_json::json!({"name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
        )?;
        assert!(
            store
                .create_run(
                    launch,
                    crate::domain::NamedCreation {
                        run,
                        manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
                    },
                    resolved
                )
                .is_err()
        );
        assert!(store.list()?.is_empty());
        store.reconcile_job_groups(&delayed, &now)?;
        assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
        store.reconcile_job_groups(&observations(&store, true)?, &now)?;
        assert_eq!(
            store.inspect_job_group("batch")?.group.state,
            State::Cancelled
        );
        assert_eq!(store.inspect_job_group("batch")?.occupied, 0);
        Ok(())
    }

    #[test]
    fn test_concurrent_clients_accept_one_member_for_the_same_submission() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        store.create_job_group(RequestId::new(), spec("batch")?)?;
        drop(store);
        let request = RequestId::new();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut clients = Vec::new();
        for _ in 0..2 {
            let path = path.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            clients.push(std::thread::spawn(move || {
                let mut store = ControllerStore::open(&path).map_err(|error| error.to_string())?;
                barrier.wait();
                let input = job("member").map_err(|error| error.to_string())?;
                store
                    .submit_group_job("batch", request, input)
                    .map_err(|error| error.to_string())
            }));
        }
        let mut accepted = Vec::new();
        for client in clients {
            accepted.push(client.join().map_err(|_| "submission thread panicked")??);
        }
        assert_eq!(accepted[0], accepted[1]);
        let store = ControllerStore::open(&path)?;
        assert_eq!(store.workloads()?.len(), 1);
        assert_eq!(store.inspect_job_group("batch")?.members.len(), 1);
        Ok(())
    }

    #[test]
    fn test_concurrent_cancellation_submission_and_dispatch_leave_no_launchable_member() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        store.create_job_group(RequestId::new(), spec("batch")?)?;
        store.submit_group_job("batch", RequestId::new(), job("first")?)?;
        drop(store);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let mut clients = Vec::new();
        for action in 0..3 {
            let path = path.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            clients.push(std::thread::spawn(move || {
                let mut store = ControllerStore::open(&path).map_err(|error| error.to_string())?;
                let snapshot = observations(&store, true).map_err(|error| error.to_string())?;
                barrier.wait();
                let result = match action {
                    0 => store
                        .cancel_job_group("batch", RequestId::new())
                        .map(|_| ()),
                    1 => match store.submit_group_job(
                        "batch",
                        RequestId::new(),
                        job("racing").map_err(|error| error.to_string())?,
                    ) {
                        Err(StoreError::Conflict(reason))
                            if reason == "job group no longer accepts submissions" =>
                        {
                            Ok(())
                        }
                        result => result.map(|_| ()),
                    },
                    _ => store.reconcile_job_groups(
                        &snapshot,
                        &crate::host::boot_time().map_err(|error| error.to_string())?,
                    ),
                };
                result.map_err(|error| error.to_string())
            }));
        }
        for client in clients {
            client
                .join()
                .map_err(|_| "group transaction thread panicked")??;
        }
        let mut store = ControllerStore::open(&path)?;
        assert!(matches!(
            store.job_group("batch")?.state,
            State::Cancelling | State::Cancelled
        ));
        for member in store.inspect_job_group("batch")?.members {
            assert!(member.instance.is_none());
            assert_eq!(member.run.attempts, 0);
            assert!(!store.group_launch_admitted(member.workload)?);
            assert!(matches!(
                member.run.state,
                crate::job::State::Finished {
                    result: crate::job::Outcome::Cancelled { attempt: None }
                }
            ));
        }
        store.reconcile_job_groups(&observations(&store, true)?, &crate::host::boot_time()?)?;
        let completed = store.inspect_job_group("batch")?;
        assert_eq!(completed.group.state, State::Cancelled);
        assert_eq!(completed.occupied, 0);
        assert!(store.list()?.is_empty());
        Ok(())
    }

    #[test]
    fn test_invalid_and_already_owned_jobs_leave_no_partial_membership_or_receipt() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
        let mut service = job("service")?;
        service.kind = crate::workload::Kind::Service;
        let id = RequestId::new();
        assert!(store.submit_group_job("batch", id, service).is_err());
        assert!(request(&store.connection, id)?.is_none());
        assert!(store.workloads()?.is_empty());
        let original = RequestId::new();
        let workload = store.deploy_workload(original, job("existing")?)?;
        assert!(
            store
                .submit_group_job("batch", id, job("existing")?)
                .is_err()
        );
        assert!(members(&store.connection, Some(group.id))?.is_empty());
        assert!(
            store
                .submit_group_job("batch", original, job("another")?)
                .is_err()
        );
        assert_eq!(store.workloads()?, vec![workload]);
        assert!(members(&store.connection, Some(group.id))?.is_empty());
        Ok(())
    }
}
