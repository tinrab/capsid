use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    JobGroupId, RequestId, Valid,
    job::group::{self, Group, State},
    project::Limit,
    time::UnixMillis,
    workload::{Kind, Spec, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    ControllerStore,
    controller::{
        events,
        job_groups::{INSERT_MEMBER, Request, find, insert_receipt, next_order},
        projects::quota,
        workloads::{self, Owner},
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const JOB_GROUP_NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM job_groups WHERE name = ?1 AND project = ?2)";

const INSERT_JOB_GROUP: &str = "
    INSERT INTO job_groups (id, name, record, project)
    VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))";

// A removed member's place is free at once, though the reaper keeps its row
// for the retention.
const UNFINISHED: &str = "
    SELECT COUNT(*) FROM job_group_members m
    JOIN workloads w ON w.id = m.workload
    JOIN job_runs r ON r.id = json_extract(w.record, '$.job')
    WHERE m.group_id = ?1 AND w.state <> 'removed' AND r.state <> 'finished'";

const KEPT: &str = "
    SELECT COUNT(*) FROM job_group_members m
    JOIN workloads w ON w.id = m.workload
    WHERE m.group_id = ?1 AND w.state <> 'removed'";

const WORKLOAD_NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM workloads WHERE name = ?1 AND project = ?2)";

const MAX_SUBMISSION_BYTES: usize = 64 * 1024;

fn submitted(
    connection: &Connection,
    scope: Scope,
    target: &Target<JobGroupId>,
    id: RequestId,
    spec: &Spec,
) -> Result<Option<Workload>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::JobGroup,
        id,
        |old: Request| match old {
            Request::Submit {
                target: accepted,
                group,
                spec: original,
                workload,
            } if target.matches(&group, &accepted) && *original == *spec => Some(workload),
            _ => None,
        },
    )?
    .map(|workload| workloads::find(connection, workload))
    .transpose()
}

impl ControllerStore {
    pub fn replay_job_group_submission(
        &self,
        target: impl Into<Target<JobGroupId>>,
        id: RequestId,
        spec: &Spec,
    ) -> Result<Option<Workload>> {
        let target = target.into();
        submitted(&self.connection, self.scope, &target, id, spec)
    }

    pub fn create_job_group(
        &mut self,
        id: RequestId,
        spec: Valid<group::Spec>,
        now: UnixMillis,
    ) -> Result<Group> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        if let Some(group) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::JobGroup,
            id,
            |old: Request| match old {
                Request::Create {
                    spec: accepted,
                    group,
                } if accepted == spec => Some(group),
                _ => None,
            },
        )? {
            return find(&tx, group);
        }

        quota::admit_record(&tx, self.home, project, Limit::JobGroups)?;
        if records::exists(&tx, JOB_GROUP_NAME_TAKEN, params![&spec.name, project])? {
            return Err(StoreError::conflict("job-group name is already in use"));
        }

        let group = Group {
            id: JobGroupId::new(),
            project,
            spec: spec.clone(),
            state: State::Active,
            last_dispatch: 0,
        };
        records::execute(
            &tx,
            INSERT_JOB_GROUP,
            params![group.id, group.spec.name, records::encode(&group)?],
        )?;
        events::record(&tx, None, &group, now)?;
        insert_receipt(
            &tx,
            self.scope,
            id,
            &Request::Create {
                spec,
                group: group.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(group)
    }

    pub fn submit_group_job(
        &mut self,
        target: impl Into<Target<JobGroupId>>,
        id: RequestId,
        spec: Valid<Spec>,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        if spec.template.kind != Kind::Job {
            return Err(StoreError::conflict("job groups accept finite jobs only"));
        }

        if serde_json::to_vec(&*spec)?.len() > MAX_SUBMISSION_BYTES {
            return Err(StoreError::invalid("group job definition exceeds 64 KiB"));
        }

        let by = self.requester();
        let tx = self.connection.write()?;
        if let Some(workload) = submitted(&tx, self.scope, &target, id, &spec)? {
            return Ok(workload);
        }

        let group = named::find_named::<Group>(&tx, self.scope, &target)?;
        if group.state != State::Active {
            return Err(StoreError::conflict(
                "job group no longer accepts submissions",
            ));
        }

        records::ensure_capacity(&tx, UNFINISHED, [group.id], group::MAX_UNFINISHED, || {
            StoreError::quota_exceeded(format!(
                "a job group holds at most {} unfinished jobs; submit more as they finish",
                group::MAX_UNFINISHED
            ))
        })?;
        records::ensure_capacity(&tx, KEPT, [group.id], group::MAX_MEMBERS, || {
            StoreError::quota_exceeded(format!(
                "a job group keeps at most {} jobs; remove finished ones, or use another group",
                group::MAX_MEMBERS
            ))
        })?;
        if records::exists(
            &tx,
            WORKLOAD_NAME_TAKEN,
            params![&spec.template.name, group.project],
        )? {
            return Err(StoreError::conflict(
                "group submission requires a new job name",
            ));
        }

        if receipts::get::<workloads::Request>(&tx, self.scope, RequestKind::Workload, id)?
            .is_some()
        {
            return Err(StoreError::conflict(
                "submission ID already belongs to an ordinary workload request",
            ));
        }

        let workload = workloads::deploy(
            &tx,
            &by,
            group.project,
            id,
            spec.clone(),
            Owner::JobGroup,
            wall,
        )?;
        let order = next_order(&tx)?;
        records::execute(
            &tx,
            INSERT_MEMBER,
            params![
                workload.id,
                group.id,
                id,
                order,
                RequestId::internal(),
                RequestId::internal()
            ],
        )?;
        insert_receipt(
            &tx,
            self.scope,
            id,
            &Request::Submit {
                target: target.to_string(),
                group: group.id,
                spec: Box::new(spec.into_inner()),
                workload: workload.id,
            },
            wall,
        )?;
        tx.commit()?;
        Ok(workload)
    }
}
