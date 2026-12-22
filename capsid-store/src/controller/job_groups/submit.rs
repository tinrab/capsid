use capsid_core::units::{KIB, bytes_usize};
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
        job_groups::{INSERT_JOB_GROUP_MEMBER, Request, find, insert, insert_receipt, next_order},
        projects::quota,
        workloads::{self, Owner},
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

// A removed member's place is free at once, though the reaper keeps its row
// for the retention.
const COUNT_UNFINISHED_MEMBERS: &str = "
    SELECT COUNT(*) FROM job_group_members m
    JOIN workloads w ON w.id = m.workload
    JOIN job_runs r ON r.id = json_extract(w.record, '$.job')
    WHERE m.group_id = ?1 AND w.state <> 'removed' AND r.state <> 'finished'";

const COUNT_KEPT_MEMBERS: &str = "
    SELECT COUNT(*) FROM job_group_members m
    JOIN workloads w ON w.id = m.workload
    WHERE m.group_id = ?1 AND w.state <> 'removed'";

const MAX_SUBMISSION_BYTES: usize = bytes_usize(64 * KIB);

fn replayed_submission(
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
        replayed_submission(&self.connection, self.scope, &target, id, spec)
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

        named::ensure_free::<Group>(&tx, project, spec.name.as_str())?;
        quota::admit_record(&tx, self.home, project, Limit::JobGroups)?;

        let group = Group {
            id: JobGroupId::new(),
            project,
            spec: spec.clone(),
            state: State::Active,
            last_dispatch: 0,
        };
        insert(&tx, &group, now)?;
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
        now: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        if spec.template.kind != Kind::Job {
            return Err(StoreError::conflict("job groups accept finite jobs only"));
        }

        if serde_json::to_vec(&*spec)?.len() > MAX_SUBMISSION_BYTES {
            return Err(StoreError::invalid(format!(
                "a group's job definition has at most {MAX_SUBMISSION_BYTES} bytes"
            )));
        }

        let by = self.requester();
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_submission(&tx, self.scope, &target, id, &spec)? {
            return Ok(workload);
        }

        let group = named::find_named::<Group>(&tx, self.scope, &target)?;
        if group.state != State::Active {
            return Err(StoreError::conflict(
                "job group no longer accepts submissions",
            ));
        }

        named::ensure_free::<Workload>(&tx, group.project, spec.template.name.as_str())?;
        records::ensure_capacity(
            &tx,
            COUNT_UNFINISHED_MEMBERS,
            [group.id],
            group::MAX_UNFINISHED,
            || {
                StoreError::quota_exceeded(format!(
                    "a job group holds at most {} unfinished jobs; submit more as they finish",
                    group::MAX_UNFINISHED
                ))
            },
        )?;
        records::ensure_capacity(
            &tx,
            COUNT_KEPT_MEMBERS,
            [group.id],
            group::MAX_MEMBERS,
            || {
                StoreError::quota_exceeded(format!(
                    "a job group keeps at most {} jobs; remove finished ones, or use another group",
                    group::MAX_MEMBERS
                ))
            },
        )?;
        if receipts::exists(&tx, self.scope, RequestKind::Workload, id)? {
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
            now,
        )?;
        let order = next_order(&tx)?;
        records::execute(
            &tx,
            INSERT_JOB_GROUP_MEMBER,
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
            now,
        )?;
        tx.commit()?;
        Ok(workload)
    }
}
