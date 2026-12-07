use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    JobGroupId, RequestId, Valid,
    job::group::{self, Group, State},
    project::Limit,
    run::RunSource,
    time::UnixMillis,
    workload::{Kind, Spec, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    ControllerStore,
    controller::{
        events,
        job_groups::{INSERT_MEMBER, Request, find, find_by_id, insert_receipt, next_order},
        projects::quota,
        workloads,
    },
    receipts::{self, RequestKind},
    scope::Scope,
};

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
    .map(|workload| workloads::find_by_id(connection, workload))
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

    pub fn create_job_group(&mut self, id: RequestId, spec: Valid<group::Spec>) -> Result<Group> {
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
            return find_by_id(&tx, group);
        }

        quota::admit_record(&tx, self.home, project, Limit::JobGroups)?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM job_groups WHERE name = ?1 AND project = ?2)",
            params![&spec.name, project],
        )? {
            return Err(StoreError::conflict("job-group name is already in use"));
        }

        let group = Group {
            id: JobGroupId::new(),
            project,
            spec: spec.clone(),
            state: State::Active,
            last_dispatch: 0,
        };
        tx.execute(
            "INSERT INTO job_groups (id, name, record, project)
             VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))",
            params![group.id, group.spec.name, records::encode(&group)?],
        )?;
        events::job_group(&tx, None, &group, UnixMillis::now())?;
        insert_receipt(
            &tx,
            self.scope,
            id,
            &Request::Create {
                spec,
                group: group.id,
            },
        )?;
        tx.commit()?;
        Ok(group)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn submit_group_job(
        &mut self,
        target: impl Into<Target<JobGroupId>>,
        id: RequestId,
        spec: Valid<Spec>,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        self.submit_group_job_with_source(&target, id, spec, None, wall)
    }

    pub fn submit_group_job_with_source(
        &mut self,
        target: impl Into<Target<JobGroupId>>,
        id: RequestId,
        spec: Valid<Spec>,
        source: Option<RunSource>,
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

        let group = find(&tx, self.scope, &target)?;
        if group.state != State::Active {
            return Err(StoreError::conflict(
                "job group no longer accepts submissions",
            ));
        }

        // A removed member's place is free at once, though the reaper keeps
        // its row for the retention.
        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM job_group_members m
            JOIN workloads w ON w.id = m.workload
            WHERE m.group_id = ?1 AND w.state <> 'removed'",
            [group.id],
            group::MAX_MEMBERS as u64,
            StoreError::quota_exceeded("retained job-group membership is full"),
        )?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM workloads WHERE name = ?1 AND project = ?2)",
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

        let workload = workloads::deploy_with_source(
            &tx,
            &by,
            group.project,
            id,
            spec.clone(),
            source.as_ref(),
            wall,
        )?;
        let order = next_order(&tx)?;
        tx.execute(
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
        )?;
        tx.commit()?;
        Ok(workload)
    }
}
