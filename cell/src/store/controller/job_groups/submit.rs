use cell_model::{
    JobGroupId, RequestId,
    workload::{Kind, Spec, Workload},
};
use rusqlite::{Connection, params};

use super::{
    INSERT_MEMBER, Request, find, find_by_id, insert_receipt, next_order, receipts, records,
    workloads,
};
use crate::{
    job::group::{self, Group, State},
    runs::RunSource,
    store::{ControllerStore, StoreError, receipts::RequestKind},
};

const MAX_SUBMISSION_BYTES: usize = 64 * 1024;

fn submitted(
    connection: &Connection,
    target: &str,
    id: RequestId,
    spec: &Spec,
) -> Result<Option<Workload>, StoreError> {
    match receipts::get::<Request>(connection, RequestKind::JobGroup, id)? {
        Some(Request::Submit {
            target: accepted,
            group,
            spec: original,
            workload,
        }) if (target == accepted || target == group.to_string()) && *original == *spec => {
            Ok(Some(workloads::find_by_id(connection, workload)?))
        }
        Some(_) => Err(StoreError::Conflict(
            "group request ID already used with different input".into(),
        )),
        None => Ok(None),
    }
}

impl ControllerStore {
    pub(crate) fn replay_job_group_submission(
        &self,
        target: &str,
        id: RequestId,
        spec: &Spec,
    ) -> Result<Option<Workload>, StoreError> {
        submitted(&self.connection, target, id, spec)
    }

    pub fn create_job_group(
        &mut self,
        id: RequestId,
        spec: group::Spec,
    ) -> Result<Group, StoreError> {
        spec.validate()?;
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Request>(&tx, RequestKind::JobGroup, id)? {
            return match old {
                Request::Create {
                    spec: accepted,
                    group,
                } if accepted == spec => find_by_id(&tx, group),
                _ => Err(StoreError::Conflict(
                    "group request ID already used with different input".into(),
                )),
            };
        }

        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM job_groups",
            [],
            group::MAX_GROUPS as u64,
            StoreError::Busy("retained job-group history is full"),
        )?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM job_groups WHERE name = ?1)",
            [&spec.name],
        )? {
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
            "INSERT INTO job_groups (id, name, record) VALUES (?1, ?2, ?3)",
            params![group.id, group.spec.name, records::encode(&group)?],
        )?;
        insert_receipt(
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

    pub(crate) fn submit_group_job_with_source(
        &mut self,
        target: &str,
        id: RequestId,
        spec: Spec,
        source: Option<RunSource>,
    ) -> Result<Workload, StoreError> {
        spec.validate()?;
        if spec.template.kind != Kind::Job {
            return Err(StoreError::Conflict(
                "job groups accept finite jobs only".into(),
            ));
        }

        if serde_json::to_vec(&spec)?.len() > MAX_SUBMISSION_BYTES {
            return Err(StoreError::Conflict(
                "group job definition exceeds 64 KiB".into(),
            ));
        }

        let tx = self.connection.write()?;
        if let Some(workload) = submitted(&tx, target, id, &spec)? {
            return Ok(workload);
        }

        let group = find(&tx, target)?;
        if group.state != State::Active {
            return Err(StoreError::Conflict(
                "job group no longer accepts submissions".into(),
            ));
        }

        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM job_group_members WHERE group_id = ?1",
            [group.id],
            group::MAX_MEMBERS as u64,
            StoreError::Busy("retained job-group membership is full"),
        )?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM workloads WHERE name = ?1)",
            [&spec.template.name],
        )? {
            return Err(StoreError::Conflict(
                "group submission requires a new job name".into(),
            ));
        }

        if receipts::get::<workloads::Request>(&tx, RequestKind::Workload, id)?.is_some() {
            return Err(StoreError::Conflict(
                "submission ID already belongs to an ordinary workload request".into(),
            ));
        }

        let workload = workloads::deploy_with_source(&tx, id, spec.clone(), source.as_ref())?;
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
