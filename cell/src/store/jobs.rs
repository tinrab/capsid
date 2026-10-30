//! Job run receipts and atomic retry ownership share the controller transaction.

use super::{ControllerStore, StoreError, workloads};
use crate::{
    domain::{
        DesiredState, InstanceId, JobRunId, ObservedState, Operation, OperationKind, RequestId,
    },
    job::{Outcome, RetryPlan, Run, State},
    placement::{self, Candidate},
    restart::{BootTime, Origin},
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

pub(super) fn read(connection: &Connection, id: JobRunId) -> Result<Run, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM job_runs WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Conflict(format!("job run not found: {id}")))?;
    Ok(serde_json::from_str(&record)?)
}
pub(super) fn save(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE job_runs SET record=?1 WHERE id=?2",
        params![serde_json::to_string(run)?, run.id.to_string()],
    )?;
    Ok(())
}
fn insert(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO job_runs(id,workload,record) VALUES(?1,?2,?3)",
        params![
            run.id.to_string(),
            run.workload.to_string(),
            serde_json::to_string(run)?
        ],
    )?;
    Ok(())
}
pub(super) fn insert_initial(
    connection: &Connection,
    workload: &Workload,
) -> Result<(), StoreError> {
    if let Some(id) = workload.job {
        insert(
            connection,
            &Run {
                unavailability: None,
                id,
                workload: workload.id,
                revision: workload.revision,
                attempts: 0,
                last_failure: None,
                state: State::Pending,
            },
        )?;
    }
    Ok(())
}
pub(super) fn removed(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    if let Some(id) = workload.job {
        let mut run = read(connection, id)?;
        if !matches!(run.state, State::Finished { .. } | State::Unknown { .. }) {
            let attempt = match &run.state {
                State::Preparing { attempt }
                | State::Watching { attempt, .. }
                | State::Stopping { attempt, .. } => Some(*attempt),
                State::Retrying { plan, .. } => Some(plan.attempt),
                _ => None,
            };
            run.state = State::Finished {
                result: Outcome::Cancelled { attempt },
            };
            save(connection, &run)?;
        }
    }
    Ok(())
}

/// Preserve an already observed result before removal overwrites instance state.
pub(super) fn deleting(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let mut run = read(connection, id)?;
    if matches!(run.state, State::Finished { .. } | State::Unknown { .. }) {
        return Ok(());
    }
    let instance: Option<String> = connection
        .query_row(
            "SELECT record FROM instances WHERE creation_request=?1",
            [workload
                .job_replica()
                .ok_or_else(|| StoreError::Conflict("finite job allocation is missing".into()))?
                .run_request
                .to_string()],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(instance) = instance {
        let instance: crate::domain::Instance = serde_json::from_str(&instance)?;
        if let ObservedState::Unknown { reason } = &instance.observed
            && matches!(run.state, State::Preparing { .. } | State::Watching { .. })
        {
            let started = if let State::Watching { started, .. } = &run.state {
                started.clone()
            } else {
                run.attempts = run
                    .attempts
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Conflict("job attempt counter exhausted".into()))?;
                crate::host::boot_time()?
            };
            run.state = State::Unknown {
                attempt: instance.attempt,
                reason: reason.clone(),
                started,
            };
        } else if !matches!(run.state, State::Stopping { .. } | State::Retrying { .. })
            && let Some(result) = crate::job::known(&instance)
        {
            run.attempts = run.attempts.max(1);
            run.state = State::Finished { result };
        } else {
            run.state = State::Stopping {
                attempt: instance.attempt,
                stop: RequestId::internal(),
                timed_out: false,
            };
        }
    } else {
        run.state = State::Finished {
            result: Outcome::Cancelled { attempt: None },
        };
    }
    save(connection, &run)
}

pub(super) fn instance_removing(
    connection: &Connection,
    instance: &crate::domain::Instance,
) -> Result<(), StoreError> {
    if let Some(workload) = workloads::owner(connection, instance.id)? {
        deleting(connection, &workload)?;
    }
    Ok(())
}

fn selected(tx: &Transaction<'_>, expected: &Run) -> Result<Option<Workload>, StoreError> {
    let workload = workloads::find(tx, &expected.workload.to_string())?;
    if workload.job != Some(expected.id)
        || matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        || read(tx, expected.id)? != *expected
    {
        return Ok(None);
    }
    Ok(Some(workload))
}

pub(super) fn needs_operator_stop(
    connection: &Connection,
    instance: &crate::domain::Instance,
) -> Result<bool, StoreError> {
    let operation: Operation = serde_json::from_str(&connection.query_row(
        "SELECT record FROM operations WHERE id=?1",
        [instance.operation.to_string()],
        |row| row.get::<_, String>(0),
    )?)?;
    if !operation.source.is_operator() {
        return Ok(true);
    }
    let Some(workload) = workloads::owner(connection, instance.id)? else {
        return Ok(false);
    };
    let Some(run) = workload.job else {
        return Ok(false);
    };
    Ok(
        matches!(read(connection, run)?.state, State::Retrying { plan, .. } if plan.accepted_operation == instance.operation),
    )
}

impl ControllerStore {
    /// Read a finite run by immutable identity, verifying its declaration owner.
    pub fn job_run(&self, target: &str, id: JobRunId) -> Result<Run, StoreError> {
        let workload = workloads::find(&self.connection, target)?;
        let run = read(&self.connection, id)?;
        if run.workload != workload.id {
            return Err(StoreError::Conflict(
                "job run belongs to another workload".into(),
            ));
        }
        Ok(run)
    }
    /// List retained operator-requested runs, including uncertainty and final results.
    pub fn job_runs(&self, target: &str) -> Result<Vec<Run>, StoreError> {
        let workload = workloads::find(&self.connection, target)?;
        if workload.job.is_none() {
            return Err(StoreError::Conflict(
                "workload is a service, not a finite job".into(),
            ));
        }
        let mut statement = self
            .connection
            .prepare("SELECT record FROM job_runs WHERE workload=?1 ORDER BY rowid")?;
        statement
            .query_map([workload.id.to_string()], |row| row.get::<_, String>(0))?
            .map(|record| serde_json::from_str(&record?).map_err(StoreError::from))
            .collect()
    }
    /// Resolve the original run of a deployment/retry response without rerunning it.
    pub(crate) fn job_submission(&self, id: RequestId) -> Result<Option<JobRunId>, StoreError> {
        Ok(match workloads::request(&self.connection, id)? {
            Some(workloads::Request::Deploy { job, .. }) => job,
            Some(workloads::Request::RetryJob { job, .. }) => Some(job),
            _ => None,
        })
    }
    /// Compare and save only the currently selected finite run.
    pub(crate) fn observe_job(&mut self, expected: &Run, next: &Run) -> Result<bool, StoreError> {
        if expected == next {
            return Ok(true);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if selected(&tx, expected)?.is_none() {
            return Ok(false);
        }
        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }
    /// Accept an explicit new run, requiring acknowledgement of uncertain effects.
    pub fn retry_job(
        &mut self,
        target: &str,
        id: RequestId,
        allow_unknown: bool,
        now: &BootTime,
    ) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(request) = workloads::request(&tx, id)? {
            return match request {
                workloads::Request::RetryJob {
                    target: original,
                    workload,
                    allow_unknown: accepted,
                    ..
                } if accepted == allow_unknown
                    && (target == original || target == workload.to_string()) =>
                {
                    workloads::find(&tx, &workload.to_string())
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID already used with different input".into(),
                )),
            };
        }
        let mut workload = workloads::find(&tx, target)?;
        let current = read(
            &tx,
            workload
                .job
                .ok_or_else(|| StoreError::Conflict("only finite jobs can be retried".into()))?,
        )?;
        let replica = workload
            .job_replica()
            .ok_or_else(|| StoreError::Conflict("finite job allocation is missing".into()))?;
        if workload.state != Lifecycle::Active
            || !matches!(replica.state, WorkloadState::Bound { .. })
        {
            return Err(StoreError::Conflict("job must have a retained instance before retry; remove and redeploy if acquisition failed or the declaration was removed".into()));
        }
        if !matches!(
            current.state,
            State::Finished { .. } | State::Unknown { .. }
        ) {
            return Err(StoreError::Conflict(
                "job is still active; stop it or wait for its result before retry".into(),
            ));
        }
        let instance = super::find_instance(
            &tx,
            match replica.state {
                WorkloadState::Bound { instance } => instance,
                _ => return Err(StoreError::Conflict("job has no instance".into())),
            },
        )?;
        if instance.desired == DesiredState::Absent {
            return Err(StoreError::Conflict(
                "job instance was removed; deploy a fresh declaration".into(),
            ));
        }
        if let Some(node) = instance.worker {
            super::drain::admit(&tx, node)?;
            super::failure::admit(&tx, node)?;
        }
        let uncertain = matches!(current.state, State::Unknown { .. })
            || matches!(instance.observed, ObservedState::Unknown { .. });
        if uncertain && !allow_unknown {
            return Err(StoreError::Conflict("job outcome is unknown; retry requires --allow-unknown because application effects may repeat".into()));
        }
        let previous = match &current.state {
            State::Unknown { reason, .. } => ObservedState::Unknown {
                reason: reason.clone(),
            },
            _ => instance.observed.clone(),
        };
        let next = Run {
            unavailability: None,
            id: JobRunId::new(),
            workload: workload.id,
            revision: workload.revision,
            attempts: 0,
            last_failure: None,
            state: State::Retrying {
                plan: Box::new(RetryPlan {
                    attempt: instance.attempt,
                    previous,
                    accepted_operation: instance.operation,
                    stop: RequestId::internal(),
                    start: RequestId::internal(),
                    delay_ms: 0,
                    not_before: now.clone(),
                }),
                blocked: None,
            },
        };
        insert(&tx, &next)?;
        super::job_groups::retry_member(&tx, workload.id, next.id)?;
        workload.job = Some(next.id);
        workloads::save(&tx, &workload)?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                id.to_string(),
                serde_json::to_string(&workloads::Request::RetryJob {
                    target: target.into(),
                    workload: workload.id,
                    job: next.id,
                    allow_unknown
                })?
            ],
        )?;
        tx.commit()?;
        Ok(workload)
    }
    /// Quiesce the same attempt with a job-owned stop, preserving uncertainty.
    pub(crate) fn stop_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        request: RequestId,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if selected(&tx, run)?.is_none() {
            return Ok(());
        }
        super::request_in_transaction(
            &tx,
            instance,
            request,
            OperationKind::Stop,
            Origin::Job { previous: None },
        )?;
        tx.commit()?;
        Ok(())
    }
    /// Commit an authorized attempt and its updated finite-run state atomically.
    pub(crate) fn start_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        plan: &RetryPlan,
        now: &BootTime,
        candidates: &[Candidate],
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if selected(&tx, run)?.is_none() || !plan.not_before.reached_by(now) {
            return Ok(false);
        }
        if !super::job_groups::admitted(&tx, run.workload)? {
            return Ok(false);
        }
        let previous = super::find_instance(&tx, instance)?;
        if previous.attempt != plan.attempt || previous.desired == DesiredState::Absent {
            return Ok(false);
        }
        if let Some(node) = previous.worker {
            super::drain::admit(&tx, node)?;
            super::failure::admit(&tx, node)?;
        }
        if previous.operation != plan.accepted_operation && {
            let operation: Operation = serde_json::from_str(&tx.query_row(
                "SELECT record FROM operations WHERE id=?1",
                [previous.operation.to_string()],
                |row| row.get::<_, String>(0),
            )?)?;
            operation.source.is_operator()
                && matches!(
                    operation.action,
                    OperationKind::Stop | OperationKind::Remove
                )
        } {
            return Ok(false);
        }
        if previous.worker.is_some() {
            placement::admit_restart(&tx, &previous, candidates)?;
        }
        super::request_in_transaction(
            &tx,
            instance,
            plan.start,
            OperationKind::Start,
            Origin::Job {
                previous: Some(&plan.previous),
            },
        )?;
        let current = super::find_instance(&tx, instance)?;
        let mut next = run.clone();
        next.state = State::Preparing {
            attempt: current.attempt,
        };
        save(&tx, &next)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
