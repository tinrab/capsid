use cell_model::{
    DesiredState, Instance, InstanceId, JobRunId, ObservedState, Operation, OperationId,
    OperationKind, RequestId, time::BootTime,
};
use rusqlite::{Connection, Transaction, params};
use cell_model::{
    job::{Outcome, RetryPlan, RetryRequest, Run, State},
    workload::{Lifecycle, State as WorkloadState, Workload},
};

use super::{
    ControllerStore, Resource, StoreError, find_instance, placement,
    receipts::{self, RequestKind},
    records, workloads,
};
use crate::{placement::Candidate, restart::Origin};

pub(crate) fn find(connection: &Connection, id: JobRunId) -> Result<Run, StoreError> {
    records::find(
        connection,
        "SELECT record FROM job_runs WHERE id = ?1",
        [id],
        Resource::JobRun,
        id,
    )
}

fn state(run: &Run) -> &'static str {
    match run.state {
        State::Pending => "pending",
        State::Preparing { .. } => "preparing",
        State::Watching { .. } => "watching",
        State::Unknown { .. } => "unknown",
        State::Stopping { .. } => "stopping",
        State::Retrying { .. } => "retrying",
        State::Finished { .. } => "finished",
    }
}

pub(crate) fn save(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE job_runs SET state = ?1, record = ?2 WHERE id = ?3",
        params![state(run), records::encode(run)?, run.id],
    )?;
    Ok(())
}

fn insert(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO job_runs (id, workload, state, record) VALUES (?1, ?2, ?3, ?4)",
        params![run.id, run.workload, state(run), records::encode(run)?],
    )?;
    Ok(())
}

fn operation(connection: &Connection, id: OperationId) -> Result<Operation, StoreError> {
    records::decode(&connection.query_row(
        "SELECT record FROM operations WHERE id = ?1",
        [id],
        |row| row.get::<_, String>(0),
    )?)
}

pub(crate) fn insert_initial(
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

pub(crate) fn removed(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    if let Some(id) = workload.job {
        let mut run = find(connection, id)?;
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

pub(crate) fn deleting(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let mut run = find(connection, id)?;
    if matches!(run.state, State::Finished { .. } | State::Unknown { .. }) {
        return Ok(());
    }

    let request = workload
        .job_replica()
        .ok_or_else(|| StoreError::Conflict("finite job allocation is missing".into()))?
        .run_request;
    if let Some(instance) = workloads::created(connection, request)? {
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

pub(crate) fn instance_removing(
    connection: &Connection,
    instance: &Instance,
) -> Result<(), StoreError> {
    if let Some(workload) = workloads::owner(connection, instance.id)? {
        deleting(connection, &workload)?;
    }
    Ok(())
}

fn selected(tx: &Transaction<'_>, expected: &Run) -> Result<Option<Workload>, StoreError> {
    let workload = workloads::find_by_id(tx, expected.workload)?;
    if workload.job != Some(expected.id)
        || matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        || find(tx, expected.id)? != *expected
    {
        return Ok(None);
    }
    Ok(Some(workload))
}

pub(crate) fn needs_operator_stop(
    connection: &Connection,
    instance: &Instance,
) -> Result<bool, StoreError> {
    let operation = operation(connection, instance.operation)?;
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
        matches!(find(connection, run)?.state, State::Retrying { plan, .. } if plan.accepted_operation == instance.operation),
    )
}

fn replayed_retry(
    connection: &Connection,
    target: &str,
    request: &RetryRequest,
) -> Result<Option<Workload>, StoreError> {
    match receipts::get::<workloads::Request>(
        connection,
        RequestKind::Workload,
        request.request_id,
    )? {
        Some(workloads::Request::RetryJob {
            target: original,
            workload,
            allow_unknown,
            ..
        }) if allow_unknown == request.allow_unknown
            && (target == original || target == workload.to_string()) =>
        {
            workloads::find_by_id(connection, workload).map(Some)
        }
        Some(_) => Err(StoreError::Conflict(
            "workload request ID already used with different input".into(),
        )),
        None => Ok(None),
    }
}

fn retry_instance(
    connection: &Connection,
    workload: &Workload,
    current: &Run,
) -> Result<Instance, StoreError> {
    let replica = workload
        .job_replica()
        .ok_or_else(|| StoreError::Conflict("finite job allocation is missing".into()))?;
    if workload.state != Lifecycle::Active || !matches!(replica.state, WorkloadState::Bound { .. })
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

    let WorkloadState::Bound { instance } = replica.state else {
        return Err(StoreError::Conflict("job has no instance".into()));
    };
    let instance = find_instance(connection, instance)?;
    if instance.desired == DesiredState::Absent {
        return Err(StoreError::Conflict(
            "job instance was removed; deploy a fresh declaration".into(),
        ));
    }

    if let Some(node) = instance.worker {
        super::drain::admit(connection, node)?;
        super::failure::admit(connection, node)?;
    }
    Ok(instance)
}

fn retry_run(workload: &Workload, current: &Run, instance: &Instance, now: &BootTime) -> Run {
    let previous = match &current.state {
        State::Unknown { reason, .. } => ObservedState::Unknown {
            reason: reason.clone(),
        },
        _ => instance.observed.clone(),
    };
    Run {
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
    }
}

impl ControllerStore {
    pub fn find_job_run(&self, target: &str, id: JobRunId) -> Result<Run, StoreError> {
        let workload = workloads::find(&self.connection, target)?;
        let run = find(&self.connection, id)?;
        if run.workload != workload.id {
            return Err(StoreError::Conflict(
                "job run belongs to another workload".into(),
            ));
        }
        Ok(run)
    }

    pub fn list_job_runs(&self, target: &str) -> Result<Vec<Run>, StoreError> {
        let workload = workloads::find(&self.connection, target)?;
        if workload.job.is_none() {
            return Err(StoreError::Conflict(
                "workload is a service, not a finite job".into(),
            ));
        }

        records::list(
            &self.connection,
            "SELECT record FROM job_runs WHERE workload = ?1 ORDER BY rowid",
            [workload.id],
        )
    }

    pub(crate) fn get_job_submission(&self, id: RequestId) -> Result<Option<JobRunId>, StoreError> {
        Ok(
            match receipts::get::<workloads::Request>(&self.connection, RequestKind::Workload, id)?
            {
                Some(workloads::Request::Deploy { job, .. }) => job,
                Some(workloads::Request::RetryJob { job, .. }) => Some(job),
                _ => None,
            },
        )
    }

    pub(crate) fn observe_job(&mut self, expected: &Run, next: &Run) -> Result<bool, StoreError> {
        if expected == next {
            return Ok(true);
        }

        let tx = self.connection.write()?;
        if selected(&tx, expected)?.is_none() {
            return Ok(false);
        }

        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn retry_job(
        &mut self,
        target: &str,
        request: &RetryRequest,
        now: &BootTime,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_retry(&tx, target, request)? {
            return Ok(workload);
        }

        let mut workload = workloads::find(&tx, target)?;
        let current = find(
            &tx,
            workload
                .job
                .ok_or_else(|| StoreError::Conflict("only finite jobs can be retried".into()))?,
        )?;
        let instance = retry_instance(&tx, &workload, &current)?;
        let uncertain = matches!(current.state, State::Unknown { .. })
            || matches!(instance.observed, ObservedState::Unknown { .. });
        if uncertain && !request.allow_unknown {
            return Err(StoreError::Conflict("job outcome is unknown; retry requires --allow-unknown because application effects may repeat".into()));
        }

        let next = retry_run(&workload, &current, &instance, now);
        insert(&tx, &next)?;
        super::job_groups::retry_member(&tx, workload.id, next.id)?;
        workload.job = Some(next.id);
        workloads::save(&tx, &workload)?;
        receipts::insert(
            &tx,
            RequestKind::Workload,
            request.request_id,
            &workloads::Request::RetryJob {
                target: target.into(),
                workload: workload.id,
                job: next.id,
                allow_unknown: request.allow_unknown,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub(crate) fn stop_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        request: RequestId,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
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

    pub(crate) fn start_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        plan: &RetryPlan,
        now: &BootTime,
        candidates: &[Candidate],
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        if selected(&tx, run)?.is_none() || !plan.not_before.reached_by(now) {
            return Ok(false);
        }

        if !super::job_groups::admitted(&tx, run.workload)? {
            return Ok(false);
        }

        let previous = find_instance(&tx, instance)?;
        if previous.attempt != plan.attempt || previous.desired == DesiredState::Absent {
            return Ok(false);
        }

        if let Some(node) = previous.worker {
            super::drain::admit(&tx, node)?;
            super::failure::admit(&tx, node)?;
        }

        if previous.operation != plan.accepted_operation && {
            let operation = operation(&tx, previous.operation)?;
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
        let current = find_instance(&tx, instance)?;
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
