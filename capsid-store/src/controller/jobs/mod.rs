use capsid_authority::Transaction;
use capsid_model::{
    DesiredState, Instance, InstanceId, JobRunId, ObservedState, Operation, OperationId,
    OperationKind, ProjectId, RequestId, WorkloadId,
    job::{
        Outcome, RetryPlan, RetryRequest, Run, State,
        schedule::{self, Concurrency},
    },
    restart::Origin,
    time::{BootTime, UnixMillis},
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use capsid_placement::Candidate;
use capsid_protocol::reason;
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore, Resource, StoreError, find_instance, placement,
    receipts::{self, RequestKind},
    records, workloads,
};

pub(crate) fn find(connection: &Connection, id: JobRunId) -> Result<Run, StoreError> {
    records::find(
        connection,
        "SELECT record FROM job_runs WHERE id = ?1",
        [id],
        Resource::JobRun,
        id,
    )
}

pub(crate) fn save(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE job_runs SET state = json_extract(?1, '$.state.kind'), record = ?1 WHERE id = ?2",
        params![records::encode(run)?, run.id],
    )?;
    Ok(())
}

fn insert(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO job_runs (id, workload, state, record)
        VALUES (?1, ?2, json_extract(?3, '$.state.kind'), ?3)",
        params![run.id, run.workload, records::encode(run)?],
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

pub(crate) fn deleting(
    connection: &Transaction<'_>,
    workload: &Workload,
) -> Result<(), StoreError> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let mut run = find(connection, id)?;
    if matches!(run.state, State::Finished { .. } | State::Unknown { .. }) {
        return Ok(());
    }

    let request = workload
        .job_replica()
        .ok_or_else(|| StoreError::conflict("finite job allocation is missing"))?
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
                    .ok_or_else(|| StoreError::conflict("job attempt counter exhausted"))?;
                connection.clock().boot_time()?
            };
            run.state = State::Unknown {
                attempt: instance.attempt,
                reason: reason.clone(),
                started,
            };
        } else if !matches!(run.state, State::Stopping { .. } | State::Retrying { .. })
            && let Some(result) = capsid_model::job::known(&instance)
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
    connection: &Transaction<'_>,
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
    project: Option<ProjectId>,
    target: &str,
    request: &RetryRequest,
) -> Result<Option<Workload>, StoreError> {
    receipts::replay(
        connection,
        project,
        RequestKind::Workload,
        request.request_id,
        |old: workloads::Request| match old {
            workloads::Request::RetryJob {
                target: original,
                workload,
                allow_unknown,
                ..
            } if allow_unknown == request.allow_unknown
                && (target == original || target == workload.to_string()) =>
            {
                Some(workload)
            }
            _ => None,
        },
    )?
    .map(|workload| workloads::find_by_id(connection, workload))
    .transpose()
}

fn retry_instance(
    connection: &Connection,
    workload: &Workload,
    current: &Run,
) -> Result<Instance, StoreError> {
    let replica = workload
        .job_replica()
        .ok_or_else(|| StoreError::conflict("finite job allocation is missing"))?;
    if workload.state != Lifecycle::Active || !matches!(replica.state, WorkloadState::Bound { .. })
    {
        return Err(StoreError::conflict(
            "job must have a retained instance before retry; remove and redeploy if acquisition failed or the declaration was removed",
        ));
    }

    if !matches!(
        current.state,
        State::Finished { .. } | State::Unknown { .. }
    ) {
        return Err(StoreError::conflict(
            "job is still active; stop it or wait for its result before retry",
        ));
    }

    let WorkloadState::Bound { instance } = replica.state else {
        return Err(StoreError::conflict("job has no instance"));
    };
    let instance = find_instance(connection, instance)?;
    if instance.desired == DesiredState::Absent {
        return Err(StoreError::conflict(
            "job instance was removed; deploy a fresh declaration",
        ));
    }

    if let Some(node) = instance.worker {
        super::drain::admit(connection, node)?;
        super::failure::admit(connection, node)?;
    }
    Ok(instance)
}

fn start_next(
    connection: &Connection,
    workload: &mut Workload,
    current: &Run,
    instance: &Instance,
    now: &BootTime,
) -> Result<JobRunId, StoreError> {
    let next = retry_run(workload, current, instance, now);
    insert(connection, &next)?;
    super::job_groups::retry_member(connection, workload.id, next.id)?;
    workload.job = Some(next.id);
    Ok(next.id)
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
        let workload = workloads::find(&self.connection, self.scope, target)?;
        let run = find(&self.connection, id)?;
        if run.workload != workload.id {
            return Err(StoreError::conflict("job run belongs to another workload"));
        }
        Ok(run)
    }

    pub fn list_job_runs(&self, target: &str) -> Result<Vec<Run>, StoreError> {
        let workload = workloads::find(&self.connection, self.scope, target)?;
        if workload.job.is_none() {
            return Err(StoreError::conflict(
                "workload is a service, not a finite job",
            ));
        }

        records::list(
            &self.connection,
            "SELECT record FROM job_runs WHERE workload = ?1 ORDER BY rowid",
            [workload.id],
        )
    }

    pub fn get_job_submission(&self, id: RequestId) -> Result<Option<JobRunId>, StoreError> {
        Ok(
            match receipts::get::<workloads::Request>(
                &self.connection,
                self.scope,
                RequestKind::Workload,
                id,
            )? {
                Some(workloads::Request::Deploy { job, .. }) => job,
                Some(workloads::Request::RetryJob { job, .. }) => Some(job),
                _ => None,
            },
        )
    }

    pub fn observe_job(&mut self, expected: &Run, next: &Run) -> Result<bool, StoreError> {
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
        if let Some(workload) = replayed_retry(&tx, self.scope, target, request)? {
            return Ok(workload);
        }

        let mut workload = workloads::find(&tx, self.scope, target)?;
        let current = find(
            &tx,
            workload
                .job
                .ok_or_else(|| StoreError::conflict("only finite jobs can be retried"))?,
        )?;
        let instance = retry_instance(&tx, &workload, &current)?;
        let uncertain = matches!(current.state, State::Unknown { .. })
            || matches!(instance.observed, ObservedState::Unknown { .. });
        if uncertain && !request.allow_unknown {
            return Err(StoreError::conflict(
                "job outcome is unknown; retry requires --allow-unknown because application effects may repeat",
            ));
        }

        let next = start_next(&tx, &mut workload, &current, &instance, now)?;
        workloads::save(&tx, &workload)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            request.request_id,
            &workloads::Request::RetryJob {
                target: target.into(),
                workload: workload.id,
                job: next,
                allow_unknown: request.allow_unknown,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    // Starts the run a schedule makes due, once: the slot is recorded in the
    // same transaction, so a controller that takes over sees it handled.
    pub fn schedule_job(
        &mut self,
        workload: WorkloadId,
        now: UnixMillis,
        boot: &BootTime,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = workloads::find_by_id(&tx, workload)?;
        let settings = workloads::revision(&tx, workload.revision)?.spec.job;
        let (Some(settings), Some(id), Lifecycle::Active) =
            (settings, workload.job, workload.state)
        else {
            return Ok(());
        };
        let Some(schedule) = settings.scheduled()? else {
            if workload.schedule.take().is_some() {
                workloads::save(&tx, &workload)?;
                tx.commit()?;
            }
            return Ok(());
        };

        let before = workload.schedule.clone();
        let mut state = before.clone().unwrap_or(schedule::State {
            last_slot: now,
            ..Default::default()
        });
        let current = find(&tx, id)?;
        let finished = matches!(current.state, State::Finished { .. });
        if let Some(slot) = schedule.due(state.last_slot, now) {
            state.last_slot = slot;
            if finished || settings.concurrency != Concurrency::Skip {
                state.pending = true;
            } else {
                state.skipped += 1;
            }
        }

        if state.pending && finished {
            match retry_instance(&tx, &workload, &current) {
                Ok(instance) => {
                    start_next(&tx, &mut workload, &current, &instance, boot)?;
                    state.pending = false;
                    state.started += 1;
                    state.blocked = None;
                }
                Err(error) => state.blocked = Some(reason::of(&error)),
            }
        }

        state.next_slot = schedule.next_after(state.last_slot.max(now));
        if before.as_ref() != Some(&state) {
            workload.schedule = Some(state);
            workloads::save(&tx, &workload)?;
            tx.commit()?;
        }
        Ok(())
    }

    pub fn stop_job(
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

    pub fn start_job(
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

        let mut moved = None;
        if let Some(node) = previous.worker {
            let target = placement::admit_restart(&tx, &previous, candidates)?;
            super::drain::admit(&tx, target)?;
            super::failure::admit(&tx, target)?;
            moved = (target != node).then_some(target);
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
        if let Some(target) = moved {
            super::dispatch::rehome(&tx, instance, target)?;
        }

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
