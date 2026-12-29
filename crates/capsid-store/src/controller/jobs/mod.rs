use capsid_database::{
    Resource, Result, StoreError,
    records::{self, Page},
    target::Target,
};
use capsid_model::{
    DesiredState, Instance, InstanceId, JobRunId, ObservedState, OperationKind, RequestId,
    WorkloadId,
    job::{
        self, Outcome, RetryPlan, RetryRequest, Run, State,
        schedule::{self, Concurrency},
    },
    restart::Origin,
    time::UnixMillis,
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use capsid_placement::Candidate;
use capsid_protocol::reason;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, events,
        instances::{self, find_operation, request_in_transaction},
        job_groups, placement,
        restarts::start_again,
        workloads::{self, scaling},
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const UPDATE_JOB_RUN: &str =
    "UPDATE job_runs SET state = json_extract(?2, '$.state.kind'), record = ?2 WHERE id = ?1";

const JOB_RUN_BY_ID: &str = "SELECT record FROM job_runs WHERE id = ?1";

const INSERT_JOB_RUN: &str = "
    INSERT INTO job_runs (id, workload, state, record)
    VALUES (?1, ?2, json_extract(?3, '$.state.kind'), ?3)";

// Pages in the order the runs started. The runs of a workload are only removed
// together, so the run a page ended at is still there for the next one.
const PAGE_JOB_RUNS: &str = "
    SELECT id, record FROM job_runs
    WHERE workload = ?1
        AND (?2 IS NULL OR rowid > (SELECT rowid FROM job_runs WHERE id = ?2))
    ORDER BY rowid";

pub(crate) fn find(connection: &Connection, id: JobRunId) -> Result<Run> {
    records::find(connection, JOB_RUN_BY_ID, [id], Resource::JobRun, id)
}

pub(crate) fn update_run(connection: &Connection, run: &Run, now: UnixMillis) -> Result<()> {
    let before: Option<Run> = records::get(connection, JOB_RUN_BY_ID, [run.id])?;
    if before.as_ref() == Some(run) {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_JOB_RUN,
        params![run.id, records::encode(run)?],
        Resource::JobRun,
        run.id,
    )?;
    events::job_run(connection, before.as_ref(), run, now)
}

fn insert(connection: &Connection, run: &Run, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_JOB_RUN,
        params![run.id, run.workload, records::encode(run)?],
    )?;
    events::job_run(connection, None, run, now)
}

pub(crate) fn insert_initial(
    connection: &Connection,
    workload: &Workload,
    now: UnixMillis,
) -> Result<()> {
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
            now,
        )?;
    }
    Ok(())
}

pub(crate) fn removed(connection: &Connection, workload: &Workload, now: UnixMillis) -> Result<()> {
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
            update_run(connection, &run, now)?;
        }
    }
    Ok(())
}

pub(crate) fn deleting(
    connection: &Connection,
    workload: &Workload,
    now: UnixMillis,
) -> Result<()> {
    settle_removal(connection, workload, Some(now), now)
}

// Removal admits only a stopped instance, so its run never becomes unknown
// here and needs no boot time.
pub(crate) fn instance_removing(
    connection: &Connection,
    instance: &Instance,
    now: UnixMillis,
) -> Result<()> {
    let Some(workload) = workloads::get_owner(connection, instance.id)? else {
        return Ok(());
    };
    // An execution that the job moved away from ends without its run.
    if let Some(replica) = workload.job_replica()
        && instances::get_created(connection, replica.run_request)?
            .is_some_and(|current| current.id == instance.id)
    {
        settle_removal(connection, &workload, None, now)?;
    }
    Ok(())
}

// Ends the run of a job that is being removed. A run whose instance went
// unknown before it was watched records `noticed` as the time it started.
fn settle_removal(
    connection: &Connection,
    workload: &Workload,
    noticed: Option<UnixMillis>,
    now: UnixMillis,
) -> Result<()> {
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
    if let Some(instance) = instances::get_created(connection, request)? {
        if let ObservedState::Unknown { reason } = &instance.observed
            && matches!(run.state, State::Preparing { .. } | State::Watching { .. })
        {
            let started_at = match (&run.state, noticed) {
                (State::Watching { started_at, .. }, _) => *started_at,
                (_, Some(noticed)) => {
                    run.attempts = run
                        .attempts
                        .checked_add(1)
                        .ok_or_else(|| StoreError::conflict("job attempt counter exhausted"))?;
                    noticed
                }
                (_, None) => {
                    return Err(StoreError::conflict(
                        "stop the instance and confirm termination before removal",
                    ));
                }
            };
            run.state = State::Unknown {
                attempt: instance.attempt,
                reason: reason.clone(),
                started_at,
            };
        } else if !matches!(run.state, State::Stopping { .. } | State::Retrying { .. })
            && let Some(result) = job::known(&instance)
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
    update_run(connection, &run, now)
}

fn selected(connection: &Connection, expected: &Run) -> Result<Option<Workload>> {
    let workload = workloads::find(connection, expected.workload)?;
    if workload.job != Some(expected.id)
        || matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        || find(connection, expected.id)? != *expected
    {
        return Ok(None);
    }
    Ok(Some(workload))
}

pub(crate) fn needs_operator_stop(connection: &Connection, instance: &Instance) -> Result<bool> {
    if !find_operation(connection, instance.operation)?
        .source
        .is_operator()
    {
        return Ok(true);
    }

    let Some(workload) = workloads::get_owner(connection, instance.id)? else {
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
    scope: Scope,
    target: &Target<WorkloadId>,
    request: &RetryRequest,
) -> Result<Option<Workload>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Workload,
        request.request_id,
        |old: workloads::Request| match old {
            workloads::Request::RetryJob {
                target: original,
                workload,
                allow_unknown,
                ..
            } if allow_unknown == request.allow_unknown && target.matches(&workload, &original) => {
                Some(workload)
            }
            _ => None,
        },
    )?
    .map(|workload| workloads::find(connection, workload))
    .transpose()
}

fn retry_instance(connection: &Connection, workload: &Workload, current: &Run) -> Result<Instance> {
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
    let instance = instances::find(connection, instance)?;
    if instance.desired == DesiredState::Absent {
        return Err(StoreError::conflict(
            "job instance was removed; deploy a fresh declaration",
        ));
    }

    if !movable(&instance) {
        placement::admit_node(connection, instance.worker).map_err(|error| {
            StoreError::conflict(
                "the job can't run on another worker, since its volume, its workspace, or its placement belongs to this one",
            )
            .with_source(error)
        })?;
    }
    Ok(instance)
}

// Whether another worker can run a job that ran in this instance.
pub(crate) fn movable(instance: &Instance) -> bool {
    !instance.spec.has_exclusive_storage() && instance.spec.placement.node != Some(instance.worker)
}

// Starts the next run of a job: in the same instance, or in a new one if its
// worker takes no work.
fn start_next(
    connection: &Connection,
    workload: &mut Workload,
    current: &Run,
    instance: &Instance,
    now: UnixMillis,
) -> Result<JobRunId> {
    let state = if leave_worker(connection, workload, instance, now)? {
        State::Pending
    } else {
        retrying(current, instance, now)
    };
    let next = Run {
        unavailability: None,
        id: JobRunId::new(),
        workload: workload.id,
        revision: workload.revision,
        attempts: 0,
        last_failure: None,
        state,
    };
    insert(connection, &next, now)?;
    job_groups::retry_member(connection, workload.id, next.id)?;
    workload.job = Some(next.id);
    Ok(next.id)
}

fn retrying(current: &Run, instance: &Instance, now: UnixMillis) -> State {
    let previous = match &current.state {
        State::Unknown { reason, .. } => ObservedState::Unknown {
            reason: reason.clone(),
        },
        _ => instance.observed.clone(),
    };
    State::Retrying {
        plan: Box::new(RetryPlan {
            attempt: instance.attempt,
            previous,
            accepted_operation: instance.operation,
            stop: RequestId::internal(),
            start: RequestId::internal(),
            not_before: now,
        }),
        blocked: None,
    }
}

// Has another worker run the job if the one of `instance` takes no work, and
// returns whether it does. The old execution, which may still be going, waits
// there to be removed.
fn leave_worker(
    connection: &Connection,
    workload: &mut Workload,
    instance: &Instance,
    now: UnixMillis,
) -> Result<bool> {
    let Some(cause) = placement::departure(connection, instance.worker)? else {
        return Ok(false);
    };
    if !movable(instance) {
        return Ok(false);
    }

    let drain_timeout_ms = workload.update.drain_timeout_ms;
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| replica.failure.is_none())
        .ok_or_else(|| StoreError::conflict("finite job allocation is missing"))?;
    replica.failure = Some(cause);
    scaling::retire(connection, replica, drain_timeout_ms, now)?;
    workload
        .replicas
        .retain(|replica| replica.state != WorkloadState::Removed);
    scaling::add_replica(connection, workload, RequestId::new(), None)?;
    Ok(true)
}

impl ControllerStore {
    pub fn find_job_run(&self, target: impl Into<Target<WorkloadId>>, id: JobRunId) -> Result<Run> {
        let tx = self.connection.snapshot()?;
        let workload = named::find_named::<Workload>(&tx, self.scope, target)?;
        let run = find(&tx, id)?;
        // A run of another workload, perhaps another project's, reads as missing.
        if run.workload != workload.id {
            return Err(StoreError::missing(Resource::JobRun, id.to_string()));
        }
        Ok(run)
    }

    pub fn page_job_runs(
        &self,
        target: impl Into<Target<WorkloadId>>,
        after: Option<&str>,
    ) -> Result<Page<Run>> {
        let tx = self.connection.snapshot()?;
        let workload = named::find_named::<Workload>(&tx, self.scope, target)?;
        if workload.job.is_none() {
            return Err(StoreError::conflict(
                "workload is a service, not a finite job",
            ));
        }

        records::page(&tx, PAGE_JOB_RUNS, params![workload.id, after])
    }

    pub fn get_job_submission(&self, id: RequestId) -> Result<Option<JobRunId>> {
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

    pub fn observe_job(&mut self, expected: &Run, next: &Run, now: UnixMillis) -> Result<bool> {
        if expected == next {
            return Ok(true);
        }

        let tx = self.connection.write()?;
        if selected(&tx, expected)?.is_none() {
            return Ok(false);
        }

        update_run(&tx, next, now)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn retry_job(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        request: &RetryRequest,
        now: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_retry(&tx, self.scope, &target, request)? {
            return Ok(workload);
        }

        let mut workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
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
        workloads::update_workload(&tx, &workload, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            request.request_id,
            &workloads::Request::RetryJob {
                target: target.to_string(),
                workload: workload.id,
                job: next,
                allow_unknown: request.allow_unknown,
            },
            now,
        )?;
        tx.commit()?;
        Ok(workload)
    }

    // Starts the run a schedule makes due, once: the slot is recorded in the
    // same transaction, so a controller that takes over sees it handled.
    pub fn schedule_job(&mut self, workload: WorkloadId, now: UnixMillis) -> Result<()> {
        let current = workloads::find(&self.connection, workload)?;
        let settings = workloads::find_revision(&self.connection, current.revision)?
            .spec
            .job;
        if current.schedule.is_none()
            && !settings
                .is_some_and(|settings| matches!(settings.scheduled(), Ok(Some(_)) | Err(_)))
        {
            return Ok(());
        }

        let tx = self.connection.write()?;
        let mut workload = workloads::find(&tx, workload)?;
        let settings = workloads::find_revision(&tx, workload.revision)?.spec.job;
        let (Some(settings), Some(id), Lifecycle::Active) =
            (settings, workload.job, workload.state)
        else {
            return Ok(());
        };
        let Some(schedule) = settings.scheduled()? else {
            if workload.schedule.take().is_some() {
                workloads::update_workload(&tx, &workload, now)?;
                tx.commit()?;
            }
            return Ok(());
        };

        let before = workload.schedule.clone();
        let mut state = before.clone().unwrap_or_else(|| schedule::State {
            last_slot: now,
            ..Default::default()
        });
        let current = find(&tx, id)?;
        // A run that nobody can tell the end of is over for the next one.
        let over = matches!(
            current.state,
            State::Finished { .. } | State::Unknown { .. }
        );
        if let Some(slot) = schedule.due(state.last_slot, now) {
            state.last_slot = slot;
            if over || settings.concurrency != Concurrency::Skip {
                state.pending = true;
            } else {
                state.skipped += 1;
            }
        }

        if state.pending && over {
            match retry_instance(&tx, &workload, &current) {
                Ok(instance) => {
                    start_next(&tx, &mut workload, &current, &instance, now)?;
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
            workloads::update_workload(&tx, &workload, now)?;
            tx.commit()?;
        }
        Ok(())
    }

    // Goes on with a run on another worker, as `next`, if the worker of
    // `instance` takes no work and the job can leave it. Returns whether it
    // does.
    pub fn move_job(
        &mut self,
        expected: &Run,
        next: &Run,
        instance: &Instance,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let Some(mut workload) = selected(&tx, expected)? else {
            return Ok(true);
        };
        if !leave_worker(&tx, &mut workload, instance, now)? {
            return Ok(false);
        }

        workloads::update_workload(&tx, &workload, now)?;
        update_run(&tx, next, now)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn stop_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        if selected(&tx, run)?.is_none() {
            return Ok(());
        }

        request_in_transaction(
            &tx,
            self.home,
            instance,
            request,
            OperationKind::Stop,
            Origin::Job { previous: None },
            now,
        )?;
        tx.commit()
    }

    pub fn start_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        plan: &RetryPlan,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        if selected(&tx, run)?.is_none() || !plan.not_before.reached_by(now) {
            return Ok(false);
        }

        if !job_groups::admitted(&tx, run.workload)? {
            return Ok(false);
        }

        let previous = instances::find(&tx, instance)?;
        if previous.attempt != plan.attempt || previous.desired == DesiredState::Absent {
            return Ok(false);
        }

        if previous.operation != plan.accepted_operation && workloads::manual_stop(&tx, &previous)?
        {
            return Ok(false);
        }

        start_again(
            &tx,
            &previous,
            candidates,
            plan.start,
            Origin::Job {
                previous: Some(&plan.previous),
            },
            now,
        )?;

        let current = instances::find(&tx, instance)?;
        let mut next = run.clone();
        next.state = State::Preparing {
            attempt: current.attempt,
        };
        update_run(&tx, &next, now)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
