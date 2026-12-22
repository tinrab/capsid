use capsid_authority::Changed;
use capsid_cluster_registry::placement::{placement_candidates, require_worker};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    AttemptId, DesiredState, Instance, ObservedState, RequestId, StartupStage, WorkloadId,
    failure::{Retirement, Uncertainty},
    job::{self, Outcome, RetryPlan, Run, Settings, State, schedule::Concurrency},
    placement::Blocked,
    time::UnixMillis,
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use capsid_placement::node::Capability;
use capsid_protocol::reason;
use capsid_store::ControllerStore;

const WORKER_GONE: &str = "its worker went away";

const WORKER_UNAVAILABLE: &str =
    "worker unavailable; execution and application outcome remain uncertain";

struct Step<'a> {
    run: &'a Run,

    instance: &'a Instance,

    settings: &'a Settings,

    // A due run of a schedule with `concurrency = "replace"` waits for this one.
    replaced: bool,
}

impl Step<'_> {
    fn write(&self, store: &mut ControllerStore, state: State, now: UnixMillis) -> Result<()> {
        let mut next = self.run.clone();
        next.state = state;
        store.observe_job(self.run, &next, now)?;
        Ok(())
    }

    fn stop(&self, store: &mut ControllerStore, attempt: AttemptId) -> Result<()> {
        self.write(
            store,
            State::Stopping {
                attempt,
                stop: RequestId::internal(),
                timed_out: false,
            },
            context.wall,
        )
    }

    fn stop_requested(&self, store: &ControllerStore) -> Result<bool> {
        Ok(store.manually_stopped(self.instance)? || self.instance.desired == DesiredState::Absent)
    }

    // The old execution may still run, or have finished. A job that retries
    // has agreed to run more than once, so it goes on elsewhere; any other waits
    // for its worker or for an operator.
    fn lose_worker(
        &self,
        context: &mut Context<'_>,
        attempt: AttemptId,
        attempts: u16,
        loss: Retirement,
        started_at: UnixMillis,
    ) -> Result<()> {
        let mut next = self.run.clone();
        next.attempts = attempts;
        let failure = Outcome::Failed {
            category: None,
            attempt: Some(attempt),
            reason: WORKER_GONE.into(),
        };
        if self.settings.permits_retry(&failure, attempts) && !self.stop_requested(context.store)? {
            next.last_failure = Some(failure);
            next.unavailability = None;
            next.state = State::Pending;
            if context
                .store
                .replace_lost_job(self.run, &next, loss.clone(), context.wall)?
            {
                return Ok(());
            }

            next.last_failure.clone_from(&self.run.last_failure);
        }

        next.unavailability = Some(Uncertainty { attempt, loss });
        next.state = State::Unknown {
            attempt,
            reason: WORKER_UNAVAILABLE.into(),
            started_at,
        };
        context.store.observe_job(self.run, &next, context.wall)?;
        Ok(())
    }

    fn finish(&self, context: &mut Context<'_>, result: Outcome) -> Result<()> {
        let (run, instance) = (self.run, self.instance);
        if !self.settings.permits_retry(&result, run.attempts)
            || context.store.manually_stopped(instance)?
            || instance.desired == DesiredState::Absent
        {
            return self.write(context.store, State::Finished { result }, context.wall);
        }

        let mut next = run.clone();
        next.last_failure = Some(result);
        next.state = State::Retrying {
            plan: Box::new(RetryPlan {
                attempt: instance.attempt,
                previous: instance.observed.clone(),
                accepted_operation: instance.operation,
                stop: RequestId::internal(),
                start: RequestId::internal(),
                not_before: context.wall.after(self.settings.delay_ms(run.attempts)),
            }),
            blocked: None,
        };
        context.store.observe_job(run, &next, context.wall)?;
        Ok(())
    }

    fn block(&self, store: &mut ControllerStore, plan: &RetryPlan, blocked: Blocked) -> Result<()> {
        self.write(
            store,
            State::Retrying {
                plan: Box::new(plan.clone()),
                blocked: Some(blocked),
            },
            context.wall,
        )
    }
}

fn owned(attempt: AttemptId, instance: &Instance, message: &'static str) -> Result<()> {
    if attempt == instance.attempt {
        Ok(())
    } else {
        Err(Error::conflict(message))
    }
}

pub fn poll(context: &mut Context<'_>, due: &Changed<WorkloadId>) -> Result<()> {
    for workload in context.store.dispatch_workloads(due)? {
        if workload.job.is_some()
            && !matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        {
            let advanced = schedule_and_poll(context, workload.id);
            context.failures.isolate("job", workload.id, advanced)?;
        }
    }
    Ok(())
}

fn schedule_and_poll(context: &mut Context<'_>, id: WorkloadId) -> Result<()> {
    context.store.schedule_job(id, context.wall)?;
    let workload = context.store.find_workload(id)?;
    poll_workload(context, &workload)
}

fn poll_workload(context: &mut Context<'_>, workload: &Workload) -> Result<()> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let run = context.store.find_job_run(workload.id, id)?;
    if matches!(run.state, State::Finished { .. }) {
        return Ok(());
    }

    let revision = context.store.find_workload_revision(run.revision)?;
    let settings = revision.spec.job.unwrap_or_default();
    let replica = workload
        .job_replica()
        .ok_or_else(|| Error::internal("finite job has no unique replica allocation"))?;
    let Some(creation) = context.store.get_creation(replica.run_request)? else {
        if let WorkloadState::Failed { reason } = &replica.state {
            let result = Outcome::Failed {
                category: None,
                attempt: None,
                reason: reason.clone(),
            };
            let mut next = run.clone();
            next.state = State::Finished { result };
            context.store.observe_job(&run, &next, context.wall)?;
        }
        return Ok(());
    };
    let step = Step {
        run: &run,
        instance: &creation.instance,
        settings: &settings,
        replaced: settings.concurrency == Concurrency::Replace
            && workload
                .schedule
                .as_ref()
                .is_some_and(|schedule| schedule.pending),
    };
    match &run.state {
        State::Pending => {
            if !matches!(replica.state, WorkloadState::Bound { .. }) {
                return Ok(());
            }

            let attempt = step.instance.attempt;
            step.write(context.store, State::Preparing { attempt }, context.wall)
        }
        State::Preparing { attempt } => prepare(context, &step, *attempt),
        State::Watching {
            attempt,
            started_at,
        } => watch(context, &step, *attempt, *started_at),
        State::Unknown {
            attempt,
            started_at,
            ..
        } => observe_unknown(context, &step, *attempt, *started_at),
        State::Stopping {
            attempt,
            stop,
            timed_out,
        } => stop_run(context, &step, *attempt, *stop, *timed_out),
        State::Retrying { plan, .. } => retry(context, &step, workload, plan),
        State::Finished { .. } => Ok(()),
    }
}

fn prepare(context: &mut Context<'_>, step: &Step<'_>, attempt: AttemptId) -> Result<()> {
    let (run, instance) = (step.run, step.instance);
    owned(
        attempt,
        instance,
        "job preparation no longer owns its attempt",
    )?;
    if step.stop_requested(context.store)? {
        return step.stop(context.store, attempt);
    }

    let loss = context.store.worker_unavailable(instance.worker)?;
    if loss.is_none()
        && matches!(
            instance.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission | StartupStage::Preparation,
                ..
            }
        )
    {
        return Ok(());
    }

    // A later startup stage, result, or loss of observation may represent
    // application execution. Charge it once.
    let mut next = run.clone();
    next.attempts = next
        .attempts
        .checked_add(1)
        .ok_or_else(|| Error::conflict("job attempt counter exhausted"))?;
    let started_at = context.wall;
    if let Some(loss) = loss {
        return step.lose_worker(context, attempt, next.attempts, loss, started_at);
    }

    next.state = if let ObservedState::Unknown { reason } = &instance.observed {
        State::Unknown {
            attempt,
            reason: reason.clone(),
            started_at,
        }
    } else {
        State::Watching {
            attempt,
            started_at,
        }
    };
    context.store.observe_job(run, &next, context.wall)?;
    Ok(())
}

// Shared by watching and unknown runs: a known result finishes the run, and a
// lost worker or an unknown observation moves it to unknown. Returns whether
// the run was handled.
fn observe_execution(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    started_at: UnixMillis,
) -> Result<bool> {
    let (run, instance) = (step.run, step.instance);
    if let Some(result) = job::known(instance) {
        if context.store.completion_ready(instance)? {
            step.finish(context, result)?;
        }
        return Ok(true);
    }

    if let Some(loss) = context.store.worker_unavailable(instance.worker)? {
        step.lose_worker(context, attempt, run.attempts, loss, started_at)?;
        return Ok(true);
    }

    if run
        .unavailability
        .as_ref()
        .is_some_and(|unavailability| unavailability.attempt == attempt)
        && matches!(run.state, State::Unknown { .. })
    {
        return Ok(true);
    }

    if let ObservedState::Unknown { reason } = &instance.observed {
        step.write(
            context.store,
            State::Unknown {
                attempt,
                reason: reason.clone(),
                started_at,
            },
            context.wall,
        )?;
        return Ok(true);
    }
    Ok(false)
}

fn watch(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    started_at: UnixMillis,
) -> Result<()> {
    let instance = step.instance;
    owned(
        attempt,
        instance,
        "finite job attempt changed outside its managed retry",
    )?;
    if step.replaced || step.stop_requested(context.store)? {
        return step.stop(context.store, attempt);
    }

    if observe_execution(context, step, attempt, started_at)? {
        return Ok(());
    }

    if matches!(instance.observed, ObservedState::Stopped { outcome: None }) {
        let reason = "job execution stopped without an observed result; retry requires explicit acknowledgement";
        return step.write(
            context.store,
            State::Unknown {
                attempt,
                reason: reason.into(),
                started_at,
            },
            context.wall,
        );
    }

    let timeout = context
        .store
        .project_terms(instance.project)?
        .job_timeout(step.settings.timeout_ms);
    if timeout.is_some_and(|timeout| started_at.after(timeout).reached_by(context.wall)) {
        return step.write(
            context.store,
            State::Stopping {
                attempt,
                stop: RequestId::internal(),
                timed_out: true,
            },
            context.wall,
        );
    }
    Ok(())
}

fn observe_unknown(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    started_at: UnixMillis,
) -> Result<()> {
    owned(
        attempt,
        step.instance,
        "finite job attempt changed outside its managed retry",
    )?;
    if observe_execution(context, step, attempt, started_at)? {
        return Ok(());
    }

    if matches!(step.instance.observed, ObservedState::Running { .. }) {
        step.write(
            context.store,
            State::Watching {
                attempt,
                started_at,
            },
            context.wall,
        )?;
    }
    Ok(())
}

fn stop_run(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    stop: RequestId,
    timed_out: bool,
) -> Result<()> {
    let (run, instance) = (step.run, step.instance);
    owned(attempt, instance, "job stop no longer owns its attempt")?;
    let manual = context.store.manually_stopped(instance)?;
    if instance.desired == DesiredState::Running {
        context
            .store
            .stop_job(run, instance.id, stop, context.wall)?;
        return Ok(());
    }

    if !context.store.completion_ready(instance)? {
        if instance.desired != DesiredState::Absent {
            context
                .store
                .stop_job(run, instance.id, stop, context.wall)?;
        }

        if manual && timed_out {
            let state = State::Stopping {
                attempt,
                stop,
                timed_out: false,
            };
            step.write(context.store, state, context.wall)?;
        }
        return Ok(());
    }

    let result = if timed_out && !manual {
        Outcome::TimedOut {
            attempt,
            observed: instance.observed.clone(),
        }
    } else {
        Outcome::Cancelled {
            attempt: Some(attempt),
        }
    };
    step.finish(context, result)
}

fn retry(
    context: &mut Context<'_>,
    step: &Step<'_>,
    workload: &Workload,
    plan: &RetryPlan,
) -> Result<()> {
    let (run, instance) = (step.run, step.instance);
    owned(
        plan.attempt,
        instance,
        "job retry no longer owns its previous attempt",
    )?;
    if instance.desired == DesiredState::Absent
        || instance.operation != plan.accepted_operation
            && context.store.manually_stopped(instance)?
    {
        let state = State::Stopping {
            attempt: instance.attempt,
            stop: plan.stop,
            timed_out: false,
        };
        return step.write(context.store, state, context.wall);
    }

    if !plan.not_before.reached_by(context.wall)
        || fault::blocked(context.root, "job_retry_scheduled", plan.start)?
    {
        return Ok(());
    }

    if !instance.observed.ended() {
        context
            .store
            .stop_job(run, instance.id, plan.stop, context.wall)?;
        return step.block(
            context.store,
            plan,
            Blocked::new("previous execution is being stopped", None),
        );
    }

    if let Some(reason) = retry_blocker(context, step, workload, plan)? {
        return step.block(context.store, plan, Blocked::new(&reason, None));
    }

    if fault::blocked(context.root, "job_retry_ready", plan.start)? {
        return Ok(());
    }

    let candidates = match placement_candidates(context.root, context.store) {
        Ok(candidates) => candidates,
        Err(error) => return step.block(context.store, plan, error.blocked()),
    };
    match context
        .store
        .start_job(run, instance.id, plan, &candidates, context.wall)
    {
        Ok(_) => Ok(()),
        Err(error) if error.is_temporary_refusal() => {
            step.block(context.store, plan, Error::from(error).blocked())
        }
        Err(error) => Err(error.into()),
    }
}

fn retry_blocker(
    context: &Context<'_>,
    step: &Step<'_>,
    workload: &Workload,
    plan: &RetryPlan,
) -> Result<Option<String>> {
    let instance = step.instance;
    if !context.store.completion_ready(instance)? {
        return Ok(Some("the previous VM still owns its storage".into()));
    }

    if !context.store.history_has_capacity(instance.id)? {
        return Ok(Some("attempt history collection is pending".into()));
    }

    if !context.store.group_launch_admitted(workload.id)? {
        return Ok(Some(
            "waiting for job-group admission or cancellation".into(),
        ));
    }

    // A retry of an attempt on a lost worker goes to another worker.
    let node = instance.worker;
    if !context.store.worker_lost(node)?
        && let Err(error) =
            require_worker(context.root, context.store, node, &[Capability::Execution])
    {
        return Ok(Some(reason::of(&error)));
    }

    if fault::blocked(context.root, "job_capacity", plan.start)? {
        return Ok(Some("replacement capacity is busy (injected)".into()));
    }

    Ok(None)
}

#[cfg(test)]
mod tests;
