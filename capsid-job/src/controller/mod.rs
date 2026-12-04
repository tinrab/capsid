use capsid_database::StoreError;
use capsid_model::{
    AttemptId, DesiredState, Instance, ObservedState, RequestId, StartupStage,
    cluster::Labels,
    failure::{Retirement, Uncertainty},
    job::{Outcome, RetryPlan, Run, Settings, State, schedule::Concurrency},
    time::BootTime,
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use capsid_placement::node::Capability;
use capsid_protocol::reason;
use capsid_store::ControllerStore;

use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;

struct Step<'a> {
    run: &'a Run,
    instance: &'a Instance,
    settings: &'a Settings,
    // A due run of a schedule with `concurrency = "replace"` waits for this one.
    replaced: bool,
}

impl Step<'_> {
    fn write(&self, store: &mut ControllerStore, state: State) -> Result<()> {
        let mut next = self.run.clone();
        next.state = state;
        store.observe_job(self.run, &next)?;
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
        )
    }

    fn stop_requested(&self, store: &ControllerStore) -> Result<bool> {
        Ok(store.manually_stopped(self.instance)? || self.instance.desired == DesiredState::Absent)
    }

    fn lose_worker(
        &self,
        store: &mut ControllerStore,
        attempt: AttemptId,
        loss: Retirement,
        started: BootTime,
    ) -> Result<()> {
        let mut next = self.run.clone();
        next.unavailability = Some(Uncertainty { attempt, loss });
        next.state = State::Unknown {
            attempt,
            reason: WORKER_UNAVAILABLE.into(),
            started,
        };
        store.observe_job(self.run, &next)?;
        Ok(())
    }

    fn finish(&self, context: &mut Context<'_>, result: Outcome) -> Result<()> {
        let (run, instance) = (self.run, self.instance);
        if !self.settings.permits_retry(&result, run.attempts)
            || context.store.manually_stopped(instance)?
            || instance.desired == DesiredState::Absent
        {
            return self.write(context.store, State::Finished { result });
        }

        let delay_ms = self.settings.delay_ms(run.attempts);
        let mut next = run.clone();
        next.last_failure = Some(result);
        next.state = State::Retrying {
            plan: Box::new(RetryPlan {
                attempt: instance.attempt,
                previous: instance.observed.clone(),
                accepted_operation: instance.operation,
                stop: RequestId::internal(),
                start: RequestId::internal(),
                delay_ms,
                not_before: context.boot.after(delay_ms),
            }),
            blocked: None,
        };
        context.store.observe_job(run, &next)?;
        Ok(())
    }

    fn block(&self, store: &mut ControllerStore, plan: &RetryPlan, reason: &str) -> Result<()> {
        self.write(
            store,
            State::Retrying {
                plan: Box::new(plan.clone()),
                blocked: Some(reason::truncate(reason)),
            },
        )
    }
}

const WORKER_UNAVAILABLE: &str =
    "worker unavailable; execution and application outcome remain uncertain";

fn terminated(context: &Context<'_>, instance: &Instance) -> Result<bool> {
    if instance.worker.is_some() {
        Ok(context.store.remote_completion_ready(instance)?)
    } else {
        Ok(context.worker.instance_terminated(instance)?)
    }
}

fn owned(attempt: AttemptId, instance: &Instance, message: &'static str) -> Result<()> {
    if attempt == instance.attempt {
        Ok(())
    } else {
        Err(Error::conflict(message))
    }
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for workload in context.store.dispatch_workloads()? {
        if workload.job.is_some()
            && !matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        {
            context
                .store
                .schedule_job(workload.id, context.wall, &context.boot)?;
            let workload = context.store.find_workload(workload.id)?;
            poll_workload(context, &workload)?;
        }
    }
    Ok(())
}

fn poll_workload(context: &mut Context<'_>, workload: &Workload) -> Result<()> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let store = &mut *context.store;
    let run = store.find_job_run(&workload.id.to_string(), id)?;
    if matches!(run.state, State::Finished { .. }) {
        return Ok(());
    }

    let revision = store.find_workload_revision(run.revision)?;
    let settings = revision.spec.job.unwrap_or_default();
    let replica = workload
        .job_replica()
        .ok_or_else(|| Error::internal("finite job has no unique replica allocation"))?;
    let Some(creation) = store.get_creation(replica.run_request)? else {
        if let WorkloadState::Failed { reason } = &replica.state {
            let result = Outcome::Failed {
                code: None,
                attempt: None,
                reason: reason.clone(),
            };
            let mut next = run.clone();
            next.state = State::Finished { result };
            store.observe_job(&run, &next)?;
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
            step.write(context.store, State::Preparing { attempt })
        }
        State::Preparing { attempt } => prepare(context, &step, *attempt),
        State::Watching { attempt, started } => watch(context, &step, *attempt, started),
        State::Unknown {
            attempt, started, ..
        } => observe_unknown(context, &step, *attempt, started),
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

    let loss = instance
        .worker
        .map(|node| context.store.worker_unavailable(node))
        .transpose()?
        .flatten();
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
    // application execution. Charge it once; uncertainty never selects a retry.
    let mut next = run.clone();
    next.attempts = next
        .attempts
        .checked_add(1)
        .ok_or_else(|| Error::conflict("job attempt counter exhausted"))?;
    let started = context.boot.clone();
    next.state = if let Some(loss) = loss {
        next.unavailability = Some(Uncertainty { attempt, loss });
        State::Unknown {
            attempt,
            reason: WORKER_UNAVAILABLE.into(),
            started,
        }
    } else if let ObservedState::Unknown { reason } = &instance.observed {
        State::Unknown {
            attempt,
            reason: reason.clone(),
            started,
        }
    } else {
        State::Watching { attempt, started }
    };
    context.store.observe_job(run, &next)?;
    Ok(())
}

// Shared by watching and unknown runs: a known result finishes the run, and a
// lost worker or an unknown observation moves it to unknown. Returns whether
// the run was handled.
fn observe_execution(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    started: &BootTime,
) -> Result<bool> {
    let (run, instance) = (step.run, step.instance);
    if let Some(result) = capsid_model::job::known(instance) {
        if terminated(context, instance)? {
            step.finish(context, result)?;
        }
        return Ok(true);
    }

    if let Some(node) = instance.worker
        && let Some(loss) = context.store.worker_unavailable(node)?
    {
        step.lose_worker(context.store, attempt, loss, started.clone())?;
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
                started: started.clone(),
            },
        )?;
        return Ok(true);
    }
    Ok(false)
}

fn watch(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    started: &BootTime,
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

    if observe_execution(context, step, attempt, started)? {
        return Ok(());
    }

    if started.boot_id != context.boot.boot_id
        || matches!(instance.observed, ObservedState::Stopped { outcome: None })
    {
        let reason = "job execution stopped without an observed result; retry requires explicit acknowledgement";
        return step.write(
            context.store,
            State::Unknown {
                attempt,
                reason: reason.into(),
                started: started.clone(),
            },
        );
    }

    if step
        .settings
        .timeout_ms
        .is_some_and(|timeout| started.after(timeout).reached_by(&context.boot))
    {
        return step.write(
            context.store,
            State::Stopping {
                attempt,
                stop: RequestId::internal(),
                timed_out: true,
            },
        );
    }
    Ok(())
}

fn observe_unknown(
    context: &mut Context<'_>,
    step: &Step<'_>,
    attempt: AttemptId,
    started: &BootTime,
) -> Result<()> {
    owned(
        attempt,
        step.instance,
        "finite job attempt changed outside its managed retry",
    )?;
    if observe_execution(context, step, attempt, started)? {
        return Ok(());
    }

    if matches!(step.instance.observed, ObservedState::Running { .. })
        && started.boot_id == context.boot.boot_id
    {
        let started = started.clone();
        step.write(context.store, State::Watching { attempt, started })?;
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
        context.store.stop_job(run, instance.id, stop)?;
        return Ok(());
    }

    if !terminated(context, instance)? {
        if instance.desired != DesiredState::Absent {
            context.store.stop_job(run, instance.id, stop)?;
        }

        if manual && timed_out {
            let state = State::Stopping {
                attempt,
                stop,
                timed_out: false,
            };
            step.write(context.store, state)?;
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
        return step.write(context.store, state);
    }

    if plan.not_before.boot_id != context.boot.boot_id {
        let mut rebased = plan.clone();
        rebased.not_before = context.boot.after(plan.delay_ms);
        let state = State::Retrying {
            plan: Box::new(rebased),
            blocked: None,
        };
        return step.write(context.store, state);
    }

    if !plan.not_before.reached_by(&context.boot)
        || fault::run_blocked(context.root, "job_retry_scheduled", plan.start)?
    {
        return Ok(());
    }

    if !matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    ) {
        context.store.stop_job(run, instance.id, plan.stop)?;
        return step.block(context.store, plan, "previous execution is being stopped");
    }

    if let Some(reason) = retry_blocker(context, step, workload, plan)? {
        return step.block(context.store, plan, &reason);
    }

    if fault::run_blocked(context.root, "job_retry_ready", plan.start)? {
        return Ok(());
    }

    let candidates = if instance.worker.is_some() {
        match capsid_cluster_registry::placement::placement_candidates(
            context.store,
            context.root,
            &Labels::default(),
        ) {
            Ok(candidates) => candidates,
            Err(error) => return step.block(context.store, plan, &reason::of(&error)),
        }
    } else {
        Vec::new()
    };
    match context
        .store
        .start_job(run, instance.id, plan, &context.boot, &candidates)
    {
        Ok(true) if instance.worker.is_none() => {
            let started = context.store.find_instance(instance.id)?;
            context.worker.reserve_attempt(&started)?;
            Ok(())
        }
        Ok(_) => Ok(()),
        Err(error @ StoreError::Busy(_)) => step.block(context.store, plan, &reason::of(&error)),
        Err(error) => Err(error.into()),
    }
}

fn retry_blocker(
    context: &mut Context<'_>,
    step: &Step<'_>,
    workload: &Workload,
    plan: &RetryPlan,
) -> Result<Option<String>> {
    let instance = step.instance;
    if !terminated(context, instance)? || context.management.busy(instance.id) {
        return Ok(Some(
            "previous VM or management work still owns storage".into(),
        ));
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
    let restart = if let Some(node) = instance.worker {
        if context.store.worker_lost(node)? {
            Ok(true)
        } else {
            capsid_cluster_registry::placement::require_worker(
                context.store,
                context.root,
                node,
                &[Capability::Execution],
            )
            .map(|_| true)
        }
    } else {
        context.worker.restart_ready(instance)
    };
    match restart {
        Ok(true) => {}
        Ok(false) => return Ok(Some("retained storage is not ready".into())),
        Err(error) => return Ok(Some(reason::of(&error))),
    }

    if fault::run_blocked(context.root, "job_capacity", plan.start)? {
        return Ok(Some("replacement capacity is busy (injected)".into()));
    }

    if instance.worker.is_none() {
        let instances = context.store.list_instances()?;
        if let Err(error) = context.worker.admit_restart(instance, &instances) {
            return Ok(Some(reason::of(&error)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
