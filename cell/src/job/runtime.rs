//! Observe finite outcomes; retry only a persisted, explicitly authorized plan.

use super::{Outcome, RetryPlan, Run, Settings, State};
use crate::{
    domain::{DesiredState, ObservedState, RequestId, StartupStage},
    host, management,
    runs::RunError,
    store::{ControllerStore, StoreError},
    worker::Worker,
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use std::{io, path::Path};

fn write(store: &mut ControllerStore, run: &Run, state: State) -> Result<(), StoreError> {
    let mut next = run.clone();
    next.state = state;
    store.observe_job(run, &next)?;
    Ok(())
}
fn finish(
    store: &mut ControllerStore,
    run: &Run,
    instance: &crate::domain::Instance,
    result: Outcome,
    settings: &Settings,
    now: &crate::restart::BootTime,
) -> Result<(), StoreError> {
    if settings.permits_retry(&result, run.attempts)
        && !store.manually_stopped(instance)?
        && instance.desired != DesiredState::Absent
    {
        let delay_ms = settings.delay_ms(run.attempts);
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
                not_before: now.after(delay_ms),
            }),
            blocked: None,
        };
        store.observe_job(run, &next)?;
    } else {
        write(store, run, State::Finished { result })?;
    }
    Ok(())
}
fn blocked(
    store: &mut ControllerStore,
    run: &Run,
    plan: &RetryPlan,
    reason: &str,
) -> Result<(), StoreError> {
    write(
        store,
        run,
        State::Retrying {
            plan: Box::new(plan.clone()),
            blocked: Some(reason.chars().take(8192).collect()),
        },
    )
}

fn terminated(
    worker: &Worker,
    store: &ControllerStore,
    instance: &crate::domain::Instance,
) -> Result<bool, RunError> {
    if instance.worker.is_some() {
        Ok(store.remote_completion_ready(instance)?)
    } else {
        Ok(worker.instance_terminated(instance)?)
    }
}

pub(crate) fn poll_all(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &management::Jobs,
) -> Result<(), RunError> {
    for workload in store.dispatch_workloads()? {
        if workload.job.is_some()
            && !matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        {
            poll(root, worker, store, management, &workload)?;
        }
    }
    Ok(())
}

fn poll(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &management::Jobs,
    workload: &Workload,
) -> Result<(), RunError> {
    poll_at(
        root,
        worker,
        store,
        management,
        workload,
        &host::boot_time()?,
    )
}

fn poll_at(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &management::Jobs,
    workload: &Workload,
    now: &crate::restart::BootTime,
) -> Result<(), RunError> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let run = store.job_run(&workload.id.to_string(), id)?;
    if matches!(run.state, State::Finished { .. }) {
        return Ok(());
    }
    let revision = store.workload_revision(run.revision)?;
    let settings = revision.spec.job.unwrap_or_default();
    let replica = workload
        .job_replica()
        .ok_or_else(|| io::Error::other("finite job has no unique replica allocation"))?;
    let creation = store.creation(replica.run_request)?;
    let Some(creation) = creation else {
        if let WorkloadState::Failed { reason } = &replica.state {
            write(
                store,
                &run,
                State::Finished {
                    result: Outcome::Failed {
                        code: None,
                        attempt: None,
                        reason: reason.clone(),
                    },
                },
            )?;
        }
        return Ok(());
    };
    let instance = creation.instance;
    match &run.state {
        State::Pending => {
            if !matches!(replica.state, WorkloadState::Bound { .. }) {
                return Ok(());
            }
            write(
                store,
                &run,
                State::Preparing {
                    attempt: instance.attempt,
                },
            )?;
        }
        State::Preparing { attempt } => {
            if *attempt != instance.attempt {
                return Err(io::Error::other("job preparation no longer owns its attempt").into());
            }
            if store.manually_stopped(&instance)? || instance.desired == DesiredState::Absent {
                write(
                    store,
                    &run,
                    State::Stopping {
                        attempt: *attempt,
                        stop: RequestId::internal(),
                        timed_out: false,
                    },
                )?;
                return Ok(());
            }
            let loss = instance
                .worker
                .map(|node| store.worker_unavailable(node))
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
                .ok_or_else(|| StoreError::Conflict("job attempt counter exhausted".into()))?;
            next.state = if let Some(loss) = loss {
                next.unavailability = Some(crate::failure::Uncertainty {
                    attempt: *attempt,
                    loss,
                });
                State::Unknown {
                    attempt: *attempt,
                    reason:
                        "worker unavailable; execution and application outcome remain uncertain"
                            .into(),
                    started: now.clone(),
                }
            } else if let ObservedState::Unknown { reason } = &instance.observed {
                State::Unknown {
                    attempt: *attempt,
                    reason: reason.clone(),
                    started: now.clone(),
                }
            } else {
                State::Watching {
                    attempt: *attempt,
                    started: now.clone(),
                }
            };
            store.observe_job(&run, &next)?;
        }
        State::Watching { attempt, started }
        | State::Unknown {
            attempt, started, ..
        } => {
            if *attempt != instance.attempt {
                return Err(io::Error::other(
                    "finite job attempt changed outside its managed retry",
                )
                .into());
            }
            if matches!(run.state, State::Watching { .. })
                && (store.manually_stopped(&instance)? || instance.desired == DesiredState::Absent)
            {
                write(
                    store,
                    &run,
                    State::Stopping {
                        attempt: *attempt,
                        stop: RequestId::internal(),
                        timed_out: false,
                    },
                )?;
                return Ok(());
            }
            if let Some(result) = super::known(&instance) {
                if !terminated(worker, store, &instance)? {
                    return Ok(());
                }
                finish(store, &run, &instance, result, &settings, now)?;
                return Ok(());
            }
            if let Some(node) = instance.worker
                && let Some(loss) = store.worker_unavailable(node)?
            {
                let mut next = run.clone();
                next.unavailability = Some(crate::failure::Uncertainty {
                    attempt: *attempt,
                    loss,
                });
                next.state = State::Unknown {
                    attempt: *attempt,
                    reason:
                        "worker unavailable; execution and application outcome remain uncertain"
                            .into(),
                    started: started.clone(),
                };
                store.observe_job(&run, &next)?;
                return Ok(());
            }
            if run
                .unavailability
                .as_ref()
                .is_some_and(|u| u.attempt == *attempt)
                && matches!(run.state, State::Unknown { .. })
            {
                return Ok(());
            }
            if let ObservedState::Unknown { reason } = &instance.observed {
                write(
                    store,
                    &run,
                    State::Unknown {
                        attempt: *attempt,
                        reason: reason.clone(),
                        started: started.clone(),
                    },
                )?;
                return Ok(());
            }
            if matches!(run.state, State::Unknown { .. }) {
                if matches!(instance.observed, ObservedState::Running { .. })
                    && started.boot_id == now.boot_id
                {
                    write(
                        store,
                        &run,
                        State::Watching {
                            attempt: *attempt,
                            started: started.clone(),
                        },
                    )?;
                }
                return Ok(());
            }
            if store.manually_stopped(&instance)? || instance.desired == DesiredState::Absent {
                write(
                    store,
                    &run,
                    State::Stopping {
                        attempt: *attempt,
                        stop: RequestId::internal(),
                        timed_out: false,
                    },
                )?;
            } else if started.boot_id != now.boot_id
                || matches!(instance.observed, ObservedState::Stopped { outcome: None })
            {
                write(store,&run,State::Unknown { attempt:*attempt,reason:"job execution stopped without an observed result; retry requires explicit acknowledgement".into(),started:started.clone() })?;
            } else if settings
                .timeout_ms
                .is_some_and(|timeout| started.after(timeout).reached_by(now))
            {
                write(
                    store,
                    &run,
                    State::Stopping {
                        attempt: *attempt,
                        stop: RequestId::internal(),
                        timed_out: true,
                    },
                )?;
            }
        }
        State::Stopping {
            attempt,
            stop,
            timed_out,
        } => {
            if *attempt != instance.attempt {
                return Err(io::Error::other("job stop no longer owns its attempt").into());
            }
            let manual = store.manually_stopped(&instance)?;
            if instance.desired == DesiredState::Running {
                store.stop_job(&run, instance.id, *stop)?;
                return Ok(());
            }
            if !terminated(worker, store, &instance)? {
                if instance.desired != DesiredState::Absent {
                    store.stop_job(&run, instance.id, *stop)?;
                }
                if manual && *timed_out {
                    write(
                        store,
                        &run,
                        State::Stopping {
                            attempt: *attempt,
                            stop: *stop,
                            timed_out: false,
                        },
                    )?;
                }
                return Ok(());
            }
            let result = if *timed_out && !manual {
                Outcome::TimedOut {
                    attempt: *attempt,
                    observed: instance.observed.clone(),
                }
            } else {
                Outcome::Cancelled {
                    attempt: Some(*attempt),
                }
            };
            finish(store, &run, &instance, result, &settings, now)?;
        }
        State::Retrying { plan, .. } => {
            if instance.attempt != plan.attempt {
                return Err(
                    io::Error::other("job retry no longer owns its previous attempt").into(),
                );
            }
            if instance.desired == DesiredState::Absent
                || instance.operation != plan.accepted_operation
                    && store.manually_stopped(&instance)?
            {
                write(
                    store,
                    &run,
                    State::Stopping {
                        attempt: instance.attempt,
                        stop: plan.stop,
                        timed_out: false,
                    },
                )?;
                return Ok(());
            }
            if plan.not_before.boot_id != now.boot_id {
                let mut rebased = plan.clone();
                rebased.not_before = now.after(plan.delay_ms);
                write(
                    store,
                    &run,
                    State::Retrying {
                        plan: rebased,
                        blocked: None,
                    },
                )?;
                return Ok(());
            }
            if !plan.not_before.reached_by(now) {
                return Ok(());
            }
            if crate::fault::run_blocked(root, "job_retry_scheduled", plan.start)? {
                return Ok(());
            }
            if !matches!(
                instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) {
                store.stop_job(&run, instance.id, plan.stop)?;
                return blocked(store, &run, plan, "previous execution is being stopped")
                    .map_err(RunError::from);
            }
            if !terminated(worker, store, &instance)? || management.busy(instance.id) {
                return blocked(
                    store,
                    &run,
                    plan,
                    "previous VM or management work still owns storage",
                )
                .map_err(RunError::from);
            }
            if !store.history_has_capacity(instance.id)? {
                return blocked(store, &run, plan, "attempt history collection is pending")
                    .map_err(RunError::from);
            }
            if !store.group_launch_admitted(workload.id)? {
                return blocked(
                    store,
                    &run,
                    plan,
                    "waiting for job-group admission or cancellation",
                )
                .map_err(RunError::from);
            }
            let restart = if let Some(node) = instance.worker {
                crate::cluster::require_job_worker(root, node).map(|()| true)
            } else {
                worker.restart_ready(&instance)
            };
            match restart {
                Ok(true) => {}
                Ok(false) => {
                    return blocked(store, &run, plan, "retained storage is not ready")
                        .map_err(RunError::from);
                }
                Err(error) => {
                    return blocked(store, &run, plan, &error.to_string()).map_err(RunError::from);
                }
            }
            if crate::fault::run_blocked(root, "job_capacity", plan.start)? {
                return blocked(store, &run, plan, "replacement capacity is busy (injected)")
                    .map_err(RunError::from);
            }
            if instance.worker.is_none()
                && let Err(error) = worker.admit_restart(&instance, &store.list()?)
            {
                return blocked(store, &run, plan, &error.to_string()).map_err(RunError::from);
            }
            if crate::fault::run_blocked(root, "job_retry_ready", plan.start)? {
                return Ok(());
            }
            let candidates = if instance.worker.is_some() {
                match crate::cluster::placement_candidates(root, &std::collections::BTreeMap::new())
                {
                    Ok(candidates) => candidates,
                    Err(error) => {
                        return blocked(store, &run, plan, &error.to_string())
                            .map_err(RunError::from);
                    }
                }
            } else {
                Vec::new()
            };
            match store.start_job(&run, instance.id, plan, now, &candidates) {
                Ok(started) => {
                    if started && instance.worker.is_none() {
                        worker.reserve_attempt(&store.get(&instance.id.to_string())?)?;
                    }
                }
                Err(error @ StoreError::Busy(_)) => {
                    return blocked(store, &run, plan, &error.to_string()).map_err(RunError::from);
                }
                Err(error) => return Err(error.into()),
            }
        }
        State::Finished { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests;
