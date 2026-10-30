//! Policy decisions reuse ordinary start admission, disk fencing, and supervision.
//!
//! A remote instance restarts on the worker that ran it, once that worker
//! reports the previous attempt terminated and its resources are released. An
//! unreachable worker never proves termination, so the plan waits; moving a
//! service elsewhere belongs to cluster failover.

use std::{collections::BTreeMap, io, path::Path};

use crate::{
    cluster::{placement_candidates, require_worker},
    domain::{DesiredState, Instance, ObservedState, RequestId},
    host, management,
    placement::Candidate,
    store::{ControllerStore, StoreError},
    worker::Worker,
};

use super::{
    BootTime, Control, Decision, Phase, Plan, RESET_AFTER_MS, Waiting, decision, delay_ms,
};

pub(crate) fn poll(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &management::Jobs,
) -> io::Result<()> {
    let now = host::boot_time()?;
    let instances = store.list().map_err(io::Error::other)?;
    if instances.iter().all(|instance| {
        instance.spec.restart.is_never() || instance.desired == DesiredState::Absent
    }) {
        return Ok(());
    }
    for instance in &instances {
        if instance.spec.restart.is_never() || instance.desired == DesiredState::Absent {
            continue;
        }
        advance(root, worker, store, management, instance, &now)?;
    }
    Ok(())
}

/// Whether the attempt's VM and resources are released: from the local
/// worker journal, or from the remote worker's reported cleanup.
fn terminated(worker: &Worker, store: &ControllerStore, instance: &Instance) -> io::Result<bool> {
    if instance.worker.is_some() {
        store
            .remote_restart_ready(instance)
            .map_err(io::Error::other)
    } else {
        worker.instance_terminated(instance)
    }
}

/// Check that a restart fits: on this host's capacity, or on the instance's
/// own worker. Remote placement is checked again when the start commits.
fn admit(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    instance: &Instance,
) -> io::Result<Vec<Candidate>> {
    match instance.worker {
        Some(node) => {
            require_worker(root, node)?;
            let candidates = placement_candidates(root, &BTreeMap::new())?;
            if !candidates.iter().any(|candidate| candidate.node == node) {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "the instance's worker is not available",
                ));
            }
            Ok(candidates)
        }
        None => {
            worker.admit_restart(instance, &store.list().map_err(io::Error::other)?)?;
            Ok(Vec::new())
        }
    }
}

fn save(store: &mut ControllerStore, instance: &Instance, control: Control) -> io::Result<()> {
    if control == instance.restart {
        return Ok(());
    }
    store
        .observe_restart(instance.id, instance.attempt, &instance.restart, control)
        .map_err(io::Error::other)?;
    Ok(())
}

fn wait(
    store: &mut ControllerStore,
    instance: &Instance,
    plan: &Plan,
    waiting: Waiting,
) -> io::Result<()> {
    let mut control = instance.restart.clone();
    control.phase = Phase::Backoff {
        plan: Box::new(plan.clone()),
        waiting: Some(waiting),
    };
    save(store, instance, control)
}

fn advance(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &management::Jobs,
    instance: &Instance,
    now: &BootTime,
) -> io::Result<()> {
    match &instance.restart.phase {
        Phase::Watching { running_since } => {
            let mut control = instance.restart.clone();
            match decision(instance.spec.restart, &instance.observed) {
                Decision::Retry => {
                    control.consecutive = control.consecutive.saturating_add(1);
                    let delay_ms = crate::fault::restart_delay(root, delay_ms(control.consecutive));
                    control.phase = Phase::Backoff { plan: Box::new(Plan {
                        attempt: instance.attempt, previous: instance.observed.clone(),
                        stop_request: RequestId::internal(), start_request: RequestId::internal(), delay_ms,
                        not_before: now.after(delay_ms),
                    }), waiting: None };
                }
                Decision::BlockUnknown => control.phase = Phase::Blocked { reason: "application outcome is unknown; on-failure does not retry uncertain side effects; explicitly stop and start, or remove this instance".into() },
                Decision::Finish => control.phase = Phase::Finished,
                Decision::Keep if matches!(instance.observed, ObservedState::Running { .. }) => {
                    if let Some(since) = running_since {
                        if since.boot_id == now.boot_id && now.millis.saturating_sub(since.millis) >= RESET_AFTER_MS {
                            control.consecutive = 0;
                        } else if since.boot_id != now.boot_id {
                            control.phase = Phase::Watching { running_since: Some(now.clone()) };
                        }
                    } else {
                        control.phase = Phase::Watching { running_since: Some(now.clone()) };
                    }
                }
                Decision::Keep => {},
            }
            if control != instance.restart {
                save(store, instance, control)?;
            }
        }
        Phase::Backoff { plan, .. } => {
            if crate::fault::run_blocked(root, "restart_scheduled", plan.start_request)? {
                return Ok(());
            }
            if plan.not_before.boot_id != now.boot_id {
                let mut control = instance.restart.clone();
                let mut rebased = plan.clone();
                rebased.not_before = now.after(plan.delay_ms);
                control.phase = Phase::Backoff {
                    plan: rebased,
                    waiting: None,
                };
                return save(store, instance, control);
            }
            if matches!(instance.observed, ObservedState::Unknown { .. })
                && instance.desired == DesiredState::Running
                && !terminated(worker, store, instance)?
            {
                store
                    .quiesce_restart(instance.id, plan)
                    .map_err(io::Error::other)?;
                return Ok(());
            }
            if !plan.not_before.reached_by(now) {
                return Ok(());
            }
            if management.busy(instance.id) {
                return wait(store, instance, plan, Waiting::Management);
            }
            if !terminated(worker, store, instance)? {
                return wait(store, instance, plan, Waiting::Termination);
            }
            if !store
                .history_has_capacity(instance.id)
                .map_err(io::Error::other)?
            {
                return wait(store, instance, plan, Waiting::History);
            }
            let candidates = match admit(root, worker, store, instance) {
                Ok(candidates) => candidates,
                Err(error) => {
                    return wait(
                        store,
                        instance,
                        plan,
                        Waiting::Capacity {
                            reason: error.to_string().chars().take(8192).collect(),
                        },
                    );
                }
            };
            // A remote worker checks its own retained disk when it launches.
            let ready = if instance.worker.is_some() {
                Ok(true)
            } else {
                worker.restart_ready(instance)
            };
            match ready {
                Ok(false) => return Ok(()),
                Ok(true) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => {
                    let mut control = instance.restart.clone();
                    control.phase = Phase::Blocked {
                        reason: error.to_string().chars().take(8192).collect(),
                    };
                    return save(store, instance, control);
                }
            }
            if crate::fault::run_blocked(root, "restart_ready", plan.start_request)? {
                return Ok(());
            }
            let started = match store.start_restart(instance.id, plan, now, &candidates) {
                Ok(started) => started,
                // Placement on the instance's worker can be full, or the worker draining.
                Err(error @ (StoreError::Busy(_) | StoreError::Conflict(_))) => {
                    return wait(
                        store,
                        instance,
                        plan,
                        Waiting::Capacity {
                            reason: error.to_string().chars().take(8192).collect(),
                        },
                    );
                }
                Err(error) => return Err(io::Error::other(error)),
            };
            if started && instance.worker.is_none() {
                worker.reserve_attempt(
                    &store
                        .get(&instance.id.to_string())
                        .map_err(io::Error::other)?,
                )?;
                crate::fault::checkpoint(root, "restart_committed", plan.start_request)?;
            }
        }
        Phase::Disabled | Phase::Suspended | Phase::Finished | Phase::Blocked { .. } => {}
    }
    Ok(())
}
