use std::path::Path;

use capsid_model::{
    Category, DesiredState, Instance, ObservedState, RequestId,
    cluster::Labels,
    restart::{Control, Decision, Phase, Plan, RESET_AFTER_MS, Waiting, decision, delay_ms},
    time::BootTime,
};
use capsid_protocol::reason;
use capsid_store::ControllerStore;
use capsid_database::StoreError;
use capsid_placement::{node::Capability, Candidate};

use capsid_cluster_registry::placement::{placement_candidates, require_worker};
use capsid_controller::Context;
use capsid_worker::{management, Worker};
use capsid_fault as fault;
use capsid_error::{Error, Result};

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    let Context {
        root,
        store,
        worker,
        management,
        boot: now,
        ..
    } = context;
    let root = *root;
    let instances = store.list_instances()?;
    if instances.iter().all(|instance| {
        instance.spec.restart.is_never() || instance.desired == DesiredState::Absent
    }) {
        return Ok(());
    }

    for instance in &instances {
        if instance.spec.restart.is_never() || instance.desired == DesiredState::Absent {
            continue;
        }

        // A move brings back an instance whose volumes were lost with its
        // worker (`relocation::poll`).
        if !instance.spec.mounts.is_empty()
            && let Some(node) = instance.worker
            && store.worker_lost(node)?
        {
            continue;
        }

        advance(root, worker, store, management, instance, now)?;
    }
    Ok(())
}

fn terminated(worker: &Worker, store: &ControllerStore, instance: &Instance) -> Result<bool> {
    if instance.worker.is_some() {
        store.remote_restart_ready(instance).map_err(Error::from)
    } else {
        worker.instance_terminated(instance)
    }
}

fn admit(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    instance: &Instance,
) -> Result<Vec<Candidate>> {
    match instance.worker {
        // Placement picks another worker for an instance whose worker was
        // lost.
        Some(node) if store.worker_lost(node)? => {
            Ok(placement_candidates(store, root, &Labels::default())?)
        }
        Some(node) => {
            require_worker(store, root, node, &[Capability::Execution])?;
            let candidates = placement_candidates(store, root, &Labels::default())?;
            if !candidates.iter().any(|candidate| candidate.node == node) {
                return Err(Error::busy("the instance's worker is not available"));
            }
            Ok(candidates)
        }
        None => {
            worker.admit_restart(instance, &store.list_instances()?)?;
            Ok(Vec::new())
        }
    }
}

fn save(store: &mut ControllerStore, instance: &Instance, control: Control) -> Result<()> {
    if control == instance.restart {
        return Ok(());
    }

    store.observe_restart(instance.id, instance.attempt, &instance.restart, control)?;
    Ok(())
}

fn wait(
    store: &mut ControllerStore,
    instance: &Instance,
    plan: &Plan,
    waiting: Waiting,
) -> Result<()> {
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
    management: &management::Controller,
    instance: &Instance,
    now: &BootTime,
) -> Result<()> {
    match &instance.restart.phase {
        Phase::Watching { running_since } => {
            let control = watch(root, instance, running_since.as_ref(), now);
            if control != instance.restart {
                save(store, instance, control)?;
            }
            Ok(())
        }
        Phase::Backoff { plan, .. } => {
            let restart = Restart {
                root,
                instance,
                plan,
                now,
            };
            back_off(&restart, worker, store, management)
        }
        Phase::Disabled | Phase::Suspended | Phase::Finished | Phase::Blocked { .. } => Ok(()),
    }
}

const UNKNOWN_OUTCOME: &str = "application outcome is unknown; on-failure does not retry uncertain side effects; explicitly stop and start, or remove this instance";

fn watch(
    root: &Path,
    instance: &Instance,
    running_since: Option<&BootTime>,
    now: &BootTime,
) -> Control {
    let mut control = instance.restart.clone();
    match decision(instance.spec.restart, &instance.observed) {
        Decision::Retry => {
            control.consecutive = control.consecutive.saturating_add(1);
            let delay_ms = fault::restart_delay(root, delay_ms(control.consecutive));
            let plan = Plan {
                attempt: instance.attempt,
                previous: instance.observed.clone(),
                stop_request: RequestId::internal(),
                start_request: RequestId::internal(),
                delay_ms,
                not_before: now.after(delay_ms),
            };
            control.phase = Phase::Backoff {
                plan: Box::new(plan),
                waiting: None,
            };
        }
        Decision::BlockUnknown => {
            control.phase = Phase::Blocked {
                reason: UNKNOWN_OUTCOME.into(),
            };
        }
        Decision::Finish => control.phase = Phase::Finished,
        Decision::Keep if matches!(instance.observed, ObservedState::Running { .. }) => {
            match running_since {
                Some(since)
                    if since.boot_id == now.boot_id
                        && now.ms.saturating_sub(since.ms) >= RESET_AFTER_MS =>
                {
                    control.consecutive = 0;
                }
                Some(since) if since.boot_id == now.boot_id => {}
                _ => {
                    control.phase = Phase::Watching {
                        running_since: Some(now.clone()),
                    };
                }
            }
        }
        Decision::Keep => {}
    }
    control
}

struct Restart<'a> {
    root: &'a Path,
    instance: &'a Instance,
    plan: &'a Plan,
    now: &'a BootTime,
}

fn back_off(
    restart: &Restart<'_>,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &management::Controller,
) -> Result<()> {
    let Restart {
        root,
        instance,
        plan,
        now,
    } = *restart;
    if fault::run_blocked(root, "restart_scheduled", plan.start_request)? {
        return Ok(());
    }

    if plan.not_before.boot_id != now.boot_id {
        let mut control = instance.restart.clone();
        let mut rebased = Box::new(plan.clone());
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
        store.quiesce_restart(instance.id, plan)?;
        return Ok(());
    }

    if !plan.not_before.reached_by(now) {
        return Ok(());
    }

    if let Some(waiting) = waiting(restart, worker, store, management)? {
        return wait(store, instance, plan, waiting);
    }

    let candidates = match admit(root, worker, store, instance) {
        Ok(candidates) => candidates,
        Err(error) => {
            let reason = reason::of(&error);
            return wait(store, instance, plan, Waiting::Capacity { reason });
        }
    };
    // A remote worker checks its own retained disk when it launches.
    let ready = if instance.worker.is_some() {
        Ok(true)
    } else {
        worker.restart_ready(instance)
    };
    match ready {
        Ok(true) => {}
        Ok(false) => return Ok(()),
        Err(error) if error.category() == Category::Busy => return Ok(()),
        Err(error) => {
            let mut control = instance.restart.clone();
            control.phase = Phase::Blocked {
                reason: reason::of(&error),
            };
            return save(store, instance, control);
        }
    }

    if fault::run_blocked(root, "restart_ready", plan.start_request)? {
        return Ok(());
    }

    let started = match store.start_restart(instance.id, plan, now, &candidates) {
        Ok(started) => started,
        // Placement on the instance's worker can be full, or the worker draining.
        Err(error @ (StoreError::Busy(_) | StoreError::Conflict(_))) => {
            let reason = reason::of(&error);
            return wait(store, instance, plan, Waiting::Capacity { reason });
        }
        Err(error) => return Err(error.into()),
    };
    if started && instance.worker.is_none() {
        worker.reserve_attempt(&store.find_instance(instance.id)?)?;
        fault::point(root, "restart_committed", plan.start_request)?;
    }
    Ok(())
}

fn waiting(
    restart: &Restart<'_>,
    worker: &Worker,
    store: &ControllerStore,
    management: &management::Controller,
) -> Result<Option<Waiting>> {
    let instance = restart.instance;
    if management.busy(instance.id) {
        return Ok(Some(Waiting::Management));
    }

    if !terminated(worker, store, instance)? {
        return Ok(Some(Waiting::Termination));
    }

    if !store.history_has_capacity(instance.id)? {
        return Ok(Some(Waiting::History));
    }
    Ok(None)
}
