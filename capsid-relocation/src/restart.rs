use std::path::Path;

use capsid_cluster_registry::placement::{placement_candidates, require_worker};
use capsid_controller::Context;
use capsid_database::StoreError;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    Category, DesiredState, Instance, ObservedState, RequestId,
    cluster::Labels,
    restart::{Control, Decision, Phase, Plan, RESET_AFTER_MS, Waiting, decision, delay_ms},
    time::BootTime,
};
use capsid_placement::{Candidate, node::Capability};
use capsid_protocol::reason;
use capsid_store::ControllerStore;

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    let instances = context.store.all_instances()?;
    for instance in &instances {
        if instance.spec.restart.is_never() || instance.desired == DesiredState::Absent {
            continue;
        }

        // A move brings back an instance whose volumes were lost with its
        // worker (`relocation::poll`).
        if !instance.spec.mounts.is_empty()
            && let Some(node) = instance.worker
            && context.store.worker_lost(node)?
        {
            continue;
        }

        advance(context, instance)?;
    }
    Ok(())
}

fn admit(context: &Context<'_>, instance: &Instance) -> Result<Vec<Candidate>> {
    let (store, root) = (&*context.store, context.root);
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
            context
                .worker
                .admit_restart(instance, &store.all_instances()?)?;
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

fn advance(context: &mut Context<'_>, instance: &Instance) -> Result<()> {
    match &instance.restart.phase {
        Phase::Watching { running_since } => {
            let control = watch(
                context.root,
                instance,
                running_since.as_ref(),
                &context.boot,
            );
            save(context.store, instance, control)
        }
        Phase::Backoff { plan, .. } => back_off(context, instance, plan),
        Phase::Disabled | Phase::Suspended | Phase::Finished | Phase::Blocked { .. } => Ok(()),
    }
}

const UNKNOWN_OUTCOME: &str = "application outcome is unknown; on-failure does not retry uncertain side effects; explicitly stop and start, or remove this instance";

fn watch(
    root: &Path,
    instance: &Instance,
    running_since: Option<&BootTime>,
    boot: &BootTime,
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
                not_before: boot.after(delay_ms),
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
                    if since.boot_id == boot.boot_id
                        && boot.ms.saturating_sub(since.ms) >= RESET_AFTER_MS =>
                {
                    control.consecutive = 0;
                }
                Some(since) if since.boot_id == boot.boot_id => {}
                _ => {
                    control.phase = Phase::Watching {
                        running_since: Some(boot.clone()),
                    };
                }
            }
        }
        Decision::Keep => {}
    }
    control
}

fn back_off(context: &mut Context<'_>, instance: &Instance, plan: &Plan) -> Result<()> {
    if fault::run_blocked(context.root, "restart_scheduled", plan.start_request)? {
        return Ok(());
    }

    if plan.not_before.boot_id != context.boot.boot_id {
        let mut control = instance.restart.clone();
        let mut rebased = Box::new(plan.clone());
        rebased.not_before = context.boot.after(plan.delay_ms);
        control.phase = Phase::Backoff {
            plan: rebased,
            waiting: None,
        };
        return save(context.store, instance, control);
    }

    if matches!(instance.observed, ObservedState::Unknown { .. })
        && instance.desired == DesiredState::Running
        && !context.instance_terminated(instance)?
    {
        context.store.quiesce_restart(instance.id, plan)?;
        return Ok(());
    }

    if !plan.not_before.reached_by(&context.boot) {
        return Ok(());
    }

    if let Some(waiting) = waiting(context, instance)? {
        return wait(context.store, instance, plan, waiting);
    }

    let candidates = match admit(context, instance) {
        Ok(candidates) => candidates,
        Err(error) => {
            let reason = reason::of(&error);
            return wait(context.store, instance, plan, Waiting::Capacity { reason });
        }
    };
    // A remote worker checks its own retained disk when it launches.
    let ready = if instance.worker.is_some() {
        Ok(true)
    } else {
        context.worker.restart_ready(instance)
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
            return save(context.store, instance, control);
        }
    }

    if fault::run_blocked(context.root, "restart_ready", plan.start_request)? {
        return Ok(());
    }

    let placed = context
        .store
        .start_restart(instance.id, plan, &context.boot, &candidates);
    let started = match placed {
        Ok(started) => started,
        // Placement on the instance's worker can be full, or the worker draining.
        Err(
            error @ (StoreError::Busy(_)
            | StoreError::Unplaced(_)
            | StoreError::QuotaExceeded(_)
            | StoreError::Conflict(_)),
        ) => {
            let reason = reason::of(&error);
            return wait(context.store, instance, plan, Waiting::Capacity { reason });
        }
        Err(error) => return Err(error.into()),
    };
    if started && instance.worker.is_none() {
        let restarted = context.store.find_instance(instance.id)?;
        context.reserve_committed(&restarted);
        fault::point(context.root, "restart_committed", plan.start_request)?;
    }
    Ok(())
}

fn waiting(context: &Context<'_>, instance: &Instance) -> Result<Option<Waiting>> {
    if context.management.busy(instance.id) {
        return Ok(Some(Waiting::Management));
    }

    if !context.instance_terminated(instance)? {
        return Ok(Some(Waiting::Termination));
    }

    if !context.store.history_has_capacity(instance.id)? {
        return Ok(Some(Waiting::History));
    }
    Ok(None)
}
