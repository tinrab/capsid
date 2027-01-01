use std::time::Duration;

use capsid_cluster_registry::placement::{placement_candidates, require_worker};
use capsid_controller::Context;
use capsid_core::{Category, millis};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, ObservedState, RequestId,
    fault::{InstanceAction, InstanceFault},
    restart::{Control, Decision, Phase, Plan, RESET_AFTER_MS, Waiting, decision, delay_ms},
    time::UnixMillis,
};
use capsid_placement::{Candidate, node::Capability};
use capsid_protocol::reason;
use capsid_store::ControllerStore;

const UNKNOWN_OUTCOME: &str = "application outcome is unknown; on-failure does not retry uncertain side effects; explicitly stop and start, or remove this instance";

// Looks at the instances that ended, and in a sweep also at the running ones,
// whose failures are forgotten after a while.
pub fn poll(context: &mut Context<'_>, sweep: bool) -> Result<()> {
    let instances = if sweep {
        context.store.list_all_instances()?
    } else {
        context.store.list_ended_instances()?
    };
    for instance in &instances {
        if instance.restart.phase == Phase::Disabled || instance.desired == DesiredState::Absent {
            continue;
        }

        // A move brings back an instance whose volumes were lost with its
        // worker (`relocation::sweep`).
        if !instance.spec.mounts.is_empty() && context.store.worker_lost(instance.worker)? {
            continue;
        }

        if context.store.resumes_saved(instance)? {
            continue;
        }

        // Another replica takes its place.
        if matches!(
            instance.fault,
            Some(InstanceFault {
                action: InstanceAction::LoseVolumes { .. },
                ..
            })
        ) {
            continue;
        }

        let advanced = advance(context, instance);
        context
            .failures
            .isolate("restart of instance", instance.id, advanced)?;
    }
    Ok(())
}

fn admit(context: &Context<'_>, instance: &Instance) -> Result<Vec<Candidate>> {
    let (store, root) = (&*context.store, context.root);
    let node = instance.worker;
    // Placement picks another worker for an instance whose worker was lost.
    if store.worker_lost(node)? {
        return placement_candidates(root, store);
    }

    require_worker(root, store, node, &[Capability::Execution])?;
    let candidates = placement_candidates(root, store)?;
    if !candidates.iter().any(|candidate| candidate.node == node) {
        return Err(Error::busy("the instance's worker is not available"));
    }
    Ok(candidates)
}

fn save(
    store: &mut ControllerStore,
    instance: &Instance,
    control: Control,
    now: UnixMillis,
) -> Result<()> {
    if control == instance.restart {
        return Ok(());
    }

    store.observe_restart(
        instance.id,
        instance.attempt,
        &instance.restart,
        control,
        now,
    )?;
    Ok(())
}

fn wait(
    store: &mut ControllerStore,
    instance: &Instance,
    plan: &Plan,
    waiting: Waiting,
    now: UnixMillis,
) -> Result<()> {
    let mut control = instance.restart.clone();
    control.phase = Phase::Backoff {
        plan: Box::new(plan.clone()),
        waiting: Some(waiting),
    };
    save(store, instance, control, now)
}

fn advance(context: &mut Context<'_>, instance: &Instance) -> Result<()> {
    match &instance.restart.phase {
        Phase::Watching { running_since } => {
            let control = watch(context.root, instance, *running_since, context.wall);
            save(context.store, instance, control, context.wall)
        }
        Phase::Backoff { plan, .. } => back_off(context, instance, plan),
        Phase::Disabled | Phase::Suspended | Phase::Finished | Phase::Blocked { .. } => Ok(()),
    }
}

fn watch(
    root: &StateRoot,
    instance: &Instance,
    running_since: Option<UnixMillis>,
    now: UnixMillis,
) -> Control {
    let mut control = instance.restart.clone();
    match decision(instance.spec.restart, &instance.observed) {
        Decision::Retry => {
            control.consecutive = control.consecutive.saturating_add(1);
            let normal = Duration::from_millis(delay_ms(control.consecutive));
            let delay_ms = millis(fault::restart_delay(root, normal));
            let plan = Plan {
                attempt: instance.attempt,
                previous: instance.observed.clone(),
                stop_request: RequestId::internal(),
                start_request: RequestId::internal(),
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
                Some(since) if since.after(RESET_AFTER_MS).reached_by(now) => {
                    control.consecutive = 0;
                }
                Some(_) => {}
                None => {
                    control.phase = Phase::Watching {
                        running_since: Some(now),
                    };
                }
            }
        }
        Decision::Keep => {}
    }
    control
}

fn back_off(context: &mut Context<'_>, instance: &Instance, plan: &Plan) -> Result<()> {
    if fault::blocked(context.root, "restart_scheduled", plan.start_request)? {
        return Ok(());
    }

    if matches!(instance.observed, ObservedState::Unknown { .. })
        && instance.desired == DesiredState::Running
        && !context.store.restart_ready(instance)?
    {
        context
            .store
            .quiesce_restart(instance.id, plan, context.wall)?;
        return Ok(());
    }

    if !plan.not_before.reached_by(context.wall) {
        return Ok(());
    }

    if let Some(waiting) = waiting(context, instance)? {
        return wait(context.store, instance, plan, waiting, context.wall);
    }

    let candidates = match admit(context, instance) {
        Ok(candidates) => candidates,
        Err(error) => {
            let reason = reason::of(&error);
            return wait(
                context.store,
                instance,
                plan,
                Waiting::Capacity { reason },
                context.wall,
            );
        }
    };
    if fault::blocked(context.root, "restart_ready", plan.start_request)? {
        return Ok(());
    }

    let placed = context
        .store
        .start_restart(instance.id, plan, context.wall, &candidates);
    match placed {
        Ok(_) => Ok(()),
        // Placement on the instance's worker can be full, or the worker draining.
        Err(error) if error.is_temporary_refusal() || error.category() == Category::Conflict => {
            let reason = reason::of(&error);
            wait(
                context.store,
                instance,
                plan,
                Waiting::Capacity { reason },
                context.wall,
            )
        }
        Err(error) => Err(error.into()),
    }
}

fn waiting(context: &Context<'_>, instance: &Instance) -> Result<Option<Waiting>> {
    if !context.store.restart_ready(instance)? {
        return Ok(Some(Waiting::Termination));
    }

    if !context.store.history_has_capacity(instance.id)? {
        return Ok(Some(Waiting::History));
    }
    Ok(None)
}
