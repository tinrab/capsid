//! Policy decisions reuse ordinary start admission, disk fencing, and supervision.

use std::{io, path::Path};

use crate::{
    domain::{DesiredState, Instance, ObservedState, RequestId},
    host, management,
    store::ControllerStore,
    worker::Worker,
};

use super::{
    BootTime, Control, Decision, Phase, Plan, RESET_AFTER_MS, Waiting, decision, delay_ms,
};

pub(crate) fn poll(
    root: &Path,
    worker: &Worker,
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
    let mut reserved = worker.reservations(&instances, None)?;
    for instance in &instances {
        if instance.worker.is_some()
            || instance.spec.restart.is_never()
            || instance.desired == DesiredState::Absent
        {
            continue;
        }
        advance(
            root,
            worker,
            store,
            management,
            instance,
            &now,
            &mut reserved,
        )?;
    }
    Ok(())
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
    worker: &Worker,
    store: &mut ControllerStore,
    management: &management::Jobs,
    instance: &Instance,
    now: &BootTime,
    reserved: &mut crate::admission::Reservations,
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
                && !worker.instance_terminated(instance)?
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
            if !worker.instance_terminated(instance)? {
                return wait(store, instance, plan, Waiting::Termination);
            }
            if !store
                .history_has_capacity(instance.id)
                .map_err(io::Error::other)?
            {
                return wait(store, instance, plan, Waiting::History);
            }
            if let Err(error) = worker.admit_restart(instance, *reserved) {
                return wait(
                    store,
                    instance,
                    plan,
                    Waiting::Capacity {
                        reason: error.to_string().chars().take(8192).collect(),
                    },
                );
            }
            match worker.restart_ready(instance) {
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
            if store
                .start_restart(instance.id, plan, now)
                .map_err(io::Error::other)?
            {
                *reserved = worker.reservations(&store.list().map_err(io::Error::other)?, None)?;
                crate::fault::prune_checkpoint(root, "restart_committed", plan.start_request)?;
            }
        }
        Phase::Disabled | Phase::Suspended | Phase::Finished | Phase::Blocked { .. } => {}
    }
    Ok(())
}
