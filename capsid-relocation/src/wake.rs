use capsid_cluster_registry::placement::{heard_from, placement_candidates};
use capsid_controller::Context;
use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_model::{Instance, InstanceId, Sleep, placement::Class};
use capsid_placement::Candidate;
use capsid_protocol::reason;
use capsid_store::{Scope, Wake};

use crate::moves;

// Wakes a sleeping sandbox, on another worker if its own can't run it now. One
// that no worker has room for stays asleep, says why, and waits for room as work
// of `class`.
pub fn wake(context: &mut Context<'_>, id: InstanceId, class: Class) -> Result<Wake> {
    let instance = context.store.find_instance(id)?;
    if instance.asleep() {
        let mut candidates = placement_candidates(context.root, context.store)?;
        // A wake that goes to a worker that just died gives the standby up for
        // nothing, so it waits for a sign of life.
        let guarded = instance
            .sleep
            .as_ref()
            .is_some_and(|sleep| sleep.whole_standby().is_some());
        if guarded && !heard_from(context.root, context.store, instance.worker)? {
            candidates.retain(|candidate| candidate.node != instance.worker);
        }

        let displaced = context
            .store
            .displaced(&instance, class, &candidates, context.wall)?;
        if let Some(displaced) = displaced {
            let blocked = match leave(context, &instance, &candidates) {
                Ok(()) => None,
                Err(error) if error.is_infrastructure() => return Err(error),
                Err(error) => {
                    let blocked = format!("{}; elsewhere: {}", displaced.reason, error.report());
                    context.store.await_room(displaced);
                    Some(reason::truncate(&blocked))
                }
            };
            context.store.explain_sleep(id, blocked, context.wall)?;
            return Ok(Wake::Waking(None));
        }
    }
    Ok(context.store.wake_instance(id, context.wall)?)
}

fn leave(context: &mut Context<'_>, instance: &Instance, candidates: &[Candidate]) -> Result<()> {
    let worker = instance.worker;
    if candidates.iter().any(|candidate| candidate.node == worker) {
        return moves::leave_to_wake(context, instance, None);
    }

    let Some(standby) = instance.sleep.as_ref().and_then(Sleep::whole_standby) else {
        // It fell asleep a moment before its worker went away, and has the save
        // from when it ran.
        if instance.saves.latest.is_some() && context.store.worker_unavailable(worker)?.is_some() {
            return Ok(context
                .store
                .resume_saved(instance.id, candidates, context.wall)?);
        }
        return Err(Error::busy("the sandbox's memory is only on that worker"));
    };
    // A worker that comes back within seconds wakes it sooner.
    if context.store.worker_unavailable(worker)?.is_none() {
        return Err(Error::busy(format!(
            "worker {} takes over if that worker stays away",
            standby.node
        )));
    }
    moves::leave_to_wake(context, instance, Some(standby.node))
}

// Wakes a sandbox that no caller of its own waits for, and keeps why it can't
// wake where `inspect` shows it.
pub fn wake_or_explain(context: &mut Context<'_>, instance: &Instance, class: Class) -> Result<()> {
    let scope = context.store.scope();
    context.store.set_scope(Scope::Project(instance.project));
    let woken = wake(context, instance.id, class);
    context.store.set_scope(scope);
    match woken {
        Err(error) if error.is_infrastructure() => return Err(error),
        Err(error) => {
            context
                .store
                .explain_sleep(instance.id, Some(reason::of(&error)), context.wall)?;
        }
        Ok(_) => {}
    }
    Ok(())
}
