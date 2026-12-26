use std::cmp::Reverse;

use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_core::{millis, units::SECOND_MS};
use capsid_error::Result;
use capsid_model::{Instance, SleepReason, placement::Class};
use capsid_store::Yielding;

use crate::{moves, wake::wake_or_explain};

// How long a sandbox that made room stays asleep at least, so that the others
// get what it left before it asks for memory again.
const REST_MS: u64 = 30 * SECOND_MS;

// Makes room on workers that promised their memory more than once and run out of
// it, and wakes who had to leave once there is some.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    let candidates = placement_candidates(context.root, context.store)?;
    let yielding = context
        .store
        .yielding(&candidates, context.wall, context.now)?;
    for yielding in yielding {
        let made = make_room(context, &yielding);
        context
            .failures
            .isolate("room of instance", yielding.instance.id, made)?;
    }

    let mut resting: Vec<(Class, Instance)> = context
        .store
        .list_asleep()?
        .into_iter()
        .filter_map(|instance| Some((returns_as(&instance)?, instance)))
        .filter(|(_, instance)| {
            instance
                .sleep
                .as_ref()
                .is_some_and(|sleep| millis(context.wall.duration_since(sleep.since)) >= REST_MS)
        })
        .collect();
    resting.sort_by_key(|(class, instance)| {
        let since = instance.sleep.as_ref().map(|sleep| sleep.since);
        (*class, Reverse(instance.spec.priority), since)
    });
    for (class, instance) in resting {
        let woken = wake_or_explain(context, &instance, class);
        context
            .failures
            .isolate("wake of instance", instance.id, woken)?;
    }
    Ok(())
}

// A busy sandbox goes on elsewhere if it can.
fn make_room(context: &mut Context<'_>, yielding: &Yielding) -> Result<()> {
    if yielding.reason == SleepReason::Displaced
        && moves::leave_for_room(context, &yielding.instance)?
    {
        return Ok(());
    }
    Ok(context.store.yield_memory(yielding, context.wall)?)
}

// How much it matters that a sandbox wakes that no caller waits for, if it wakes
// on its own. One that sleeps when idle would have slept anyway, and any other
// may have work that nobody sees.
fn returns_as(instance: &Instance) -> Option<Class> {
    match instance.sleep.as_ref()?.reason {
        SleepReason::Displaced => Some(Class::Urgent),
        SleepReason::Pressure if instance.spec.sleep_after_ms.is_none() => Some(Class::Spare),
        _ => None,
    }
}
