use capsid_controller::Context;
use capsid_error::Result;
use capsid_model::{
    Instance,
    load::Wakes,
    placement::Class,
    workload::{Lifecycle, Workload},
};
use capsid_relocation::wake::wake_or_explain;

use crate::publishers::{self, publishes};

// Wakes the sandboxes that callers wait for, at the edge, on a published port,
// or in a private network.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for instance in context.store.list_asleep()? {
        let woken = wake_for_callers(context, &instance);
        context
            .failures
            .isolate("wake of instance", instance.id, woken)?;
    }
    Ok(())
}

fn wake_for_callers(context: &mut Context<'_>, instance: &Instance) -> Result<()> {
    let called = if let Some(workload) = context.store.replica_workload(instance.id)? {
        workload.state == Lifecycle::Active && waited_for(context, &workload)?
    } else {
        let commits = context.store.commits();
        let wakes = Wakes::Instance(instance.id);
        commits.loads().calls_waiting(wakes, context.now) > 0
    };
    if called {
        wake_or_explain(context, instance, Class::Urgent)?;
    }
    Ok(())
}

fn waited_for(context: &Context<'_>, workload: &Workload) -> Result<bool> {
    let commits = context.store.commits();
    let revision = context.store.find_workload_revision(workload.revision)?;
    if publishes(workload, &revision) {
        publishers::read_load(
            context.root,
            &commits,
            workload.id,
            context.wall,
            context.now,
        )?;
    }
    Ok(commits.loads().waiting(workload.id, context.now) > 0)
}

#[cfg(test)]
mod tests;
