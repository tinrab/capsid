use std::collections::BTreeSet;

use capsid_authority::Changed;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, ObservedState, WorkloadId,
    job::group::State,
    workload::{Lifecycle, Workload},
};
use capsid_store::{Membership, Observation};

// Looks at each group with a member that is due, and at all its members, since
// one that ends makes room for another. A group without members has none that
// could be due, so it waits for a look at everything.
pub fn poll(context: &mut Context<'_>, due: &Changed<WorkloadId>) -> Result<()> {
    if due.is_empty() {
        return Ok(());
    }

    let members = context.store.list_group_memberships()?;
    let groups: BTreeSet<_> = members
        .iter()
        .filter(|member| due.contains(&member.workload))
        .map(|member| member.group)
        .collect();
    if groups.is_empty() && !matches!(due, Changed::All) {
        return Ok(());
    }

    let mut observations = Vec::new();
    for member in members {
        if !groups.contains(&member.group) {
            continue;
        }

        let workload = member.workload;
        let observed = observe(context, member).map(|seen| observations.push(seen));
        context
            .failures
            .isolate("job-group member", workload, observed)?;
    }

    context
        .store
        .reconcile_job_groups(&observations, context.wall)?;
    Ok(())
}

fn observe(context: &mut Context<'_>, member: Membership) -> Result<Observation> {
    let mut workload = context.store.find_workload(member.workload)?;
    if context.store.find_job_group(member.group)?.state == State::Removing
        && workload.state == Lifecycle::Active
    {
        workload =
            context
                .store
                .remove_workload(member.workload, member.remove, false, context.wall)?;
    }

    let run = context.store.find_job_run(
        workload.id,
        workload
            .job
            .ok_or_else(|| Error::corrupt("group member is not a finite job"))?,
    )?;
    let replica = workload
        .job_replica()
        .ok_or_else(|| Error::corrupt("group member lost its allocation"))?;
    let instance = context
        .store
        .get_creation(replica.run_request)?
        .map(|creation| creation.instance);
    let terminated = terminated(context, &workload, instance.as_ref())?;
    Ok(Observation {
        member,
        run,
        instance,
        terminated,
    })
}

fn terminated(
    context: &Context<'_>,
    workload: &Workload,
    instance: Option<&Instance>,
) -> Result<bool> {
    let Some(instance) = instance else {
        return Ok(true);
    };
    if workload.state == Lifecycle::Removed {
        return Ok(true);
    }

    let gone = instance.observed.ended() || instance.observed == ObservedState::Removed;
    Ok(gone && context.store.completion_ready(instance)?)
}
