use capsid_model::{
    Instance, ObservedState,
    job::group::State,
    workload::{Lifecycle, Workload},
};
use capsid_store::controller::job_groups::Observation;

use crate::{
    controller::Context,
    error::{Error, Result},
};

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    let mut observations = Vec::new();
    for member in context.store.list_group_memberships()? {
        let mut workload = context.store.find_workload(member.workload)?;
        if context.store.find_job_group(member.group)?.state == State::Removing
            && workload.state == Lifecycle::Active
        {
            workload = context
                .store
                .remove_workload(&member.workload.to_string(), member.remove)?;
        }

        let run = context.store.find_job_run(
            &workload.id.to_string(),
            workload
                .job
                .ok_or_else(|| Error::conflict("group member is not a finite job"))?,
        )?;
        let replica = workload
            .job_replica()
            .ok_or_else(|| Error::conflict("group member lost its allocation"))?;
        let instance = context
            .store
            .get_creation(replica.run_request)?
            .map(|creation| creation.instance);
        let terminated = terminated(context, &workload, instance.as_ref())?;
        observations.push(Observation {
            member,
            run,
            instance,
            terminated,
        });
    }

    context
        .store
        .reconcile_job_groups(&observations, &context.boot)?;
    Ok(())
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

    if !matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. } | ObservedState::Removed
    ) {
        return Ok(false);
    }

    if instance.worker.is_some() {
        Ok(context.store.remote_completion_ready(instance)?)
    } else {
        Ok(context.worker.instance_terminated(instance)?)
    }
}
