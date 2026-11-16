use crate::{
    domain::ObservedState,
    error::Error,
    host,
    store::{ControllerStore, job_groups::Observation},
    worker::Worker,
    workload::Lifecycle,
};

pub(crate) fn poll(worker: &Worker, store: &mut ControllerStore) -> Result<(), Error> {
    let mut observations = Vec::new();
    for member in store.group_memberships()? {
        let mut workload = store.workload(&member.workload.to_string())?;
        if store.job_group(&member.group.to_string())?.state == super::State::Removing
            && workload.state == Lifecycle::Active
        {
            workload = store.remove_workload(&member.workload.to_string(), member.remove)?;
        }

        let run = store.job_run(
            &workload.id.to_string(),
            workload
                .job
                .ok_or_else(|| Error::conflict("group member is not a finite job"))?,
        )?;
        let replica = workload
            .job_replica()
            .ok_or_else(|| Error::conflict("group member lost its allocation"))?;
        let instance = store
            .creation(replica.run_request)?
            .map(|creation| creation.instance);
        let terminated = if workload.state == Lifecycle::Removed {
            true
        } else if let Some(instance) = &instance {
            if !matches!(
                instance.observed,
                ObservedState::Stopped { .. }
                    | ObservedState::Failed { .. }
                    | ObservedState::Removed
            ) {
                false
            } else if instance.worker.is_some() {
                store.remote_completion_ready(instance)?
            } else {
                worker.instance_terminated(instance)?
            }
        } else {
            true
        };
        observations.push(Observation {
            member,
            run,
            instance,
            terminated,
        });
    }

    store.reconcile_job_groups(&observations, &host::boot_time()?)?;
    Ok(())
}
