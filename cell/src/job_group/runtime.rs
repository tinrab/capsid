//! Observe actual execution before reconciling durable group reservations.

use crate::domain::ObservedState;
use crate::host;
use crate::runs::RunError;
use crate::store::{ControllerStore, StoreError, job_groups::Observation};
use crate::worker::Worker;
use crate::workload::Lifecycle;

pub(crate) fn poll(worker: &Worker, store: &mut ControllerStore) -> Result<(), RunError> {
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
                .ok_or_else(|| StoreError::Conflict("group member is not a finite job".into()))?,
        )?;
        let replica = workload
            .job_replica()
            .ok_or_else(|| StoreError::Conflict("group member lost its allocation".into()))?;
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
