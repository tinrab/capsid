use serde_json::Value;

use super::Owners;
use crate::{
    api::{WorkloadAction, encode},
    error::Result,
    host,
    store::{Resource, StoreError},
    workload::{Http, Placement, RevisionInspection, controller, sources},
};

pub(crate) fn dispatch(action: WorkloadAction, owners: Owners<'_>) -> Result<Value> {
    let Owners {
        root,
        worker,
        store,
        secret_key,
        ..
    } = owners;
    match action {
        WorkloadAction::Deploy { request } => {
            request.spec.validate()?;
            worker.validate_egress(request.spec.template.launch.egress)?;
            if let Some(workload) =
                store.replay_deploy_workload(request.request_id, &request.spec)?
            {
                let mut inspection = controller::inspect(root, store, workload)?;
                inspection.submission = store.get_workload_selection(request.request_id)?;
                inspection.job_submission = store
                    .get_job_submission(request.request_id)?
                    .map(|id| store.find_job_run(&inspection.workload.id.to_string(), id))
                    .transpose()?;
                return encode(inspection);
            }

            store.validate_private_attachment(
                request.spec.template.launch.private_network.as_ref(),
            )?;
            if request.spec.template.launch.private_network.is_some()
                && matches!(request.spec.template.placement, Placement::Local)
            {
                crate::netns::preflight_private()?;
            }

            if !request.spec.template.launch.secret_environment.is_empty() {
                store.check_secret_bindings(
                    secret_key,
                    &request.spec.template.launch.secret_environment,
                    &request.spec.template.launch.environment,
                )?;
            }

            if !request.spec.template.launch.published_ports.is_empty() {
                match store.find_workload(&request.spec.template.name) {
                    Ok(_) => {}
                    Err(StoreError::NotFound {
                        resource: Resource::Workload,
                        ..
                    }) => {
                        worker.reserve_publications(store.publication_memory_mib()?);
                        worker.admit_publication(
                            &store.list_instances()?,
                            request
                                .spec
                                .template
                                .http
                                .as_ref()
                                .map_or(0, Http::memory_mib),
                        )?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }

            let source = sources::select_template(root, worker, store, &request.spec)?;
            let workload =
                store.deploy_workload_with_source(request.request_id, request.spec, source)?;
            let mut inspection = controller::inspect(root, store, workload)?;
            inspection.submission = store.get_workload_selection(request.request_id)?;
            inspection.job_submission = store
                .get_job_submission(request.request_id)?
                .map(|id| store.find_job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        WorkloadAction::JobRuns { target } => encode(store.list_job_runs(&target)?),
        WorkloadAction::JobRun { target, run: id } => encode(store.find_job_run(&target, id)?),
        WorkloadAction::JobRetry { target, request } => {
            let workload = store.retry_job(&target, &request, &host::boot_time()?)?;
            let mut inspection = controller::inspect(root, store, workload)?;
            inspection.job_submission = store
                .get_job_submission(request.request_id)?
                .map(|id| store.find_job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        WorkloadAction::Revisions { target } => {
            let revisions = store
                .list_workload_revisions(&target)?
                .into_iter()
                .map(|revision| {
                    Ok(RevisionInspection {
                        source: store.find_revision_source(revision.id)?,
                        revision,
                    })
                })
                .collect::<Result<Vec<_>, StoreError>>()?;
            encode(revisions)
        }
        WorkloadAction::Rollback { target, request } => {
            let workload =
                store.rollback_workload(&target, request.request_id, request.revision)?;
            let mut inspection = controller::inspect(root, store, workload)?;
            inspection.submission = store.get_workload_selection(request.request_id)?;
            encode(inspection)
        }
        WorkloadAction::Scale { target, request } => {
            let workload = if let Some(workload) =
                store.replay_scale_workload(&target, request.request_id, request.replicas)?
            {
                workload
            } else {
                store.scale_workload(&target, request.request_id, request.replicas)?
            };
            let mut inspection = controller::inspect(root, store, workload)?;
            inspection.submission = store.get_workload_selection(request.request_id)?;
            encode(inspection)
        }
        WorkloadAction::Autoscale {
            target,
            mutation: request,
        } => {
            let workload = store.put_autoscale(&target, &request)?;
            encode(controller::inspect(root, store, workload)?)
        }
        WorkloadAction::Queue { target } => {
            let workload = store.find_workload(&target)?;
            encode(store.autoscale_queue(workload.id)?)
        }
        WorkloadAction::QueueMutate {
            target,
            mutation: request,
        } => encode(store.put_autoscale_queue(&target, &request, &host::boot_time()?)?),
        WorkloadAction::QueueReport { target, report } => {
            encode(store.report_autoscale_queue(&target, &report, &host::boot_time()?)?)
        }
        WorkloadAction::List => encode(store.list_workloads()?),
        WorkloadAction::Get { target } => encode(controller::inspect(
            root,
            store,
            store.find_workload(&target)?,
        )?),
        WorkloadAction::Remove { target, request } => {
            let workload = store.remove_workload(&target, request.request_id)?;
            encode(controller::inspect(root, store, workload)?)
        }
    }
}
