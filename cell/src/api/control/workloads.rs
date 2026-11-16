use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, Error, encode},
    host,
    store::{Resource, StoreError},
    workload::{Http, Placement, RevisionInspection, runtime, sources},
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        secret_key,
        ..
    } = owners;
    match action {
        Action::Deploy(request) => {
            request.spec.validate()?;
            worker.validate_egress(request.spec.template.launch.egress)?;
            if let Some(workload) = store.workload_deployment(request.request_id, &request.spec)? {
                let mut inspection = runtime::inspect(root, store, workload)?;
                inspection.submission = store.workload_selection(request.request_id)?;
                inspection.job_submission = store
                    .job_submission(request.request_id)?
                    .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                    .transpose()?;
                return encode(inspection);
            }

            store.validate_private_attachment(
                request.spec.template.launch.private_network.as_ref(),
            )?;
            if request.spec.template.launch.private_network.is_some()
                && matches!(request.spec.template.placement, Placement::Local)
            {
                crate::egress::preflight_private()?;
            }

            if !request.spec.template.launch.secret_environment.is_empty() {
                store.check_secret_bindings(
                    secret_key,
                    &request.spec.template.launch.secret_environment,
                    &request.spec.template.launch.environment,
                )?;
            }

            if !request.spec.template.launch.published_ports.is_empty() {
                match store.workload(&request.spec.template.name) {
                    Ok(_) => {}
                    Err(StoreError::NotFound {
                        resource: Resource::Workload,
                        ..
                    }) => {
                        worker.reserve_publications(store.publication_memory_mib()?);
                        worker.admit_publication(
                            &store.list()?,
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
            let mut inspection = runtime::inspect(root, store, workload)?;
            inspection.submission = store.workload_selection(request.request_id)?;
            inspection.job_submission = store
                .job_submission(request.request_id)?
                .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        Action::JobRuns(target) => encode(store.job_runs(&target)?),
        Action::JobRun(target, id) => encode(store.job_run(&target, id)?),
        Action::JobRetry(target, request) => {
            let workload = store.retry_job(
                &target,
                request.request_id,
                request.allow_unknown,
                &host::boot_time()?,
            )?;
            let mut inspection = runtime::inspect(root, store, workload)?;
            inspection.job_submission = store
                .job_submission(request.request_id)?
                .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        Action::WorkloadRevisions(target) => {
            let revisions = store
                .workload_revisions(&target)?
                .into_iter()
                .map(|revision| {
                    Ok(RevisionInspection {
                        source: store.revision_source(revision.id)?,
                        revision,
                    })
                })
                .collect::<Result<Vec<_>, StoreError>>()?;
            encode(revisions)
        }
        Action::WorkloadRollback(target, request) => {
            let workload =
                store.rollback_workload(&target, request.request_id, request.revision)?;
            let mut inspection = runtime::inspect(root, store, workload)?;
            inspection.submission = store.workload_selection(request.request_id)?;
            encode(inspection)
        }
        Action::WorkloadScale(target, request) => {
            let workload = if let Some(workload) =
                store.workload_scaling(&target, request.request_id, request.replicas)?
            {
                workload
            } else {
                store.scale_workload(&target, request.request_id, request.replicas)?
            };
            let mut inspection = runtime::inspect(root, store, workload)?;
            inspection.submission = store.workload_selection(request.request_id)?;
            encode(inspection)
        }
        Action::Autoscale(target, request) => {
            let workload = store.mutate_autoscale(&target, &request)?;
            encode(runtime::inspect(root, store, workload)?)
        }
        Action::AutoscaleQueue(target) => {
            let workload = store.workload(&target)?;
            encode(store.autoscale_queue(workload.id)?)
        }
        Action::AutoscaleQueueMutation(target, request) => {
            encode(store.mutate_autoscale_queue(&target, &request, &host::boot_time()?)?)
        }
        Action::AutoscaleQueueReport(target, report) => {
            encode(store.report_autoscale_queue(&target, &report, &host::boot_time()?)?)
        }
        Action::Workloads => encode(store.workloads()?),
        Action::Workload(target) => {
            encode(runtime::inspect(root, store, store.workload(&target)?)?)
        }
        Action::WorkloadRemove(target, request) => {
            let workload = store.remove_workload(&target, request.request_id)?;
            encode(runtime::inspect(root, store, workload)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
