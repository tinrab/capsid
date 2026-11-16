use serde_json::Value;

use super::Owners;
use crate::{
    api::{GroupAction, encode},
    error::Result,
    workload::{Placement, controller, sources},
};

pub(crate) fn dispatch(action: GroupAction, owners: Owners<'_>) -> Result<Value> {
    let Owners {
        root,
        worker,
        store,
        secret_key,
        ..
    } = owners;
    match action {
        GroupAction::Create { request } => {
            let group = store.create_job_group(request.request_id, request.spec)?;
            encode(store.inspect_job_group(group.id)?)
        }
        GroupAction::List => encode(store.list_job_groups()?),
        GroupAction::Get { target } => encode(store.inspect_job_group(&target)?),
        GroupAction::Submit { target, request } => {
            // Resolve accepted identities before consulting mutable live prerequisites.
            let workload = if let Some(workload) =
                store.replay_job_group_submission(&target, request.request_id, &request.spec)?
            {
                workload
            } else {
                worker.validate_egress(request.spec.template.launch.egress)?;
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

                let source = sources::select_template(root, worker, store, &request.spec)?;
                store.submit_group_job_with_source(
                    &target,
                    request.request_id,
                    request.spec,
                    source,
                )?
            };
            let mut inspection = controller::inspect(root, store, workload)?;
            inspection.job_submission = store
                .get_job_submission(request.request_id)?
                .map(|id| store.find_job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        GroupAction::Cancel { target, request } => {
            let group = store.cancel_job_group(&target, request.request_id)?;
            encode(store.inspect_job_group(group.id)?)
        }
        GroupAction::Remove { target, request } => {
            let group = store.remove_job_group(&target, request.request_id)?;
            encode(store.inspect_job_group(group.id)?)
        }
    }
}
