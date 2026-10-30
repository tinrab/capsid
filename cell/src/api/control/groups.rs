//! Finite job groups.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    workload::{Placement, runtime, sources},
};
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners {
        root,
        worker,
        store,
        secret_key,
        ..
    } = owners;
    match action {
        Action::GroupCreate(request) => {
            let group = store.create_job_group(request.request_id, request.spec)?;
            encode(store.inspect_job_group(&group.id.to_string())?)
        }
        Action::Groups => encode(store.job_groups()?),
        Action::Group(target) => encode(store.inspect_job_group(&target)?),
        Action::GroupSubmit(target, request) => {
            // Resolve accepted identities before consulting mutable live prerequisites.
            let workload = if let Some(workload) =
                store.group_submission(&target, request.request_id, &request.spec)?
            {
                workload
            } else {
                worker.validate_egress(request.spec.egress)?;
                store.validate_private_attachment(request.spec.private_network.as_ref())?;
                if request.spec.private_network.is_some()
                    && matches!(request.spec.placement, Placement::Local)
                {
                    crate::egress::preflight_private()?;
                }
                if !request.spec.secret_environment.is_empty() {
                    store.check_secret_bindings(
                        secret_key,
                        &request.spec.secret_environment,
                        &request.spec.environment,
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
            let mut inspection = runtime::inspect(root, store, workload)?;
            inspection.job_submission = store
                .job_submission(request.request_id)?
                .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        Action::GroupCancel(target, request) => {
            let group = store.cancel_job_group(&target, request.request_id)?;
            encode(store.inspect_job_group(&group.id.to_string())?)
        }
        Action::GroupRemove(target, request) => {
            let group = store.remove_job_group(&target, request.request_id)?;
            encode(store.inspect_job_group(&group.id.to_string())?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
