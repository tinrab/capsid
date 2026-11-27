use cell_model::{IdempotentRequest, RequestId, workload::Placement};

use super::{Owners, Request};
use crate::{
    error::Result,
    job::group::{self, Inspection, SubmitRequest},
    workload::{self, controller, sources},
};

pub(crate) struct Create {
    pub(crate) request: group::CreateRequest,
}

impl Request for Create {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<Inspection> {
        let group = store.create_job_group(self.request.request_id, self.request.spec)?;
        Ok(store.inspect_job_group(group.id)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<group::Group>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<group::Group>> {
        Ok(owners.store.list_job_groups()?)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, owners: Owners<'_>) -> Result<Inspection> {
        Ok(owners.store.inspect_job_group(&self.target)?)
    }
}

pub(crate) struct Submit {
    pub(crate) target: String,

    pub(crate) request: SubmitRequest,
}

impl Request for Submit {
    type Reply = workload::Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<workload::Inspection> {
        let Owners {
            root,
            worker,
            store,
            secret_key,
            ..
        } = owners;
        let (target, request) = (self.target, self.request);
        // Resolve accepted identities before consulting mutable live prerequisites.
        let workload = if let Some(workload) =
            store.replay_job_group_submission(&target, request.request_id, &request.spec)?
        {
            workload
        } else {
            let launch = &request.spec.template.launch;
            worker.validate_egress(launch.egress)?;
            store.validate_private_attachment(launch.private_network.as_ref())?;
            if launch.private_network.is_some()
                && matches!(request.spec.template.placement, Placement::Local)
            {
                crate::netns::preflight_private()?;
            }

            if !launch.secret_environment.is_empty() {
                store.check_secret_bindings(
                    secret_key,
                    &launch.secret_environment,
                    &launch.environment,
                )?;
            }

            let source = sources::select_template(root, worker, store, &request.spec)?;
            store.submit_group_job_with_source(&target, request.request_id, request.spec, source)?
        };
        let mut inspection = controller::inspect(root, store, workload)?;
        inspection.job_submission = store
            .get_job_submission(request.request_id)?
            .map(|id| store.find_job_run(&inspection.workload.id.to_string(), id))
            .transpose()?;
        Ok(inspection)
    }
}

pub(crate) struct Cancel {
    pub(crate) target: String,

    pub(crate) request: IdempotentRequest,
}

impl Request for Cancel {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<Inspection> {
        let group = store.cancel_job_group(&self.target, self.request.request_id)?;
        Ok(store.inspect_job_group(group.id)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<Inspection> {
        let group = store.remove_job_group(&self.target, self.request.request_id)?;
        Ok(store.inspect_job_group(group.id)?)
    }
}
