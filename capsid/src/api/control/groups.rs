use capsid_model::{
    IdempotentRequest, RequestId, Valid,
    job::group::{self, Inspection},
    workload::{Placement, Spec},
};

use capsid_controller::{Context, Request};
use crate::workload::{controller, sources};
use capsid_network as netns;
use capsid_error::Result;

pub(crate) struct Create {
    pub(crate) request_id: RequestId,
    pub(crate) spec: Valid<group::Spec>,
}

impl Request for Create {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Inspection> {
        let group = store.create_job_group(self.request_id, self.spec)?;
        Ok(store.inspect_job_group(group.id)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<group::Group>;

    fn run(self, context: Context<'_>) -> Result<Vec<group::Group>> {
        Ok(context.store.list_job_groups()?)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_job_group(&self.target)?)
    }
}

pub(crate) struct Submit {
    pub(crate) target: String,

    pub(crate) request_id: RequestId,

    pub(crate) spec: Valid<Spec>,
}

impl Request for Submit {
    type Reply = capsid_model::workload::Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<capsid_model::workload::Inspection> {
        let Context {
            root,
            worker,
            store,
            secret_key,
            ..
        } = context;
        let Self {
            target,
            request_id,
            spec,
        } = self;
        // Resolve accepted identities before consulting mutable live prerequisites.
        let workload = if let Some(workload) =
            store.replay_job_group_submission(&target, request_id, &spec)?
        {
            workload
        } else {
            let launch = &spec.template.launch;
            worker.validate_egress(launch.egress)?;
            store.validate_private_attachment(launch.private_network.as_ref())?;
            if launch.private_network.is_some()
                && matches!(spec.template.placement, Placement::Local)
            {
                netns::preflight_private()?;
            }

            if !launch.secret_environment.is_empty() {
                store.check_secret_bindings(
                    secret_key,
                    &launch.secret_environment,
                    &launch.environment,
                )?;
            }

            let source = sources::select_template(root, worker, store, &spec)?;
            store.submit_group_job_with_source(&target, request_id, spec, source)?
        };
        let mut inspection = controller::inspect(root, store, workload)?;
        inspection.job_submission = store
            .get_job_submission(request_id)?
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

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Inspection> {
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

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Inspection> {
        let group = store.remove_job_group(&self.target, self.request.request_id)?;
        Ok(store.inspect_job_group(group.id)?)
    }
}
