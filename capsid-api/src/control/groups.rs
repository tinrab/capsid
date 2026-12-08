use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, RequestId, Valid,
    job::group::{self, Inspection},
    workload::{Placement, Spec},
};
use capsid_network as network;
use capsid_workload::{inspect, sources};

use crate::control::secrets::require_no_restart;

pub(crate) struct Create {
    pub request_id: RequestId,
    pub spec: Valid<group::Spec>,
}

impl Request for Create {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let group = context.store.create_job_group(self.request_id, self.spec)?;
        Ok(context.store.inspect_job_group(group.id)?)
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
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_job_group(&self.target)?)
    }
}

pub(crate) struct Submit {
    pub target: String,

    pub request_id: RequestId,

    pub spec: Valid<Spec>,
}

impl Request for Submit {
    type Reply = capsid_model::workload::Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<capsid_model::workload::Inspection> {
        let Self {
            target,
            request_id,
            spec,
        } = self;
        // Resolve accepted identities before consulting mutable live prerequisites.
        let workload = if let Some(workload) = context
            .store
            .replay_job_group_submission(&target, request_id, &spec)?
        {
            workload
        } else {
            let launch = &spec.template.launch;
            context.worker.validate_egress(launch.egress)?;
            context
                .store
                .validate_private_attachment(launch.private_network.as_ref())?;
            if launch.private_network.is_some()
                && matches!(spec.template.placement, Placement::Local)
            {
                network::preflight_private()?;
            }

            require_no_restart(&launch.secrets)?;
            context
                .store
                .check_secret_bindings(launch.secrets.bindings())?;
            context.store.check_issuer_bindings(&launch.secrets)?;

            let source = sources::select_template(&context, &spec)?;
            context.store.submit_group_job_with_source(
                &target,
                request_id,
                spec,
                source,
                context.wall,
            )?
        };
        let (root, store) = (context.root, &*context.store);
        let mut inspection = inspect(store, root, workload)?;
        inspection.job_submission = store
            .get_job_submission(request_id)?
            .map(|id| store.find_job_run(inspection.workload.id, id))
            .transpose()?;
        Ok(inspection)
    }
}

pub(crate) struct Cancel {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Cancel {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let group =
            context
                .store
                .cancel_job_group(&self.target, self.request.request_id, context.wall)?;
        Ok(context.store.inspect_job_group(group.id)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let group = context
            .store
            .remove_job_group(&self.target, self.request.request_id)?;
        Ok(context.store.inspect_job_group(group.id)?)
    }
}
