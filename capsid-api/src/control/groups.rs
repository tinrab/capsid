use capsid_controller::{Context, Request};
use capsid_database::records::Page;
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, RequestId, Valid,
    job::group::{self, Inspection},
    workload,
};
use capsid_workload::inspect;

use crate::control::secrets::require_no_restart;

pub(crate) struct Create {
    pub request: group::CreateRequest,
}

impl Request for Create {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let spec = Valid::create(self.request.spec)?;
        let group = context
            .store
            .create_job_group(self.request.request_id, spec)?;
        Ok(context.store.inspect_job_group(group.id)?)
    }
}

pub(crate) struct List {
    pub after: Option<String>,
}

impl Request for List {
    type Reply = Page<group::Group>;

    fn run(self, context: Context<'_>) -> Result<Page<group::Group>> {
        Ok(context.store.page_job_groups(self.after.as_deref())?)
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

    pub request: group::SubmitRequest,
}

impl Request for Submit {
    type Reply = workload::Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<workload::Inspection> {
        let Self { target, request } = self;
        let request_id = request.request_id;
        let spec = Valid::create(request.spec)?;
        // Resolve accepted identities before consulting mutable live prerequisites.
        let workload = if let Some(workload) = context
            .store
            .replay_job_group_submission(&target, request_id, &spec)?
        {
            workload
        } else {
            let launch = &spec.template.launch;
            context
                .store
                .validate_private_attachment(launch.private_network.as_ref())?;
            require_no_restart(&launch.secrets)?;
            context.store.check_bindings(&launch.secrets)?;

            context
                .store
                .submit_group_job(&target, request_id, spec, context.wall)?
        };
        let (root, store) = (context.root, &*context.store);
        let mut inspection = inspect(root, store, workload)?;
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
