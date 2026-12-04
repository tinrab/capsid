use capsid_model::{
    RequestId, WorkspaceAttachmentId,
    workspace::{AttachRequest, Attachment, CreateRequest, DetachRequest, Inspection, Workspace},
};

use capsid_controller::{Context, InstanceUse, Request};
use capsid_workspace_host::data::{self, Plan};
use capsid_attachment::workspace::Source;
use capsid_error::Result;

pub(crate) struct DataPlan {
    pub(crate) source: Source,
}

impl Request for DataPlan {
    type Reply = Plan;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Plan> {
        data::select(root, store, self.source, None)
    }
}

pub(crate) struct DataCheck {
    pub(crate) source: Source,
}

impl Request for DataCheck {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        capsid_attachment::workspace::authorize(context.store, self.source, None, false)?;
        Ok(())
    }
}

pub(crate) struct Create {
    pub(crate) request: CreateRequest,
}

impl Request for Create {
    type Reply = Workspace;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Workspace> {
        Ok(context.store.create_workspace(self.request)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Workspace>;

    fn run(self, context: Context<'_>) -> Result<Vec<Workspace>> {
        Ok(context.store.list_workspaces()?)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_workspace(&self.target)?)
    }
}

pub(crate) struct Attach {
    pub(crate) target: String,

    pub(crate) request: AttachRequest,
}

impl Request for Attach {
    type Reply = Attachment;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.request.instance))
    }

    fn run(self, context: Context<'_>) -> Result<Attachment> {
        Ok(context.store.attach_workspace(&self.target, self.request)?)
    }
}

pub(crate) struct GetAttachment {
    pub(crate) id: WorkspaceAttachmentId,
}

impl Request for GetAttachment {
    type Reply = Attachment;

    fn run(self, context: Context<'_>) -> Result<Attachment> {
        Ok(context.store.find_workspace_attachment(self.id)?)
    }
}

pub(crate) struct Detach {
    pub(crate) id: WorkspaceAttachmentId,

    pub(crate) request: DetachRequest,
}

impl Request for Detach {
    type Reply = Attachment;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Attachment> {
        Ok(context.store.detach_workspace(self.id, self.request)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request_id: RequestId,
}

impl Request for Remove {
    type Reply = Workspace;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Workspace> {
        Ok(context
            .store
            .remove_workspace(&self.target, self.request_id)?)
    }
}
