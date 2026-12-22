use capsid_controller::{Context, InstanceUse, Request};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, RequestId, Valid, WorkspaceAttachmentId,
    workspace::{AttachRequest, Attachment, CreateRequest, DetachRequest, Inspection, Workspace},
};

pub(crate) struct Create {
    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Workspace;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Workspace> {
        let request = Valid::create(self.request)?;
        Ok(context.store.create_workspace(request, context.wall)?)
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
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_workspace(&self.target)?)
    }
}

pub(crate) struct Attach {
    pub target: String,

    pub request: AttachRequest,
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
        let request = Valid::create(self.request)?;
        Ok(context
            .store
            .attach_workspace(&self.target, request, context.wall)?)
    }
}

pub(crate) struct GetAttachment {
    pub id: WorkspaceAttachmentId,
}

impl Request for GetAttachment {
    type Reply = Attachment;

    fn run(self, context: Context<'_>) -> Result<Attachment> {
        Ok(context.store.find_workspace_attachment(self.id)?)
    }
}

pub(crate) struct Detach {
    pub id: WorkspaceAttachmentId,

    pub request: DetachRequest,
}

impl Request for Detach {
    type Reply = Attachment;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Attachment> {
        Ok(context
            .store
            .detach_workspace(self.id, self.request, context.wall)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Workspace;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Workspace> {
        Ok(context
            .store
            .remove_workspace(&self.target, self.request.request_id, context.wall)?)
    }
}
