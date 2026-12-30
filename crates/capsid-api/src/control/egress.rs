use capsid_controller::{Context, Request};
use capsid_database::records::Page;
use capsid_egress::access::{Entry, PutRequest, RemoveRequest};
use capsid_error::{Error, Result};
use capsid_model::{PolicyReference, RequestId, Valid, egress};

pub(crate) struct Put {
    pub name: String,

    pub request: PutRequest,
}

impl Request for Put {
    type Reply = Entry;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Entry> {
        let PutRequest {
            request_id,
            expected,
            policy,
        } = self.request;
        let policy = Valid::create(policy)?;
        Ok(context
            .store
            .put_egress(request_id, &self.name, expected, policy, context.wall)?)
    }
}

pub(crate) struct List {
    pub after: Option<String>,
}

impl Request for List {
    type Reply = Page<Entry>;

    fn run(self, context: Context<'_>) -> Result<Page<Entry>> {
        Ok(context.store.page_egress(self.after.as_deref())?)
    }
}

pub(crate) struct Get {
    pub name: String,
}

impl Request for Get {
    type Reply = Entry;

    fn run(self, context: Context<'_>) -> Result<Entry> {
        context
            .store
            .get_named_egress(&self.name)?
            .ok_or_else(|| Error::not_found("egress policy not found"))
    }
}

pub(crate) struct Revision {
    pub reference: PolicyReference,
}

impl Request for Revision {
    type Reply = Entry;

    fn run(self, context: Context<'_>) -> Result<Entry> {
        Ok(context.store.find_egress_revision(self.reference)?)
    }
}

pub(crate) struct Remove {
    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Entry;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Entry> {
        Ok(context.store.remove_egress(
            self.request.request_id,
            self.request.reference,
            context.wall,
        )?)
    }
}

pub(crate) struct Status {
    pub target: String,
}

impl Request for Status {
    type Reply = egress::Status;

    fn run(self, context: Context<'_>) -> Result<egress::Status> {
        let instance = context.store.find_instance(&self.target)?;
        Ok(context.store.egress_status(&instance)?)
    }
}
