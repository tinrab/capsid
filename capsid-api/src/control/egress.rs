use capsid_controller::{Context, Request};
use capsid_database::records::Page;
use capsid_egress::{
    access::{Entry, PutRequest, RemoveRequest},
    grants::{Grant, Inspection, OperationFilter, OperationPage},
};
use capsid_error::{Error, Result};
use capsid_model::{EgressGrantId, IdempotentRequest, PolicyReference, RequestId, Valid};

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
            definition,
        } = self.request;
        let definition = Valid::create(definition)?;
        Ok(context
            .store
            .put_egress(request_id, &self.name, expected, definition, context.wall)?)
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
            .ok_or_else(|| Error::not_found("network configuration not found"))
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

pub(crate) struct GetGrant {
    pub id: EgressGrantId,
}

impl Request for GetGrant {
    type Reply = Grant;

    fn run(self, context: Context<'_>) -> Result<Grant> {
        Ok(context.store.find_egress_grant(self.id)?)
    }
}

pub(crate) struct InspectGrant {
    pub id: EgressGrantId,
}

impl Request for InspectGrant {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_egress_grant(self.id, context.wall)?)
    }
}

pub(crate) struct Status {
    pub target: String,
}

impl Request for Status {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        capsid_model::SELECTOR.validate(&self.target)?;
        let instance = context.store.find_instance(&self.target)?;
        let grant = context
            .store
            .get_attempt_egress_grant(instance.attempt)?
            .ok_or_else(|| {
                Error::not_found("no restricted-network grant issued for the current attempt")
            })?;
        if grant.scope.instance != instance.id || grant.scope.attempt != instance.attempt {
            return Err(Error::internal(
                "network grant does not match the current execution",
            ));
        }
        Ok(context.store.inspect_egress_grant(grant.id, context.wall)?)
    }
}

pub(crate) struct Operations {
    pub id: EgressGrantId,

    pub filter: OperationFilter,

    pub after: Option<RequestId>,
}

impl Request for Operations {
    type Reply = OperationPage;

    fn run(self, context: Context<'_>) -> Result<OperationPage> {
        Ok(context
            .store
            .list_egress_operations(self.id, self.filter, self.after)?)
    }
}

pub(crate) struct Revoke {
    pub id: EgressGrantId,

    pub request: IdempotentRequest,
}

impl Request for Revoke {
    type Reply = Grant;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Grant> {
        Ok(context
            .store
            .revoke_egress_grant(self.request.request_id, self.id, context.wall)?)
    }
}
