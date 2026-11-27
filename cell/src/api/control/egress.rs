use cell_model::{
    EgressGrantId, IdempotentRequest, PolicyReference, RequestId, Valid, time::UnixMillis,
};

use crate::{
    controller::{Context, Request},
    egress::{
        access::{Definition, Entry, RemoveRequest},
        grants::{
            self, CredentialRequest, Grant, Handle, Inspection, OperationFilter, OperationPage,
            Response,
        },
    },
    error::{Error, Result},
    store::ControllerStore,
    versions,
    worker::Worker,
};

fn local_owner(worker: &Worker, store: &ControllerStore, handle: &Handle) -> Result<()> {
    let node = worker.inspect_node()?.id;
    let grant = store.find_egress_grant(handle.grant)?;
    if handle.scope != grant.scope || grant.scope.node != node || grant.scope.cluster.is_some() {
        return Err(Error::denied("local gateway owner denied"));
    }
    Ok(())
}

fn milliseconds(wall: UnixMillis) -> Result<i64> {
    Ok(i64::try_from(wall.as_ms())?)
}

pub(crate) struct Put {
    pub(crate) request_id: RequestId,
    pub(crate) name: String,
    pub(crate) expected: Option<PolicyReference>,
    pub(crate) definition: Valid<Definition>,
}

impl Request for Put {
    type Reply = Entry;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Entry> {
        Ok(context
            .store
            .put_egress(self.request_id, &self.name, self.expected, self.definition)?)
    }
}

pub(crate) struct Remove {
    pub(crate) request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Entry;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Entry> {
        Ok(context
            .store
            .remove_egress(self.request.request_id, self.request.reference)?)
    }
}

pub(crate) struct List {
    pub(crate) after: Option<String>,
}

impl Request for List {
    type Reply = Vec<Entry>;

    fn run(self, context: Context<'_>) -> Result<Vec<Entry>> {
        Ok(context.store.list_egress_entries(self.after.as_deref())?)
    }
}

pub(crate) struct Named {
    pub(crate) name: String,
}

impl Request for Named {
    type Reply = Entry;

    fn run(self, context: Context<'_>) -> Result<Entry> {
        context
            .store
            .get_named_egress(&self.name)?
            .ok_or_else(|| Error::not_found("network configuration not found"))
    }
}

pub(crate) struct Revision {
    pub(crate) reference: PolicyReference,
}

impl Request for Revision {
    type Reply = Entry;

    fn run(self, context: Context<'_>) -> Result<Entry> {
        Ok(context.store.find_egress_revision(self.reference)?)
    }
}

pub(crate) struct GetGrant {
    pub(crate) id: EgressGrantId,
}

impl Request for GetGrant {
    type Reply = Grant;

    fn run(self, context: Context<'_>) -> Result<Grant> {
        Ok(context.store.find_egress_grant(self.id)?)
    }
}

pub(crate) struct InspectGrant {
    pub(crate) id: EgressGrantId,
}

impl Request for InspectGrant {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context
            .store
            .inspect_egress_grant(self.id, milliseconds(context.wall)?)?)
    }
}

pub(crate) struct Status {
    pub(crate) target: String,
}

impl Request for Status {
    type Reply = Inspection;

    fn run(self, Context { store, wall, .. }: Context<'_>) -> Result<Inspection> {
        cell_model::SELECTOR.validate(&self.target)?;
        let instance = store.find_instance(&self.target)?;
        let grant = store
            .get_attempt_egress_grant(instance.attempt)?
            .ok_or_else(|| {
                Error::not_found("no restricted-network grant issued for the current attempt")
            })?;
        if grant.scope.instance != instance.id || grant.scope.attempt != instance.attempt {
            return Err(Error::internal(
                "network grant does not match the current execution",
            ));
        }
        Ok(store.inspect_egress_grant(grant.id, milliseconds(wall)?)?)
    }
}

pub(crate) struct Operations {
    pub(crate) id: EgressGrantId,

    pub(crate) filter: OperationFilter,

    pub(crate) after: Option<RequestId>,
}

impl Request for Operations {
    type Reply = OperationPage;

    fn run(self, context: Context<'_>) -> Result<OperationPage> {
        Ok(context
            .store
            .egress_operations(self.id, self.filter, self.after)?)
    }
}

pub(crate) struct Local {
    pub(crate) request: grants::Request,
}

impl Request for Local {
    type Reply = Response;

    fn run(
        self,
        Context {
            worker,
            store,
            wall,
            ..
        }: Context<'_>,
    ) -> Result<Response> {
        local_owner(worker, store, &self.request.handle)?;
        Ok(store.egress_request(
            &self.request.handle,
            self.request.action,
            milliseconds(wall)?,
        )?)
    }
}

pub(crate) struct Revoke {
    pub(crate) id: EgressGrantId,

    pub(crate) request: IdempotentRequest,
}

impl Request for Revoke {
    type Reply = Grant;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Grant> {
        Ok(context.store.revoke_egress_grant(
            self.request.request_id,
            self.id,
            milliseconds(context.wall)?,
        )?)
    }
}

pub(crate) struct Credential {
    pub(crate) request: CredentialRequest,
}

impl Request for Credential {
    type Reply = cell_host::secret::Value;

    fn run(
        self,
        Context {
            worker,
            store,
            secret_key,
            wall,
            ..
        }: Context<'_>,
    ) -> Result<cell_host::secret::Value> {
        let request = self.request;
        if request.version != versions::CLUSTER_PROTOCOL {
            return Err(Error::invalid("unsupported broker credential contract"));
        }

        local_owner(worker, store, &request.handle)?;
        let key =
            secret_key.ok_or_else(|| Error::busy("broker credential authority unavailable"))?;
        Ok(
            store.egress_credential(
                &request.handle,
                request.operation,
                key,
                milliseconds(wall)?,
            )?,
        )
    }
}
