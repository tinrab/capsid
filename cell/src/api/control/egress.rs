use cell_model::{EgressGrantId, IdempotentRequest, PolicyReference, RequestId, time::UnixMillis};

use super::{Owners, Request};
use crate::{
    api::egress::local_owner,
    egress::{
        access::{Entry, PutRequest, RemoveRequest},
        grants::{self, Grant, Inspection, OperationFilter, OperationPage, Response},
    },
    error::{Error, Result},
};

fn now_ms() -> Result<i64> {
    Ok(i64::try_from(UnixMillis::now().as_ms())?)
}

pub(crate) struct Put {
    pub(crate) request: PutRequest,
}

impl Request for Put {
    type Reply = Entry;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<Entry> {
        let request = self.request;
        Ok(owners.store.put_egress(
            request.request_id,
            &request.name,
            request.expected,
            request.definition,
        )?)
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

    fn run(self, owners: Owners<'_>) -> Result<Entry> {
        Ok(owners
            .store
            .remove_egress(self.request.request_id, self.request.reference)?)
    }
}

pub(crate) struct List {
    pub(crate) after: Option<String>,
}

impl Request for List {
    type Reply = Vec<Entry>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Entry>> {
        Ok(owners.store.list_egress_entries(self.after.as_deref())?)
    }
}

pub(crate) struct Named {
    pub(crate) name: String,
}

impl Request for Named {
    type Reply = Entry;

    fn run(self, owners: Owners<'_>) -> Result<Entry> {
        owners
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

    fn run(self, owners: Owners<'_>) -> Result<Entry> {
        Ok(owners.store.find_egress_revision(self.reference)?)
    }
}

pub(crate) struct GetGrant {
    pub(crate) id: EgressGrantId,
}

impl Request for GetGrant {
    type Reply = Grant;

    fn run(self, owners: Owners<'_>) -> Result<Grant> {
        Ok(owners.store.find_egress_grant(self.id)?)
    }
}

pub(crate) struct InspectGrant {
    pub(crate) id: EgressGrantId,
}

impl Request for InspectGrant {
    type Reply = Inspection;

    fn run(self, owners: Owners<'_>) -> Result<Inspection> {
        Ok(owners.store.inspect_egress_grant(self.id, now_ms()?)?)
    }
}

pub(crate) struct Status {
    pub(crate) target: String,
}

impl Request for Status {
    type Reply = Inspection;

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<Inspection> {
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
        Ok(store.inspect_egress_grant(grant.id, now_ms()?)?)
    }
}

pub(crate) struct Operations {
    pub(crate) id: EgressGrantId,

    pub(crate) filter: OperationFilter,

    pub(crate) after: Option<RequestId>,
}

impl Request for Operations {
    type Reply = OperationPage;

    fn run(self, owners: Owners<'_>) -> Result<OperationPage> {
        Ok(owners
            .store
            .egress_operations(self.id, self.filter, self.after)?)
    }
}

pub(crate) struct Local {
    pub(crate) request: grants::Request,
}

impl Request for Local {
    type Reply = Response;

    fn run(self, Owners { worker, store, .. }: Owners<'_>) -> Result<Response> {
        local_owner(worker, store, &self.request.handle)?;
        Ok(store.egress_request(&self.request.handle, self.request.action, now_ms()?)?)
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

    fn run(self, owners: Owners<'_>) -> Result<Grant> {
        Ok(owners
            .store
            .revoke_egress_grant(self.request.request_id, self.id, now_ms()?)?)
    }
}
