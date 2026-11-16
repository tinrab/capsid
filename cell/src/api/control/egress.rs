use serde_json::Value;

use super::Owners;
use crate::{
    api::{EgressAction, egress::local_owner, encode},
    domain,
    error::{Error, Result},
    host,
};

pub(crate) fn dispatch(action: EgressAction, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners { worker, store, .. } = owners;
    match action {
        EgressAction::Put { request } => encode(store.put_egress(
            request.request_id,
            &request.name,
            request.expected,
            request.definition,
        )?),
        EgressAction::Remove { request } => {
            encode(store.remove_egress(request.request_id, request.reference)?)
        }
        EgressAction::List { after } => encode(store.list_egress_entries(after.as_deref())?),
        EgressAction::Named { name } => encode(
            store
                .get_named_egress(&name)?
                .ok_or_else(|| Error::not_found("network configuration not found"))?,
        ),
        EgressAction::Revision { reference } => encode(store.find_egress_revision(reference)?),
        EgressAction::Grant { id } => encode(store.find_egress_grant(id)?),
        EgressAction::Inspection { id } => {
            let now = i64::try_from(host::unix_millis()?)?;
            encode(store.inspect_egress_grant(id, now)?)
        }
        EgressAction::Status { target } => {
            domain::SELECTOR.validate(&target)?;
            let instance = store.find_instance(&target)?;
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

            let now = i64::try_from(host::unix_millis()?)?;
            encode(store.inspect_egress_grant(grant.id, now)?)
        }
        EgressAction::Operations { id, filter, after } => {
            encode(store.egress_operations(id, filter, after)?)
        }
        EgressAction::Local { request } => {
            local_owner(worker, store, &request.handle)?;
            let now = i64::try_from(host::unix_millis()?)?;
            encode(store.egress_request(&request.handle, request.action, now)?)
        }
        EgressAction::Revoke { id, request } => {
            let now = i64::try_from(host::unix_millis()?)?;
            encode(store.revoke_egress_grant(request.request_id, id, now)?)
        }
    }
}
