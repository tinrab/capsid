//! Restricted egress catalogue, grants, and operations.

use super::Owners;
use crate::{
    api::{Action, ApiError, egress::local_owner, encode},
    domain, host,
};
use axum::http::StatusCode;
use serde_json::Value;
use std::{
    io,
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners { worker, store, .. } = owners;
    match action {
        Action::EgressPut(request) => encode(store.put_egress(
            request.request_id,
            &request.name,
            request.expected,
            request.definition,
        )?),
        Action::EgressRemove(request) => {
            encode(store.remove_egress(request.request_id, request.reference)?)
        }
        Action::EgressList(after) => encode(store.egress_entries(after.as_deref())?),
        Action::EgressNamed(name) => encode(store.egress_named(&name)?.ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                "network configuration not found".into(),
            )
        })?),
        Action::EgressRevision(reference) => encode(store.egress_revision(reference)?),
        Action::EgressGrant(id) => encode(store.egress_grant(id)?),
        Action::EgressInspection(id) => {
            let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
            encode(store.inspect_egress_grant(id, now)?)
        }
        Action::EgressStatus(target) => {
            domain::validate_instance_selector(&target)?;
            let instance = store.get(&target)?;
            let grant = store
                .egress_grant_for_attempt(instance.attempt)?
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        "no restricted-network grant issued for the current attempt",
                    )
                })?;
            if grant.scope.instance != instance.id || grant.scope.attempt != instance.attempt {
                return Err(
                    io::Error::other("network grant does not match the current execution").into(),
                );
            }
            let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
            encode(store.inspect_egress_grant(grant.id, now)?)
        }
        Action::EgressOperations(id, filter, after) => {
            encode(store.egress_operations(id, filter, after)?)
        }
        Action::EgressLocal(request) => {
            local_owner(worker, store, &request.handle)?;
            let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
            encode(store.egress_request(&request.handle, request.action, now)?)
        }
        Action::EgressRevoke(id, request) => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?;
            let now = i64::try_from(now.as_millis()).map_err(io::Error::other)?;
            encode(store.revoke_egress_grant(request.request_id, id, now)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
