mod inspection;
mod lifecycle;
mod operations;

use cell_model::{AttemptId, DesiredState, EgressGrantId, Instance, ObservedState, RequestId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records, resolve, validate_selection,
};
use crate::{
    egress::{
        access::{Definition, Limits, Policy},
        grants::{
            Action, Grant, Handle, Reply, Reservation, Response, Scope, State, Target, Usage,
        },
    },
    store::{Resource, controller::find_instance},
};

const PUT_GRANT: &str = "
    INSERT INTO egress_grants VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const PUT_OPERATION: &str = "
    INSERT INTO egress_operations (id, grant_id, state, outcome, record)
    VALUES (?1, ?2, json_extract(?3, '$.state.kind'), json_extract(?3, '$.state.outcome'), ?3)
    ON CONFLICT(id) DO UPDATE SET
        state = excluded.state,
        outcome = excluded.outcome,
        record = excluded.record";

const PENDING_OPERATIONS: &str = "
    SELECT record FROM egress_operations WHERE grant_id = ?1 AND state != 'closed' LIMIT 65";

const MAX_PENDING_OPERATIONS: usize = 64;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Change {
    Issue { scope: Scope },
    Renew { handle: Handle },
    Revoke { grant: EgressGrantId },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    change: Change,
    grant: EgressGrantId,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Expiry {
    Enforced,
    Ignored,
}

fn load(connection: &Connection, id: EgressGrantId) -> Result<Grant, StoreError> {
    let grant: Grant = records::find(
        connection,
        "SELECT record FROM egress_grants WHERE id = ?1",
        [id],
        Resource::EgressGrant,
        id,
    )?;
    if grant.id != id {
        return Err(StoreError::Conflict(
            "network grant identity mismatch".into(),
        ));
    }
    Ok(grant)
}

fn attempt_grant(
    connection: &Connection,
    attempt: AttemptId,
) -> Result<Option<EgressGrantId>, StoreError> {
    Ok(connection
        .query_row(
            "SELECT id FROM egress_grants WHERE attempt = ?1",
            [attempt],
            |row| row.get(0),
        )
        .optional()?)
}

fn save(connection: &Connection, grant: &Grant) -> Result<(), StoreError> {
    connection.execute(
        PUT_GRANT,
        params![
            grant.id,
            grant.scope.instance,
            grant.scope.attempt,
            records::encode(grant)?
        ],
    )?;
    Ok(())
}

fn operation(connection: &Connection, id: RequestId) -> Result<Option<Reservation>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM egress_operations WHERE id = ?1",
        [id],
    )
}

fn save_operation(connection: &Connection, reservation: &Reservation) -> Result<(), StoreError> {
    connection.execute(
        PUT_OPERATION,
        params![
            reservation.id,
            reservation.grant,
            records::encode(reservation)?
        ],
    )?;
    Ok(())
}

fn previous(
    connection: &Connection,
    id: RequestId,
    change: &Change,
) -> Result<Option<Grant>, StoreError> {
    let Some(receipt) = receipts::get::<Receipt>(connection, RequestKind::EgressGrant, id)? else {
        return Ok(None);
    };
    if receipt.change != *change {
        return Err(StoreError::Conflict(
            "network grant request ID was used with different input".into(),
        ));
    }
    // Return present authority: replaying an old receipt cannot resurrect access.
    Ok(Some(load(connection, receipt.grant)?))
}

fn execution(connection: &Connection, scope: &Scope) -> Result<Instance, StoreError> {
    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM egress_terminated WHERE attempt = ?1)",
        [scope.attempt],
    )? {
        return Err(StoreError::Conflict(
            "network execution termination was confirmed".into(),
        ));
    }

    let instance = find_instance(connection, scope.instance)?;
    if instance.attempt != scope.attempt
        || instance.desired != DesiredState::Running
        || matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. } | ObservedState::Removed
        )
        || instance
            .worker
            .is_some_and(|node| node != scope.node || scope.cluster.is_none())
    {
        return Err(StoreError::Conflict(
            "network grant execution owner is not current".into(),
        ));
    }
    Ok(instance)
}

fn policy(connection: &Connection, grant: &Grant) -> Result<Policy, StoreError> {
    let Definition::Policy(policy) = resolve(connection, grant.policy)?.definition else {
        return Err(StoreError::Conflict(
            "network grant does not reference a policy".into(),
        ));
    };
    Ok(policy)
}

fn scope(grant: &Grant, handle: &Handle) -> Result<(), StoreError> {
    if grant.id != handle.grant || grant.scope != handle.scope {
        return Err(StoreError::Conflict(
            "network grant scope is not current".into(),
        ));
    }
    Ok(())
}

fn clock(grant: &Grant, now_ms: i64) -> Result<(), StoreError> {
    if now_ms < 0 || now_ms < grant.observed_millis {
        return Err(StoreError::Conflict(
            "network authority clock moved backwards".into(),
        ));
    }
    Ok(())
}

fn current(
    connection: &Connection,
    grant: &Grant,
    handle: &Handle,
    now_ms: i64,
    expiry: Expiry,
) -> Result<(), StoreError> {
    scope(grant, handle)?;
    clock(grant, now_ms)?;
    if grant.state != State::Active
        || (expiry == Expiry::Enforced && now_ms >= grant.deadline_millis)
    {
        return Err(StoreError::Conflict(
            "network grant is revoked or expired".into(),
        ));
    }

    if execution(connection, &grant.scope)?.spec.egress.policy() != Some(grant.policy) {
        return Err(StoreError::Conflict(
            "network grant policy does not match the execution".into(),
        ));
    }
    Ok(())
}

fn deadline(connection: &Connection, now_ms: i64, policy: &Policy) -> Result<i64, StoreError> {
    if now_ms < 0 {
        return Err(StoreError::Conflict(
            "invalid network authority time".into(),
        ));
    }

    let mut lifetime = policy.limits.lifetime_seconds;
    for reference in policy.brokers.values() {
        let Definition::Broker(route) = resolve(connection, *reference)?.definition else {
            return Err(StoreError::Conflict("invalid broker revision".into()));
        };
        lifetime = lifetime.min(route.limits.lifetime_seconds);
    }
    now_ms
        .checked_add(i64::from(lifetime) * 1000)
        .ok_or_else(|| StoreError::Conflict("network grant deadline overflow".into()))
}

fn broker<'a>(target: &'a Target, policy: &Policy) -> Result<Option<&'a str>, StoreError> {
    match target {
        Target::Proxy {
            destination,
            operation,
        } => {
            if !policy.permits(destination, *operation) {
                return Err(StoreError::Conflict("restricted destination denied".into()));
            }
            Ok(None)
        }
        Target::Broker { route, .. } if policy.brokers.contains_key(route) => Ok(Some(route)),
        Target::Broker { .. } => Err(StoreError::Conflict("broker route denied".into())),
    }
}

fn target_limits(
    connection: &Connection,
    policy: &Policy,
    target: &Target,
) -> Result<Option<Limits>, StoreError> {
    let Some(name) = broker(target, policy)? else {
        return Ok(None);
    };
    let reference = policy
        .brokers
        .get(name)
        .ok_or_else(|| StoreError::Conflict("broker route denied".into()))?;
    let Definition::Broker(route) = resolve(connection, *reference)?.definition else {
        return Err(StoreError::Conflict("invalid broker revision".into()));
    };
    let Target::Broker { method, path, .. } = target else {
        return Err(StoreError::Conflict("invalid broker target".into()));
    };
    if !route.methods.contains(method) || !route.paths.contains(path) {
        return Err(StoreError::Conflict("broker method or path denied".into()));
    }
    Ok(Some(route.limits))
}

fn admit(usage: &mut Usage, limits: &Limits) -> Result<(), StoreError> {
    if usage.active >= limits.concurrent
        || usage.requests >= limits.requests
        || usage.bytes >= limits.bytes
    {
        return Err(StoreError::QuotaExceeded(
            "restricted request or concurrency budget exhausted",
        ));
    }

    usage.active += 1;
    usage.requests += 1;
    Ok(())
}

fn charge(usage: &mut Usage, limits: &Limits, bytes: u64) -> Result<(), StoreError> {
    let total = usage
        .bytes
        .checked_add(bytes)
        .filter(|total| *total <= limits.bytes)
        .ok_or(StoreError::QuotaExceeded(
            "restricted byte budget exhausted",
        ))?;
    usage.bytes = total;
    Ok(())
}

fn broker_usage<'a>(grant: &'a mut Grant, route: &str) -> Result<&'a mut Usage, StoreError> {
    grant
        .brokers
        .get_mut(route)
        .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))
}

fn release(grant: &mut Grant, target: &Target) -> Result<(), StoreError> {
    grant.usage.active = grant
        .usage
        .active
        .checked_sub(1)
        .ok_or_else(|| StoreError::Conflict("network cleanup accounting underflow".into()))?;
    if let Target::Broker { route, .. } = target {
        let usage = broker_usage(grant, route)?;
        usage.active = usage
            .active
            .checked_sub(1)
            .ok_or_else(|| StoreError::Conflict("broker cleanup accounting underflow".into()))?;
    }
    Ok(())
}

fn owned_operation(
    connection: &Connection,
    id: RequestId,
    handle: &Handle,
) -> Result<Reservation, StoreError> {
    let reservation = operation(connection, id)?
        .ok_or_else(|| StoreError::Conflict("network operation unavailable".into()))?;
    if reservation.grant != handle.grant {
        return Err(StoreError::Conflict(
            "network operation belongs to another grant".into(),
        ));
    }
    Ok(reservation)
}

impl ControllerStore {
    pub(crate) fn get_attempt_egress_grant(
        &self,
        attempt: AttemptId,
    ) -> Result<Option<Grant>, StoreError> {
        attempt_grant(&self.connection, attempt)?
            .map(|id| load(&self.connection, id))
            .transpose()
    }

    pub fn find_egress_grant(&self, id: EgressGrantId) -> Result<Grant, StoreError> {
        load(&self.connection, id)
    }

    pub fn egress_request(
        &mut self,
        handle: &Handle,
        action: Action,
        now_ms: i64,
    ) -> Result<Response, StoreError> {
        let reply = match action {
            Action::Check => Reply::Grant(self.authorize_egress_grant(handle, now_ms)?),
            Action::Snapshot => {
                Reply::Snapshot(Box::new(self.authorized_egress_snapshot(handle, now_ms)?))
            }
            Action::Reserve { id, target } => {
                Reply::Reservation(self.reserve_egress_operation(id, handle, target, now_ms)?)
            }
            Action::Credit { id, through_bytes } => Reply::Reservation(
                self.reserve_available_egress_bytes(id, handle, through_bytes, now_ms)?,
            ),
            Action::Dispatch { id } => {
                Reply::Reservation(self.dispatch_egress_operation(id, handle, now_ms)?)
            }
            Action::Close { id, outcome } => {
                Reply::Reservation(self.close_egress_operation(id, handle, outcome)?)
            }
            Action::Cancel { id, target } => {
                Reply::Reservation(self.cancel_egress_operation(id, handle, target)?)
            }
            Action::Renew { request_id } => {
                Reply::Grant(self.renew_egress_grant(request_id, handle, now_ms)?)
            }
        };
        Ok(Response {
            now_millis: now_ms,
            reply,
        })
    }
}

#[cfg(test)]
mod tests;
