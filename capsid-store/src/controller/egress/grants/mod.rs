mod inspection;
mod lifecycle;
mod operations;

use capsid_core::units::SECOND_MS;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_egress::{
    access::{Definition, Limits, Policy},
    grants::{Action, Grant, Handle, Reply, Reservation, Response, Scope, State, Target, Usage},
};
use capsid_model::{
    AttemptId, DesiredState, EgressGrantId, Instance, ObservedState, RequestId, time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{ControllerStore, egress::resolve_any, instances},
    conversion::to_i64,
    receipts::{self, RequestKind},
    scope::Scope as StoreScope,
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

const GRANT: &str = "SELECT record FROM egress_grants WHERE id = ?1";

const ATTEMPT_GRANT: &str = "SELECT id FROM egress_grants WHERE attempt = ?1";

const OPERATION: &str = "SELECT record FROM egress_operations WHERE id = ?1";

const TERMINATED: &str = "SELECT EXISTS(SELECT 1 FROM egress_terminated WHERE attempt = ?1)";

#[derive(PartialEq, Eq, Serialize, Deserialize)]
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

fn load(connection: &Connection, id: EgressGrantId) -> Result<Grant> {
    let grant: Grant = records::find(connection, GRANT, [id], Resource::EgressGrant, id)?;
    if grant.id != id {
        return Err(StoreError::corrupt("network grant identity mismatch"));
    }
    Ok(grant)
}

fn attempt_grant(connection: &Connection, attempt: AttemptId) -> Result<Option<EgressGrantId>> {
    records::value(connection, ATTEMPT_GRANT, [attempt])
}

fn put_grant(connection: &Connection, grant: &Grant) -> Result<()> {
    records::execute(
        connection,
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

fn operation(connection: &Connection, id: RequestId) -> Result<Option<Reservation>> {
    records::get(connection, OPERATION, [id])
}

fn put_grant_operation(connection: &Connection, reservation: &Reservation) -> Result<()> {
    records::execute(
        connection,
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
    scope: StoreScope,
    id: RequestId,
    change: &Change,
) -> Result<Option<Grant>> {
    let replayed = receipts::replay(
        connection,
        scope,
        RequestKind::EgressGrant,
        id,
        |old: Receipt| (old.change == *change).then_some(old.grant),
    )?;
    // Return present authority: replaying an old receipt cannot resurrect access.
    replayed.map(|grant| load(connection, grant)).transpose()
}

fn execution(connection: &Connection, scope: &Scope) -> Result<Instance> {
    if records::exists(connection, TERMINATED, [scope.attempt])? {
        return Err(StoreError::conflict(
            "network execution termination was confirmed",
        ));
    }

    let instance = instances::find(connection, scope.instance)?;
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
        return Err(StoreError::conflict(
            "network grant execution owner is not current",
        ));
    }
    Ok(instance)
}

fn policy(connection: &Connection, grant: &Grant) -> Result<Policy> {
    let Definition::Policy(policy) = resolve_any(connection, grant.policy)?.definition else {
        return Err(StoreError::corrupt(
            "network grant does not reference a policy",
        ));
    };
    Ok(policy)
}

fn scope(grant: &Grant, handle: &Handle) -> Result<()> {
    if grant.id != handle.grant || grant.scope != handle.scope {
        return Err(StoreError::conflict("network grant scope is not current"));
    }
    Ok(())
}

// The grant record keeps signed milliseconds, as the egress wire messages do.
fn millis(now: UnixMillis) -> Result<i64> {
    to_i64(now.as_ms(), "network grant clock")
}

fn clock(grant: &Grant, now_ms: i64) -> Result<()> {
    if now_ms < grant.observed_ms {
        return Err(StoreError::conflict(
            "network authority clock moved backwards",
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
) -> Result<()> {
    scope(grant, handle)?;
    clock(grant, now_ms)?;
    if grant.state != State::Active || (expiry == Expiry::Enforced && now_ms >= grant.deadline_ms) {
        return Err(StoreError::conflict("network grant is revoked or expired"));
    }

    if execution(connection, &grant.scope)?.spec.egress.policy() != Some(grant.policy) {
        return Err(StoreError::conflict(
            "network grant policy does not match the execution",
        ));
    }
    Ok(())
}

fn deadline(connection: &Connection, now_ms: i64, policy: &Policy) -> Result<i64> {
    let mut lifetime = policy.limits.lifetime_seconds;
    for reference in policy.brokers.values() {
        let Definition::Broker(route) = resolve_any(connection, *reference)?.definition else {
            return Err(StoreError::corrupt("invalid broker revision"));
        };
        lifetime = lifetime.min(route.limits.lifetime_seconds);
    }
    now_ms
        .checked_add(i64::from(lifetime) * SECOND_MS.cast_signed())
        .ok_or_else(|| StoreError::conflict("network grant deadline overflow"))
}

fn broker<'a>(target: &'a Target, policy: &Policy) -> Result<Option<&'a str>> {
    match target {
        Target::Proxy {
            destination,
            operation,
        } => {
            if !policy.permits(destination, *operation) {
                return Err(StoreError::conflict("restricted destination denied"));
            }
            Ok(None)
        }
        Target::Broker { route, .. } if policy.brokers.contains_key(route) => Ok(Some(route)),
        Target::Broker { .. } => Err(StoreError::conflict("broker route denied")),
    }
}

fn target_limits(
    connection: &Connection,
    policy: &Policy,
    target: &Target,
) -> Result<Option<Limits>> {
    let Some(name) = broker(target, policy)? else {
        return Ok(None);
    };
    let reference = policy
        .brokers
        .get(name)
        .ok_or_else(|| StoreError::conflict("broker route denied"))?;
    let Definition::Broker(route) = resolve_any(connection, *reference)?.definition else {
        return Err(StoreError::corrupt("invalid broker revision"));
    };
    let Target::Broker { method, path, .. } = target else {
        return Err(StoreError::conflict("invalid broker target"));
    };
    if !route.methods.contains(method) || !route.paths.contains(path) {
        return Err(StoreError::conflict("broker method or path denied"));
    }
    Ok(Some(route.limits))
}

fn admit(usage: &mut Usage, limits: &Limits) -> Result<()> {
    if usage.active >= limits.concurrent
        || usage.requests >= limits.requests
        || usage.bytes >= limits.bytes
    {
        return Err(StoreError::quota_exceeded(
            "restricted request or concurrency budget exhausted",
        ));
    }

    usage.active += 1;
    usage.requests += 1;
    Ok(())
}

fn charge(usage: &mut Usage, limits: &Limits, bytes: u64) -> Result<()> {
    let total = usage
        .bytes
        .checked_add(bytes)
        .filter(|total| *total <= limits.bytes)
        .ok_or(StoreError::quota_exceeded(
            "restricted byte budget exhausted",
        ))?;
    usage.bytes = total;
    Ok(())
}

fn broker_usage<'a>(grant: &'a mut Grant, route: &str) -> Result<&'a mut Usage> {
    grant
        .brokers
        .get_mut(route)
        .ok_or_else(|| StoreError::corrupt("missing broker accounting"))
}

fn release(grant: &mut Grant, target: &Target) -> Result<()> {
    grant.usage.active = grant
        .usage
        .active
        .checked_sub(1)
        .ok_or_else(|| StoreError::conflict("network cleanup accounting underflow"))?;
    if let Target::Broker { route, .. } = target {
        let usage = broker_usage(grant, route)?;
        usage.active = usage
            .active
            .checked_sub(1)
            .ok_or_else(|| StoreError::conflict("broker cleanup accounting underflow"))?;
    }
    Ok(())
}

fn owned_operation(connection: &Connection, id: RequestId, handle: &Handle) -> Result<Reservation> {
    let reservation = operation(connection, id)?
        .ok_or_else(|| StoreError::conflict("network operation unavailable"))?;
    if reservation.grant != handle.grant {
        return Err(StoreError::conflict(
            "network operation belongs to another grant",
        ));
    }
    Ok(reservation)
}

impl ControllerStore {
    pub fn get_attempt_egress_grant(&self, attempt: AttemptId) -> Result<Option<Grant>> {
        let tx = self.connection.snapshot()?;
        attempt_grant(&tx, attempt)?
            .map(|id| load(&tx, id))
            .transpose()
    }

    pub fn find_egress_grant(&self, id: EgressGrantId) -> Result<Grant> {
        load(&self.connection, id)
    }

    pub fn egress_request(
        &mut self,
        handle: &Handle,
        action: Action,
        now: UnixMillis,
    ) -> Result<Response> {
        let now_ms = millis(now)?;
        let reply = match action {
            Action::Check => Reply::Grant(self.authorize_egress_grant(handle, now)?),
            Action::Snapshot => {
                Reply::Snapshot(Box::new(self.authorized_egress_snapshot(handle, now)?))
            }
            Action::Reserve { id, target } => {
                Reply::Reservation(self.reserve_egress_operation(id, handle, target, now)?)
            }
            Action::Credit { id, through_bytes } => Reply::Reservation(
                self.reserve_available_egress_bytes(id, handle, through_bytes, now)?,
            ),
            Action::Dispatch { id } => {
                Reply::Reservation(self.dispatch_egress_operation(id, handle, now)?)
            }
            Action::Close { id, outcome } => {
                Reply::Reservation(self.close_egress_operation(id, handle, outcome)?)
            }
            Action::Cancel { id, target } => {
                Reply::Reservation(self.cancel_egress_operation(id, handle, target)?)
            }
            Action::Renew { id } => Reply::Grant(self.renew_egress_grant(id, handle, now)?),
        };
        Ok(Response { now_ms, reply })
    }
}

#[cfg(test)]
mod tests;
