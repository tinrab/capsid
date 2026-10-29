//! Journal-backed authority and credit reservations; release requires cleanup.

use std::io;
use std::num::NonZeroU64;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use super::{ControllerStore, StoreError, conflict, resolve};
use crate::domain::{DesiredState, EgressGrantId, Instance, ObservedState, RequestId};
use crate::egress::EgressPolicy;
use crate::egress::access::{Definition, Limits, Policy};
use crate::egress::grants::{
    Grant, Handle, Issue, OperationState, Outcome, Reservation, Scope, State, Target, Usage,
};

mod inspection;
#[cfg(test)]
mod tests;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS egress_grants (
            id TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id),
            attempt TEXT NOT NULL UNIQUE, record TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS egress_operations (
            id TEXT PRIMARY KEY, grant_id TEXT NOT NULL REFERENCES egress_grants(id), record TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS egress_operations_grant_id ON egress_operations(grant_id, id);
         DROP INDEX IF EXISTS egress_operations_grant;
         CREATE INDEX IF NOT EXISTS egress_operations_state
             ON egress_operations(grant_id, json_extract(record, '$.state.kind'), id);
         CREATE INDEX IF NOT EXISTS egress_operations_outcome
             ON egress_operations(grant_id, json_extract(record, '$.state.outcome'), id);
         CREATE TABLE IF NOT EXISTS egress_terminated (
            attempt TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id), record TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS egress_grant_requests (
            request TEXT PRIMARY KEY, record TEXT NOT NULL
         );",
    )?;
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Change {
    Issue { scope: Scope },
    Renew { handle: Handle },
    Replace { handle: Handle },
    Revoke { grant: EgressGrantId },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    change: Change,
    grant: EgressGrantId,
}

fn load(connection: &Connection, id: EgressGrantId) -> Result<Grant, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM egress_grants WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "network grant not found"))?;
    let grant: Grant = serde_json::from_str(&record)?;
    if grant.id != id {
        return Err(conflict("network grant identity mismatch"));
    }
    Ok(grant)
}

fn save(connection: &Connection, grant: &Grant) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO egress_grants VALUES(?1,?2,?3,?4)
        ON CONFLICT(id) DO UPDATE SET record=excluded.record",
        params![
            grant.id.to_string(),
            grant.scope.instance.to_string(),
            grant.scope.attempt.to_string(),
            serde_json::to_string(grant)?
        ],
    )?;
    Ok(())
}

fn operation(connection: &Connection, id: RequestId) -> Result<Option<Reservation>, StoreError> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM egress_operations WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    record
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn save_operation(connection: &Connection, reservation: &Reservation) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO egress_operations VALUES(?1,?2,?3)
        ON CONFLICT(id) DO UPDATE SET record=excluded.record",
        params![
            reservation.id.to_string(),
            reservation.grant.to_string(),
            serde_json::to_string(reservation)?
        ],
    )?;
    Ok(())
}

fn replay(
    connection: &Connection,
    id: RequestId,
    change: &Change,
) -> Result<Option<Grant>, StoreError> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM egress_grant_requests WHERE request=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(record) = record else {
        return Ok(None);
    };
    let receipt: Receipt = serde_json::from_str(&record)?;
    if receipt.change != *change {
        return Err(conflict(
            "network grant request ID was used with different input",
        ));
    }
    // Return present authority: replaying an old receipt cannot resurrect access.
    Ok(Some(load(connection, receipt.grant)?))
}

fn receipt(
    connection: &Connection,
    id: RequestId,
    change: Change,
    grant: EgressGrantId,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO egress_grant_requests VALUES(?1,?2)",
        params![
            id.to_string(),
            serde_json::to_string(&Receipt { change, grant })?
        ],
    )?;
    Ok(())
}

fn execution(connection: &Connection, scope: &Scope) -> Result<Instance, StoreError> {
    let terminated: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM egress_terminated WHERE attempt=?1)",
        [scope.attempt.to_string()],
        |row| row.get(0),
    )?;
    if terminated {
        return Err(conflict("network execution termination was confirmed"));
    }
    let record: String = connection.query_row(
        "SELECT record FROM instances WHERE id=?1",
        [scope.instance.to_string()],
        |row| row.get(0),
    )?;
    let instance: Instance = serde_json::from_str(&record)?;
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
        return Err(conflict("network grant execution owner is not current"));
    }
    Ok(instance)
}

fn policy(connection: &Connection, grant: &Grant) -> Result<Policy, StoreError> {
    let Definition::Policy(policy) = resolve(connection, grant.policy)?.definition else {
        return Err(conflict("network grant does not reference a policy"));
    };
    Ok(policy)
}

fn scope(grant: &Grant, handle: &Handle) -> Result<(), StoreError> {
    if grant.id != handle.grant
        || grant.scope != handle.scope
        || grant.generation != handle.generation
    {
        return Err(conflict("network grant scope or generation is not current"));
    }
    Ok(())
}

fn clock(grant: &Grant, now: i64) -> Result<(), StoreError> {
    if now < 0 || now < grant.observed_millis {
        return Err(conflict("network authority clock moved backwards"));
    }
    Ok(())
}

fn current(
    connection: &Connection,
    grant: &Grant,
    handle: &Handle,
    now: i64,
    require_deadline: bool,
) -> Result<(), StoreError> {
    scope(grant, handle)?;
    clock(grant, now)?;
    if grant.state != State::Active || (require_deadline && now >= grant.deadline_millis) {
        return Err(conflict("network grant is revoked or expired"));
    }
    if execution(connection, &grant.scope)?.spec.egress != EgressPolicy::Restricted(grant.policy) {
        return Err(conflict(
            "network grant policy does not match the execution",
        ));
    }
    Ok(())
}

fn deadline(connection: &Connection, now: i64, policy: &Policy) -> Result<i64, StoreError> {
    if now < 0 {
        return Err(conflict("invalid network authority time"));
    }
    let mut lifetime = policy.limits.lifetime_seconds;
    for reference in policy.brokers.values() {
        let Definition::Broker(route) = resolve(connection, *reference)?.definition else {
            return Err(conflict("invalid broker revision"));
        };
        lifetime = lifetime.min(route.limits.lifetime_seconds);
    }
    now.checked_add(i64::from(lifetime) * 1000)
        .ok_or_else(|| conflict("network grant deadline overflow"))
}

fn broker<'a>(target: &'a Target, policy: &Policy) -> Result<Option<&'a str>, StoreError> {
    match target {
        Target::Proxy {
            destination,
            operation,
        } => {
            if !policy.permits(destination, *operation) {
                return Err(conflict("restricted destination denied"));
            }
            Ok(None)
        }
        Target::Broker { route, .. } if policy.brokers.contains_key(route) => Ok(Some(route)),
        Target::Broker { .. } => Err(conflict("broker route denied")),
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
        .ok_or_else(|| conflict("broker route denied"))?;
    let Definition::Broker(route) = resolve(connection, *reference)?.definition else {
        return Err(conflict("invalid broker revision"));
    };
    let Target::Broker { method, path, .. } = target else {
        return Err(conflict("invalid broker target"));
    };
    if !route.methods.contains(method) || !route.paths.contains(path) {
        return Err(conflict("broker method or path denied"));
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

fn owned_operation(
    connection: &Connection,
    id: RequestId,
    handle: &Handle,
) -> Result<Reservation, StoreError> {
    let reservation =
        operation(connection, id)?.ok_or_else(|| conflict("network operation unavailable"))?;
    if reservation.grant != handle.grant || reservation.generation != handle.generation {
        return Err(conflict(
            "network operation belongs to another grant or generation",
        ));
    }
    Ok(reservation)
}

impl ControllerStore {
    pub(crate) fn egress_grant_for_attempt(
        &self,
        attempt: crate::domain::AttemptId,
    ) -> Result<Option<Grant>, StoreError> {
        let id: Option<String> = self
            .connection
            .query_row(
                "SELECT id FROM egress_grants WHERE attempt=?1",
                [attempt.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        id.map(|id| {
            load(
                &self.connection,
                id.parse()
                    .map_err(|_| conflict("invalid network grant identity"))?,
            )
        })
        .transpose()
    }
    /// Apply one accounting operation after a transport adapter authenticates the
    /// real owner. Credential bytes use their separate bounded delivery path.
    pub fn egress_request(
        &mut self,
        handle: &Handle,
        action: crate::egress::grants::Action,
        now: i64,
    ) -> Result<crate::egress::grants::Response, StoreError> {
        use crate::egress::grants::{Action, Reply, Response};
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
            Action::Renew { request_id } => {
                Reply::Grant(self.renew_egress_grant(request_id, handle, now)?)
            }
        };
        Ok(Response {
            now_millis: now,
            reply,
        })
    }

    /// Resolve a pinned broker credential only for a current admitted operation.
    /// Transport adapters establish the actual local/enrolled owner first.
    pub fn egress_credential(
        &self,
        handle: &Handle,
        id: RequestId,
        key: &crate::secrets::HostKey,
        now_millis: i64,
    ) -> Result<crate::secrets::Value, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_millis, true)?;
        let operation = owned_operation(&self.connection, id, handle)?;
        if operation.state != OperationState::Admitted || now_millis >= operation.deadline_millis {
            return Err(conflict(
                "broker credential requires an active undispatched operation",
            ));
        }
        let policy = policy(&self.connection, &grant)?;
        target_limits(&self.connection, &policy, &operation.target)?;
        let Target::Broker { route, .. } = operation.target else {
            return Err(conflict(
                "proxy operations cannot retrieve broker credentials",
            ));
        };
        let reference = policy
            .brokers
            .get(&route)
            .ok_or_else(|| conflict("broker route denied"))?;
        let Definition::Broker(route) = resolve(&self.connection, *reference)?.definition else {
            return Err(conflict("invalid broker revision"));
        };
        let value = self.resolve_secret(key, route.secret)?;
        if value.expose().is_empty()
            || value.expose().len() > 4096
            || !value.expose().iter().all(|byte| (33..=126).contains(byte))
        {
            return Err(conflict(
                "broker credential must contain 1..4096 visible ASCII bytes",
            ));
        }
        Ok(value)
    }

    /// Fence and close all handler accounting after the execution owner proves
    /// the supervisor, VMM, and network helpers have terminated. Never call this
    /// merely because a grant expired or a peer disconnected.
    pub fn confirm_egress_termination(
        &mut self,
        owner: &Scope,
        now_millis: i64,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id: Option<String> = tx
            .query_row(
                "SELECT id FROM egress_grants WHERE attempt=?1",
                [owner.attempt.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let old: Option<String> = tx
            .query_row(
                "SELECT record FROM egress_terminated WHERE attempt=?1",
                [owner.attempt.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let already_confirmed = old.is_some();
        if let Some(old) = old
            && serde_json::from_str::<Scope>(&old)? != *owner
        {
            return Err(conflict("terminated network grant scope mismatch"));
        }
        if let Some(id) = &id {
            let grant = load(
                &tx,
                id.parse()
                    .map_err(|_| conflict("invalid retained network grant identity"))?,
            )?;
            if &grant.scope != owner {
                return Err(conflict("terminated network grant scope mismatch"));
            }
            if already_confirmed
                && grant.usage.active == 0
                && matches!(grant.state, State::Revoked { .. })
            {
                return Ok(());
            }
        }
        if already_confirmed && id.is_none() {
            return Ok(());
        }
        tx.execute(
            "INSERT OR IGNORE INTO egress_terminated VALUES(?1,?2,?3)",
            params![
                owner.attempt.to_string(),
                owner.instance.to_string(),
                serde_json::to_string(owner)?
            ],
        )?;
        let Some(id) = id else {
            tx.commit()?;
            return Ok(());
        };
        let mut grant = load(
            &tx,
            id.parse()
                .map_err(|_| conflict("invalid retained network grant identity"))?,
        )?;
        if &grant.scope != owner {
            return Err(conflict("terminated network grant scope mismatch"));
        }
        if grant.state == State::Active {
            grant.state = State::Revoked {
                at_millis: now_millis.max(grant.observed_millis),
            };
        }
        let records = {
            let mut statement = tx.prepare("SELECT record FROM egress_operations WHERE grant_id=?1 AND json_extract(record,'$.state.kind') != 'closed' LIMIT 65")?;
            statement
                .query_map([id], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        if records.len() > 64 {
            return Err(conflict("network handler accounting exceeds its bound"));
        }
        for record in records {
            let mut operation: Reservation = serde_json::from_str(&record)?;
            let outcome = match operation.state {
                OperationState::Admitted => Outcome::Cancelled,
                OperationState::Dispatched => Outcome::Uncertain,
                OperationState::Closed { .. } => {
                    return Err(conflict("invalid pending network handler"));
                }
            };
            grant.usage.active = grant
                .usage
                .active
                .checked_sub(1)
                .ok_or_else(|| conflict("network cleanup accounting underflow"))?;
            if let Target::Broker { route, .. } = &operation.target {
                let usage = grant
                    .brokers
                    .get_mut(route)
                    .ok_or_else(|| conflict("missing broker accounting"))?;
                usage.active = usage
                    .active
                    .checked_sub(1)
                    .ok_or_else(|| conflict("broker cleanup accounting underflow"))?;
            }
            operation.state = OperationState::Closed { outcome };
            save_operation(&tx, &operation)?;
        }
        if grant.usage.active != 0 || grant.brokers.values().any(|usage| usage.active != 0) {
            return Err(conflict(
                "network handlers remain after termination recovery",
            ));
        }
        save(&tx, &grant)?;
        tx.commit()?;
        Ok(())
    }

    /// Recover the accepted attempt's grant without creating a second allowance.
    /// The caller establishes scope from placement and its actual node identity.
    pub fn ensure_egress_grant(
        &mut self,
        scope: Scope,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let id: Option<String> = self
            .connection
            .query_row(
                "SELECT id FROM egress_grants WHERE attempt=?1",
                [scope.attempt.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(id) = id {
            let grant = self.egress_grant(
                id.parse()
                    .map_err(|_| conflict("invalid retained network grant identity"))?,
            )?;
            let handle = Handle {
                grant: grant.id,
                scope,
                generation: grant.generation,
            };
            current(&self.connection, &grant, &handle, now_millis, false)?;
            Ok(grant)
        } else {
            self.issue_egress_grant(
                Issue {
                    request_id: RequestId::new(),
                    scope,
                },
                now_millis,
            )
        }
    }

    /// Check present execution authority without returning configuration snapshots.
    pub fn authorize_egress_grant(
        &self,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_millis, true)?;
        Ok(grant)
    }
    /// Authorize gateway metadata against current placement, policy, and lifetime.
    /// Transport adapters must first establish the supplied handle's real owner.
    pub fn authorized_egress_snapshot(
        &self,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<crate::egress::grants::Snapshot, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_millis, true)?;
        let policy = policy(&self.connection, &grant)?;
        let mut brokers = std::collections::BTreeMap::new();
        for (name, reference) in &policy.brokers {
            let Definition::Broker(route) = resolve(&self.connection, *reference)?.definition
            else {
                return Err(conflict("invalid broker revision"));
            };
            brokers.insert(name.clone(), route);
        }
        Ok(crate::egress::grants::Snapshot {
            grant,
            policy,
            brokers,
        })
    }

    /// Issue exactly one grant per accepted attempt. The caller authenticates scope.
    pub fn issue_egress_grant(
        &mut self,
        request: Issue,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let authority = self.authority_epoch()?.0;
        let change = Change::Issue {
            scope: request.scope.clone(),
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(grant) = replay(&tx, request.request_id, &change)? {
            return Ok(grant);
        }
        let instance = execution(&tx, &request.scope)?;
        let EgressPolicy::Restricted(reference) = instance.spec.egress else {
            return Err(conflict("execution has no restricted policy"));
        };
        super::validate_selection(&tx, instance.spec.egress)?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM egress_grants WHERE attempt=?1)",
            [request.scope.attempt.to_string()],
            |row| row.get(0),
        )?;
        if exists {
            return Err(conflict(
                "attempt already owns a network grant; renew or revoke it",
            ));
        }
        let Definition::Policy(policy) = resolve(&tx, reference)?.definition else {
            return Err(conflict("invalid restricted policy"));
        };
        let grant = Grant {
            id: EgressGrantId::new(),
            authority,
            scope: request.scope,
            policy: reference,
            generation: NonZeroU64::MIN,
            issued_millis: now_millis,
            observed_millis: now_millis,
            deadline_millis: deadline(&tx, now_millis, &policy)?,
            state: State::Active,
            usage: Usage::default(),
            brokers: policy
                .brokers
                .keys()
                .map(|name| (name.clone(), Usage::default()))
                .collect(),
        };
        save(&tx, &grant)?;
        receipt(&tx, request.request_id, change, grant.id)?;
        tx.commit()?;
        Ok(grant)
    }

    /// Read metadata, including active cleanup ownership after expiry or revocation.
    /// This read does not authorize gateway I/O.
    pub fn egress_grant(&self, id: EgressGrantId) -> Result<Grant, StoreError> {
        load(&self.connection, id)
    }

    /// Renew current execution authority without replenishing spent allowances.
    pub fn renew_egress_grant(
        &mut self,
        request: RequestId,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Renew {
            handle: handle.clone(),
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(grant) = replay(&tx, request, &change)? {
            return Ok(grant);
        }
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, false)?;
        grant.deadline_millis = deadline(&tx, now_millis, &policy(&tx, &grant)?)?;
        grant.observed_millis = now_millis;
        save(&tx, &grant)?;
        receipt(&tx, request, change, grant.id)?;
        tx.commit()?;
        Ok(grant)
    }

    /// Accept terminal revocation. Handler reservations survive until cleanup ack.
    pub fn revoke_egress_grant(
        &mut self,
        request: RequestId,
        id: EgressGrantId,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Revoke { grant: id };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(grant) = replay(&tx, request, &change)? {
            return Ok(grant);
        }
        let mut grant = load(&tx, id)?;
        clock(&grant, now_millis)?;
        if grant.state == State::Active {
            grant.state = State::Revoked {
                at_millis: now_millis,
            };
        }
        grant.observed_millis = now_millis;
        save(&tx, &grant)?;
        receipt(&tx, request, change, id)?;
        tx.commit()?;
        Ok(grant)
    }

    /// Fence a prior gateway after all its handlers acknowledged termination.
    /// Cumulative allowances and the existing deadline remain unchanged.
    pub fn replace_egress_owner(
        &mut self,
        request: RequestId,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Replace {
            handle: handle.clone(),
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(grant) = replay(&tx, request, &change)? {
            return Ok(grant);
        }
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, false)?;
        if grant.usage.active != 0 {
            return Err(StoreError::Busy(
                "previous network handlers still own cleanup",
            ));
        }
        grant.generation = grant
            .generation
            .checked_add(1)
            .ok_or_else(|| conflict("network generation limit reached"))?;
        grant.observed_millis = now_millis;
        save(&tx, &grant)?;
        receipt(&tx, request, change, grant.id)?;
        tx.commit()?;
        Ok(grant)
    }

    /// Admit an exact target once. A replay returns dispatch evidence, never a retry.
    pub fn reserve_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        target: Target,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, true)?;
        if let Some(old) = operation(&tx, id)? {
            if old.grant != handle.grant
                || old.generation != handle.generation
                || old.target != target
            {
                return Err(conflict(
                    "network operation ID was used with different input",
                ));
            }
            if now_millis >= old.deadline_millis {
                return Err(conflict("network operation deadline expired"));
            }
            return Ok(old);
        }
        let policy = policy(&tx, &grant)?;
        let route_limits = target_limits(&tx, &policy, &target)?;
        let idle_seconds = route_limits
            .as_ref()
            .map_or(policy.limits.idle_seconds, |limits| {
                policy.limits.idle_seconds.min(limits.idle_seconds)
            });
        admit(&mut grant.usage, &policy.limits)?;
        if let Some(limits) = route_limits {
            let name = broker(&target, &policy)?.ok_or_else(|| conflict("missing broker route"))?;
            admit(
                grant
                    .brokers
                    .get_mut(name)
                    .ok_or_else(|| conflict("missing broker accounting"))?,
                &limits,
            )?;
        }
        grant.observed_millis = now_millis;
        let reservation = Reservation {
            id,
            grant: grant.id,
            generation: grant.generation,
            target,
            deadline_millis: grant.deadline_millis,
            idle_seconds,
            bytes: 0,
            state: OperationState::Admitted,
        };
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    /// Reserve cumulative byte credit before I/O. Retrying the same total is safe.
    /// Credit is never refunded; unused credit remains charged after cancellation.
    pub fn reserve_egress_bytes(
        &mut self,
        id: RequestId,
        handle: &Handle,
        through_bytes: u64,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        self.reserve_bytes(id, handle, through_bytes, now_millis, false)
    }

    /// Reserve available credit up to a cumulative target. A partial reply consumes
    /// the remaining allowance; replaying that target cannot replenish it.
    pub fn reserve_available_egress_bytes(
        &mut self,
        id: RequestId,
        handle: &Handle,
        through_bytes: u64,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        self.reserve_bytes(id, handle, through_bytes, now_millis, true)
    }

    fn reserve_bytes(
        &mut self,
        id: RequestId,
        handle: &Handle,
        through_bytes: u64,
        now_millis: i64,
        partial: bool,
    ) -> Result<Reservation, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, true)?;
        let mut reservation = owned_operation(&tx, id, handle)?;
        if now_millis >= reservation.deadline_millis {
            return Err(conflict("network operation deadline expired"));
        }
        if matches!(reservation.state, OperationState::Closed { .. }) {
            return Err(conflict("network operation is already closed"));
        }
        let mut additional = through_bytes
            .checked_sub(reservation.bytes)
            .ok_or_else(|| conflict("network byte credit cannot move backwards"))?;
        let policy = policy(&tx, &grant)?;
        let route_limits = target_limits(&tx, &policy, &reservation.target)?;
        if partial {
            additional = additional.min(policy.limits.bytes.saturating_sub(grant.usage.bytes));
            if let Some(limits) = &route_limits {
                let name = broker(&reservation.target, &policy)?
                    .ok_or_else(|| conflict("missing broker route"))?;
                let usage = grant
                    .brokers
                    .get(name)
                    .ok_or_else(|| conflict("missing broker accounting"))?;
                additional = additional.min(limits.bytes.saturating_sub(usage.bytes));
            }
        }
        charge(&mut grant.usage, &policy.limits, additional)?;
        if let Some(limits) = route_limits {
            let name = broker(&reservation.target, &policy)?
                .ok_or_else(|| conflict("missing broker route"))?;
            charge(
                grant
                    .brokers
                    .get_mut(name)
                    .ok_or_else(|| conflict("missing broker accounting"))?,
                &limits,
                additional,
            )?;
        }
        grant.observed_millis = now_millis;
        reservation.bytes = reservation
            .bytes
            .checked_add(additional)
            .ok_or_else(|| conflict("network byte credit overflow"))?;
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    /// Record dispatch before upstream I/O. Recovered dispatch must not be replayed.
    pub fn dispatch_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, true)?;
        let mut reservation = owned_operation(&tx, id, handle)?;
        if now_millis >= reservation.deadline_millis {
            return Err(conflict("network operation deadline expired"));
        }
        if matches!(reservation.state, OperationState::Closed { .. }) {
            return Err(conflict("network operation is already closed"));
        }
        reservation.state = OperationState::Dispatched;
        grant.observed_millis = now_millis;
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    /// Acknowledge actual handler termination, including for revoked/stopped work.
    /// Release concurrency only; byte and request charges remain spent.
    pub fn close_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        outcome: Outcome,
    ) -> Result<Reservation, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut grant = load(&tx, handle.grant)?;
        // Cleanup is allowed after expiry or VM stop, but never for another owner.
        if grant.scope != handle.scope {
            return Err(conflict("network cleanup scope mismatch"));
        }
        let mut reservation = owned_operation(&tx, id, handle)?;
        match reservation.state {
            OperationState::Closed { outcome: old } if old == outcome => return Ok(reservation),
            OperationState::Admitted if outcome == Outcome::Cancelled => {}
            OperationState::Dispatched
                if matches!(outcome, Outcome::Completed | Outcome::Uncertain) => {}
            _ => {
                return Err(conflict(
                    "network cleanup contradicts retained dispatch evidence",
                ));
            }
        }
        scope(&grant, handle)?;
        grant.usage.active = grant
            .usage
            .active
            .checked_sub(1)
            .ok_or_else(|| conflict("network cleanup accounting underflow"))?;
        if let Target::Broker { route, .. } = &reservation.target {
            let usage = grant
                .brokers
                .get_mut(route)
                .ok_or_else(|| conflict("missing broker accounting"))?;
            usage.active = usage
                .active
                .checked_sub(1)
                .ok_or_else(|| conflict("broker cleanup accounting underflow"))?;
        }
        reservation.state = OperationState::Closed { outcome };
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    /// Fence a possibly in-flight admission after the handler has terminated.
    /// Missing admissions receive a cancellation tombstone before any late reply
    /// can authorize I/O. Tombstones consume request allowance and are bounded by it.
    pub fn cancel_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        target: Target,
    ) -> Result<Reservation, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut grant = load(&tx, handle.grant)?;
        scope(&grant, handle)?;
        if let Some(reservation) = operation(&tx, id)? {
            if reservation.grant != handle.grant
                || reservation.generation != handle.generation
                || reservation.target != target
            {
                return Err(conflict("network cancellation input mismatch"));
            }
            let outcome = match reservation.state {
                OperationState::Admitted => Outcome::Cancelled,
                OperationState::Dispatched => Outcome::Uncertain,
                OperationState::Closed { .. } => return Ok(reservation),
            };
            drop(tx);
            return self.close_egress_operation(id, handle, outcome);
        }
        let policy = policy(&tx, &grant)?;
        let route_limits = target_limits(&tx, &policy, &target)?;
        let reservation = Reservation {
            id,
            grant: grant.id,
            generation: grant.generation,
            target,
            deadline_millis: grant.deadline_millis,
            idle_seconds: policy.limits.idle_seconds,
            bytes: 0,
            state: OperationState::Closed {
                outcome: Outcome::Cancelled,
            },
        };
        // Exhausted immutable overall allowances already fence every possible
        // late admission. Do not grow an uncharged cancellation ledger forever.
        if grant.usage.requests >= policy.limits.requests
            || grant.usage.bytes >= policy.limits.bytes
        {
            return Ok(reservation);
        }
        grant.usage.requests += 1;
        if let Some(limits) = route_limits {
            let name = broker(&reservation.target, &policy)?
                .ok_or_else(|| conflict("missing broker route"))?;
            let usage = grant
                .brokers
                .get_mut(name)
                .ok_or_else(|| conflict("missing broker accounting"))?;
            usage.requests = usage.requests.saturating_add(1).min(limits.requests);
        }
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }
}
