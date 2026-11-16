mod inspection;

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records, resolve,
};
use crate::{
    domain::{AttemptId, DesiredState, EgressGrantId, Instance, ObservedState, RequestId},
    egress::{
        access::{Definition, Limits, Policy},
        grants::{
            Grant, Handle, Issue, OperationState, Outcome, Reservation, Scope, Snapshot, State,
            Target, Usage,
        },
    },
    store::Resource,
};

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS egress_grants (
            id TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id),
            attempt TEXT NOT NULL UNIQUE, record TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS egress_operations (
            id TEXT PRIMARY KEY, grant_id TEXT NOT NULL REFERENCES egress_grants(id), record TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS egress_operations_grant_id ON egress_operations(grant_id, id);
         CREATE INDEX IF NOT EXISTS egress_operations_state
             ON egress_operations(grant_id, json_extract(record, '$.state.kind'), id);
         CREATE INDEX IF NOT EXISTS egress_operations_outcome
             ON egress_operations(grant_id, json_extract(record, '$.state.outcome'), id);
         CREATE TABLE IF NOT EXISTS egress_terminated (
            attempt TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id), record TEXT NOT NULL
         );",
    )?;
    Ok(())
}

const PUT_GRANT: &str = "
    INSERT INTO egress_grants VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const PUT_OPERATION: &str = "
    INSERT INTO egress_operations VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const PENDING_OPERATIONS: &str = "
    SELECT record FROM egress_operations
    WHERE grant_id = ?1 AND json_extract(record, '$.state.kind') != 'closed'
    LIMIT 65";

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

    let record: String = connection.query_row(
        "SELECT record FROM instances WHERE id = ?1",
        [scope.instance],
        |row| row.get(0),
    )?;
    let instance: Instance = records::decode(&record)?;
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

fn clock(grant: &Grant, now: i64) -> Result<(), StoreError> {
    if now < 0 || now < grant.observed_millis {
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
    now: i64,
    require_deadline: bool,
) -> Result<(), StoreError> {
    scope(grant, handle)?;
    clock(grant, now)?;
    if grant.state != State::Active || (require_deadline && now >= grant.deadline_millis) {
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

fn deadline(connection: &Connection, now: i64, policy: &Policy) -> Result<i64, StoreError> {
    if now < 0 {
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
    now.checked_add(i64::from(lifetime) * 1000)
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
    pub(crate) fn egress_grant_for_attempt(
        &self,
        attempt: AttemptId,
    ) -> Result<Option<Grant>, StoreError> {
        attempt_grant(&self.connection, attempt)?
            .map(|id| load(&self.connection, id))
            .transpose()
    }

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
            return Err(StoreError::Conflict(
                "broker credential requires an active undispatched operation".into(),
            ));
        }

        let policy = policy(&self.connection, &grant)?;
        target_limits(&self.connection, &policy, &operation.target)?;
        let Target::Broker { route, .. } = operation.target else {
            return Err(StoreError::Conflict(
                "proxy operations cannot retrieve broker credentials".into(),
            ));
        };
        let reference = policy
            .brokers
            .get(&route)
            .ok_or_else(|| StoreError::Conflict("broker route denied".into()))?;
        let Definition::Broker(route) = resolve(&self.connection, *reference)?.definition else {
            return Err(StoreError::Conflict("invalid broker revision".into()));
        };
        let value = self.resolve_secret(key, route.secret)?;
        if value.expose().is_empty()
            || value.expose().len() > 4096
            || !value.expose().iter().all(|byte| (33..=126).contains(byte))
        {
            return Err(StoreError::Conflict(
                "broker credential must contain 1..4096 visible ASCII bytes".into(),
            ));
        }
        Ok(value)
    }

    pub fn confirm_egress_termination(
        &mut self,
        owner: &Scope,
        now_millis: i64,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let id = attempt_grant(&tx, owner.attempt)?;
        let old: Option<Scope> = records::get(
            &tx,
            "SELECT record FROM egress_terminated WHERE attempt = ?1",
            [owner.attempt],
        )?;
        let already_confirmed = old.is_some();
        if let Some(old) = old
            && old != *owner
        {
            return Err(StoreError::Conflict(
                "terminated network grant scope mismatch".into(),
            ));
        }

        if let Some(id) = id {
            let grant = load(&tx, id)?;
            if &grant.scope != owner {
                return Err(StoreError::Conflict(
                    "terminated network grant scope mismatch".into(),
                ));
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
            "INSERT OR IGNORE INTO egress_terminated VALUES (?1, ?2, ?3)",
            params![owner.attempt, owner.instance, records::encode(owner)?],
        )?;
        let Some(id) = id else {
            tx.commit()?;
            return Ok(());
        };
        let mut grant = load(&tx, id)?;
        if &grant.scope != owner {
            return Err(StoreError::Conflict(
                "terminated network grant scope mismatch".into(),
            ));
        }

        if grant.state == State::Active {
            grant.state = State::Revoked {
                at_millis: now_millis.max(grant.observed_millis),
            };
        }

        let pending: Vec<Reservation> = records::list(&tx, PENDING_OPERATIONS, [id])?;
        if pending.len() > 64 {
            return Err(StoreError::Conflict(
                "network handler accounting exceeds its bound".into(),
            ));
        }

        for mut operation in pending {
            let outcome = match operation.state {
                OperationState::Admitted => Outcome::Cancelled,
                OperationState::Dispatched => Outcome::Uncertain,
                OperationState::Closed { .. } => {
                    return Err(StoreError::Conflict(
                        "invalid pending network handler".into(),
                    ));
                }
            };
            grant.usage.active = grant.usage.active.checked_sub(1).ok_or_else(|| {
                StoreError::Conflict("network cleanup accounting underflow".into())
            })?;
            if let Target::Broker { route, .. } = &operation.target {
                let usage = grant
                    .brokers
                    .get_mut(route)
                    .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))?;
                usage.active = usage.active.checked_sub(1).ok_or_else(|| {
                    StoreError::Conflict("broker cleanup accounting underflow".into())
                })?;
            }

            operation.state = OperationState::Closed { outcome };
            save_operation(&tx, &operation)?;
        }

        if grant.usage.active != 0 || grant.brokers.values().any(|usage| usage.active != 0) {
            return Err(StoreError::Conflict(
                "network handlers remain after termination recovery".into(),
            ));
        }

        save(&tx, &grant)?;
        tx.commit()?;
        Ok(())
    }

    pub fn ensure_egress_grant(
        &mut self,
        scope: Scope,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        if let Some(id) = attempt_grant(&self.connection, scope.attempt)? {
            let grant = self.egress_grant(id)?;
            let handle = Handle {
                grant: grant.id,
                scope,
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

    pub fn authorize_egress_grant(
        &self,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_millis, true)?;
        Ok(grant)
    }

    pub fn authorized_egress_snapshot(
        &self,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Snapshot, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_millis, true)?;
        let policy = policy(&self.connection, &grant)?;
        let mut brokers = BTreeMap::new();
        for (name, reference) in &policy.brokers {
            let Definition::Broker(route) = resolve(&self.connection, *reference)?.definition
            else {
                return Err(StoreError::Conflict("invalid broker revision".into()));
            };
            brokers.insert(name.clone(), route);
        }
        Ok(Snapshot {
            grant,
            policy,
            brokers,
        })
    }

    pub fn issue_egress_grant(
        &mut self,
        request: Issue,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let authority = self.authority_epoch()?.0;
        let change = Change::Issue {
            scope: request.scope.clone(),
        };
        let tx = self.connection.write()?;
        if let Some(grant) = previous(&tx, request.request_id, &change)? {
            return Ok(grant);
        }

        let instance = execution(&tx, &request.scope)?;
        let Some(reference) = instance.spec.egress.policy() else {
            return Err(StoreError::Conflict(
                "execution has no restricted or brokered policy".into(),
            ));
        };
        super::validate_selection(&tx, instance.spec.egress)?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM egress_grants WHERE attempt = ?1)",
            [request.scope.attempt],
        )? {
            return Err(StoreError::Conflict(
                "attempt already owns a network grant; renew or revoke it".into(),
            ));
        }

        let Definition::Policy(policy) = resolve(&tx, reference)?.definition else {
            return Err(StoreError::Conflict("invalid restricted policy".into()));
        };
        let grant = Grant {
            id: EgressGrantId::new(),
            authority,
            scope: request.scope,
            policy: reference,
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
        let receipt = Receipt {
            change,
            grant: grant.id,
        };
        receipts::insert(&tx, RequestKind::EgressGrant, request.request_id, &receipt)?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn egress_grant(&self, id: EgressGrantId) -> Result<Grant, StoreError> {
        load(&self.connection, id)
    }

    pub fn renew_egress_grant(
        &mut self,
        request: RequestId,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Renew {
            handle: handle.clone(),
        };
        let tx = self.connection.write()?;
        if let Some(grant) = previous(&tx, request, &change)? {
            return Ok(grant);
        }

        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, false)?;
        grant.deadline_millis = deadline(&tx, now_millis, &policy(&tx, &grant)?)?;
        grant.observed_millis = now_millis;
        save(&tx, &grant)?;
        let receipt = Receipt {
            change,
            grant: grant.id,
        };
        receipts::insert(&tx, RequestKind::EgressGrant, request, &receipt)?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn revoke_egress_grant(
        &mut self,
        request: RequestId,
        id: EgressGrantId,
        now_millis: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Revoke { grant: id };
        let tx = self.connection.write()?;
        if let Some(grant) = previous(&tx, request, &change)? {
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
        let receipt = Receipt { change, grant: id };
        receipts::insert(&tx, RequestKind::EgressGrant, request, &receipt)?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn reserve_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        target: Target,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, true)?;
        if let Some(old) = operation(&tx, id)? {
            if old.grant != handle.grant || old.target != target {
                return Err(StoreError::Conflict(
                    "network operation ID was used with different input".into(),
                ));
            }

            if now_millis >= old.deadline_millis {
                return Err(StoreError::Conflict(
                    "network operation deadline expired".into(),
                ));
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
            let name = broker(&target, &policy)?
                .ok_or_else(|| StoreError::Conflict("missing broker route".into()))?;
            admit(
                grant
                    .brokers
                    .get_mut(name)
                    .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))?,
                &limits,
            )?;
        }

        grant.observed_millis = now_millis;
        let reservation = Reservation {
            id,
            grant: grant.id,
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

    pub fn reserve_egress_bytes(
        &mut self,
        id: RequestId,
        handle: &Handle,
        through_bytes: u64,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        self.reserve_bytes(id, handle, through_bytes, now_millis, false)
    }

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
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, true)?;
        let mut reservation = owned_operation(&tx, id, handle)?;
        if now_millis >= reservation.deadline_millis {
            return Err(StoreError::Conflict(
                "network operation deadline expired".into(),
            ));
        }

        if matches!(reservation.state, OperationState::Closed { .. }) {
            return Err(StoreError::Conflict(
                "network operation is already closed".into(),
            ));
        }

        let mut additional = through_bytes
            .checked_sub(reservation.bytes)
            .ok_or_else(|| {
                StoreError::Conflict("network byte credit cannot move backwards".into())
            })?;
        let policy = policy(&tx, &grant)?;
        let route_limits = target_limits(&tx, &policy, &reservation.target)?;
        if partial {
            additional = additional.min(policy.limits.bytes.saturating_sub(grant.usage.bytes));
            if let Some(limits) = &route_limits {
                let name = broker(&reservation.target, &policy)?
                    .ok_or_else(|| StoreError::Conflict("missing broker route".into()))?;
                let usage = grant
                    .brokers
                    .get(name)
                    .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))?;
                additional = additional.min(limits.bytes.saturating_sub(usage.bytes));
            }
        }

        charge(&mut grant.usage, &policy.limits, additional)?;
        if let Some(limits) = route_limits {
            let name = broker(&reservation.target, &policy)?
                .ok_or_else(|| StoreError::Conflict("missing broker route".into()))?;
            charge(
                grant
                    .brokers
                    .get_mut(name)
                    .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))?,
                &limits,
                additional,
            )?;
        }

        grant.observed_millis = now_millis;
        reservation.bytes = reservation
            .bytes
            .checked_add(additional)
            .ok_or_else(|| StoreError::Conflict("network byte credit overflow".into()))?;
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    pub fn dispatch_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        now_millis: i64,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_millis, true)?;
        let mut reservation = owned_operation(&tx, id, handle)?;
        if now_millis >= reservation.deadline_millis {
            return Err(StoreError::Conflict(
                "network operation deadline expired".into(),
            ));
        }

        if matches!(reservation.state, OperationState::Closed { .. }) {
            return Err(StoreError::Conflict(
                "network operation is already closed".into(),
            ));
        }

        reservation.state = OperationState::Dispatched;
        grant.observed_millis = now_millis;
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    pub fn close_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        outcome: Outcome,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        // Cleanup is allowed after expiry or VM stop, but never for another owner.
        if grant.scope != handle.scope {
            return Err(StoreError::Conflict(
                "network cleanup scope mismatch".into(),
            ));
        }

        let mut reservation = owned_operation(&tx, id, handle)?;
        match reservation.state {
            OperationState::Closed { outcome: old } if old == outcome => return Ok(reservation),
            OperationState::Admitted if outcome == Outcome::Cancelled => {}
            OperationState::Dispatched
                if matches!(outcome, Outcome::Completed | Outcome::Uncertain) => {}
            _ => {
                return Err(StoreError::Conflict(
                    "network cleanup contradicts retained dispatch evidence".into(),
                ));
            }
        }

        scope(&grant, handle)?;
        grant.usage.active =
            grant.usage.active.checked_sub(1).ok_or_else(|| {
                StoreError::Conflict("network cleanup accounting underflow".into())
            })?;
        if let Target::Broker { route, .. } = &reservation.target {
            let usage = grant
                .brokers
                .get_mut(route)
                .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))?;
            usage.active = usage.active.checked_sub(1).ok_or_else(|| {
                StoreError::Conflict("broker cleanup accounting underflow".into())
            })?;
        }

        reservation.state = OperationState::Closed { outcome };
        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }

    pub fn cancel_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        target: Target,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        scope(&grant, handle)?;
        if let Some(reservation) = operation(&tx, id)? {
            if reservation.grant != handle.grant || reservation.target != target {
                return Err(StoreError::Conflict(
                    "network cancellation input mismatch".into(),
                ));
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
                .ok_or_else(|| StoreError::Conflict("missing broker route".into()))?;
            let usage = grant
                .brokers
                .get_mut(name)
                .ok_or_else(|| StoreError::Conflict("missing broker accounting".into()))?;
            usage.requests = usage.requests.saturating_add(1).min(limits.requests);
        }

        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }
}

#[cfg(test)]
mod tests;
