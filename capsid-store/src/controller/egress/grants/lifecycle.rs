use std::collections::BTreeMap;

use capsid_egress::{
    access::Definition,
    grants::{
        Grant, Handle, Issue, OperationState, Outcome, Reservation, Scope, Snapshot, State, Target,
        Usage,
    },
};
use capsid_host::secret::{HostKey, Value};
use capsid_model::{EgressGrantId, RequestId};
use rusqlite::{Connection, params};

use crate::controller::egress::grants::{
    Change, ControllerStore, Expiry, MAX_PENDING_OPERATIONS, PENDING_OPERATIONS, Receipt,
    StoreError, attempt_grant, clock, current, deadline, execution, load, owned_operation, policy,
    previous,
    receipts::{self, RequestKind},
    records, release, resolve, save, save_operation, target_limits, validate_selection,
};

const MAX_BROKER_CREDENTIAL_BYTES: usize = 4096;

impl ControllerStore {
    pub fn ensure_egress_grant(&mut self, scope: Scope, now_ms: i64) -> Result<Grant, StoreError> {
        if let Some(id) = attempt_grant(&self.connection, scope.attempt)? {
            let grant = self.find_egress_grant(id)?;
            let handle = Handle {
                grant: grant.id,
                scope,
            };
            current(&self.connection, &grant, &handle, now_ms, Expiry::Ignored)?;
            Ok(grant)
        } else {
            self.issue_egress_grant(
                Issue {
                    request_id: RequestId::new(),
                    scope,
                },
                now_ms,
            )
        }
    }

    pub fn authorize_egress_grant(
        &self,
        handle: &Handle,
        now_ms: i64,
    ) -> Result<Grant, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_ms, Expiry::Enforced)?;
        Ok(grant)
    }

    pub fn authorized_egress_snapshot(
        &self,
        handle: &Handle,
        now_ms: i64,
    ) -> Result<Snapshot, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_ms, Expiry::Enforced)?;
        let policy = policy(&self.connection, &grant)?;
        let mut brokers = BTreeMap::new();
        for (name, reference) in &policy.brokers {
            let Definition::Broker(route) = resolve(&self.connection, None, *reference)?.definition
            else {
                return Err(StoreError::conflict("invalid broker revision"));
            };
            brokers.insert(name.clone(), route);
        }
        Ok(Snapshot {
            grant,
            policy,
            brokers,
        })
    }

    pub fn issue_egress_grant(&mut self, request: Issue, now_ms: i64) -> Result<Grant, StoreError> {
        let authority = self.authority_epoch()?.uuid();
        let change = Change::Issue {
            scope: request.scope.clone(),
        };
        let tx = self.connection.write()?;
        if let Some(grant) = previous(&tx, self.scope, request.request_id, &change)? {
            return Ok(grant);
        }

        let instance = execution(&tx, &request.scope)?;
        let Some(reference) = instance.spec.egress.policy() else {
            return Err(StoreError::conflict(
                "execution has no restricted or brokered policy",
            ));
        };
        validate_selection(&tx, instance.project, instance.spec.egress)?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM egress_grants WHERE attempt = ?1)",
            [request.scope.attempt],
        )? {
            return Err(StoreError::conflict(
                "attempt already owns a network grant; renew or revoke it",
            ));
        }

        let Definition::Policy(policy) = resolve(&tx, None, reference)?.definition else {
            return Err(StoreError::conflict("invalid restricted policy"));
        };
        let grant = Grant {
            id: EgressGrantId::new(),
            authority,
            scope: request.scope,
            policy: reference,
            issued_ms: now_ms,
            observed_ms: now_ms,
            deadline_ms: deadline(&tx, now_ms, &policy)?,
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
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::EgressGrant,
            request.request_id,
            &receipt,
        )?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn renew_egress_grant(
        &mut self,
        request: RequestId,
        handle: &Handle,
        now_ms: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Renew {
            handle: handle.clone(),
        };
        let tx = self.connection.write()?;
        if let Some(grant) = previous(&tx, self.scope, request, &change)? {
            return Ok(grant);
        }

        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_ms, Expiry::Ignored)?;
        grant.deadline_ms = deadline(&tx, now_ms, &policy(&tx, &grant)?)?;
        grant.observed_ms = now_ms;
        save(&tx, &grant)?;
        let receipt = Receipt {
            change,
            grant: grant.id,
        };
        receipts::insert(&tx, self.scope, RequestKind::EgressGrant, request, &receipt)?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn revoke_egress_grant(
        &mut self,
        request: RequestId,
        id: EgressGrantId,
        now_ms: i64,
    ) -> Result<Grant, StoreError> {
        let change = Change::Revoke { grant: id };
        let tx = self.connection.write()?;
        if let Some(grant) = previous(&tx, self.scope, request, &change)? {
            return Ok(grant);
        }

        let mut grant = load(&tx, id)?;
        clock(&grant, now_ms)?;
        if grant.state == State::Active {
            grant.state = State::Revoked { at_ms: now_ms };
        }

        grant.observed_ms = now_ms;
        save(&tx, &grant)?;
        let receipt = Receipt { change, grant: id };
        receipts::insert(&tx, self.scope, RequestKind::EgressGrant, request, &receipt)?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn egress_credential(
        &self,
        handle: &Handle,
        id: RequestId,
        key: &HostKey,
        now_ms: i64,
    ) -> Result<Value, StoreError> {
        let grant = load(&self.connection, handle.grant)?;
        current(&self.connection, &grant, handle, now_ms, Expiry::Enforced)?;
        let operation = owned_operation(&self.connection, id, handle)?;
        if operation.state != OperationState::Admitted || now_ms >= operation.deadline_ms {
            return Err(StoreError::conflict(
                "broker credential requires an active undispatched operation",
            ));
        }

        let policy = policy(&self.connection, &grant)?;
        target_limits(&self.connection, &policy, &operation.target)?;
        let Target::Broker { route, .. } = operation.target else {
            return Err(StoreError::conflict(
                "proxy operations cannot retrieve broker credentials",
            ));
        };
        let reference = policy
            .brokers
            .get(&route)
            .ok_or_else(|| StoreError::conflict("broker route denied"))?;
        let Definition::Broker(route) = resolve(&self.connection, None, *reference)?.definition
        else {
            return Err(StoreError::conflict("invalid broker revision"));
        };
        let value = self.resolve_secret(key, None, route.secret)?;
        if value.expose().is_empty()
            || value.expose().len() > MAX_BROKER_CREDENTIAL_BYTES
            || !value.expose().iter().all(|byte| (33..=126).contains(byte))
        {
            return Err(StoreError::invalid(
                "broker credential must contain 1..4096 visible ASCII bytes",
            ));
        }
        Ok(value)
    }

    pub fn confirm_egress_termination(
        &mut self,
        owner: &Scope,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let id = attempt_grant(&tx, owner.attempt)?;
        let old: Option<Scope> = records::get(
            &tx,
            "SELECT record FROM egress_terminated WHERE attempt = ?1",
            [owner.attempt],
        )?;
        let already_confirmed = old.is_some();
        if old.is_some_and(|old| old != *owner) {
            return Err(StoreError::conflict(
                "terminated network grant scope mismatch",
            ));
        }

        if already_confirmed && settled(&tx, id, owner)? {
            return Ok(());
        }

        tx.execute(
            "INSERT OR IGNORE INTO egress_terminated VALUES (?1, ?2, ?3)",
            params![owner.attempt, owner.instance, records::encode(owner)?],
        )?;
        if let Some(id) = id {
            revoke_terminated(&tx, id, owner, now_ms)?;
        }

        tx.commit()?;
        Ok(())
    }
}

fn owned_grant(
    connection: &Connection,
    id: EgressGrantId,
    owner: &Scope,
) -> Result<Grant, StoreError> {
    let grant = load(connection, id)?;
    if &grant.scope != owner {
        return Err(StoreError::conflict(
            "terminated network grant scope mismatch",
        ));
    }
    Ok(grant)
}

fn settled(
    connection: &Connection,
    id: Option<EgressGrantId>,
    owner: &Scope,
) -> Result<bool, StoreError> {
    let Some(id) = id else {
        return Ok(true);
    };
    let grant = owned_grant(connection, id, owner)?;
    Ok(grant.usage.active == 0 && matches!(grant.state, State::Revoked { .. }))
}

fn revoke_terminated(
    connection: &Connection,
    id: EgressGrantId,
    owner: &Scope,
    now_ms: i64,
) -> Result<(), StoreError> {
    let mut grant = owned_grant(connection, id, owner)?;
    if grant.state == State::Active {
        grant.state = State::Revoked {
            at_ms: now_ms.max(grant.observed_ms),
        };
    }

    close_pending(connection, &mut grant)?;
    if grant.usage.active != 0 || grant.brokers.values().any(|usage| usage.active != 0) {
        return Err(StoreError::conflict(
            "network handlers remain after termination recovery",
        ));
    }
    save(connection, &grant)
}

fn close_pending(connection: &Connection, grant: &mut Grant) -> Result<(), StoreError> {
    let pending: Vec<Reservation> = records::list(connection, PENDING_OPERATIONS, [grant.id])?;
    if pending.len() > MAX_PENDING_OPERATIONS {
        return Err(StoreError::conflict(
            "network handler accounting exceeds its bound",
        ));
    }

    for mut operation in pending {
        let outcome = match operation.state {
            OperationState::Admitted => Outcome::Cancelled,
            OperationState::Dispatched => Outcome::Uncertain,
            OperationState::Closed { .. } => {
                return Err(StoreError::conflict("invalid pending network handler"));
            }
        };
        release(grant, &operation.target)?;
        operation.state = OperationState::Closed { outcome };
        save_operation(connection, &operation)?;
    }
    Ok(())
}
