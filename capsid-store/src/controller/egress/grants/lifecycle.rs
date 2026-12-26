use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records};
use capsid_egress::{
    access::Definition,
    grants::{
        Grant, Handle, Issue, MAX_CREDENTIAL_BYTES, OperationState, Outcome, Reservation, Scope,
        Snapshot, State, Target,
    },
};
use capsid_host::secret::{Keyring, Value};
use capsid_model::{
    EgressGrantId, RequestId, api::valid_credential, egress::Usage, time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        egress::{
            grants::{
                Change, Expiry, LIST_PENDING_OPERATIONS, MAX_PENDING_OPERATIONS, Receipt,
                attempt_grant, clock, current, deadline, execution, find, owned_operation, policy,
                put_grant, put_grant_operation, release, replayed, target_limits,
            },
            resolve_any, validate_selection,
        },
    },
    receipts::{self, RequestKind},
    scope::Scope as StoreScope,
};

const TERMINATED_SCOPE: &str = "SELECT record FROM egress_terminated WHERE attempt = ?1";

const INSERT_TERMINATED: &str = "
    INSERT OR IGNORE INTO egress_terminated (attempt, instance, record) VALUES (?1, ?2, ?3)";

impl ControllerStore {
    pub fn ensure_egress_grant(&mut self, scope: Scope, now: UnixMillis) -> Result<Grant> {
        if let Some(id) = attempt_grant(&self.connection, scope.attempt)? {
            let grant = self.find_egress_grant(id)?;
            let handle = Handle {
                grant: grant.id,
                scope,
            };
            current(&self.connection, &grant, &handle, now, Expiry::Ignored)?;
            Ok(grant)
        } else {
            self.issue_egress_grant(
                Issue {
                    request_id: RequestId::new(),
                    scope,
                },
                now,
            )
        }
    }

    pub fn authorize_egress_grant(&self, handle: &Handle, now: UnixMillis) -> Result<Grant> {
        let tx = self.connection.snapshot()?;
        let grant = find(&tx, handle.grant)?;
        current(&tx, &grant, handle, now, Expiry::Enforced)?;
        Ok(grant)
    }

    pub fn snapshot_egress_grant(&self, handle: &Handle, now: UnixMillis) -> Result<Snapshot> {
        let tx = self.connection.snapshot()?;
        let grant = find(&tx, handle.grant)?;
        current(&tx, &grant, handle, now, Expiry::Enforced)?;
        let policy = policy(&tx, &grant)?;
        let mut brokers = BTreeMap::new();
        for (name, reference) in &policy.brokers {
            let Definition::Broker(route) = resolve_any(&tx, *reference)?.definition else {
                return Err(StoreError::corrupt("invalid broker revision"));
            };
            brokers.insert(name.clone(), route);
        }
        Ok(Snapshot {
            grant,
            policy,
            brokers,
        })
    }

    pub fn issue_egress_grant(&mut self, request: Issue, now: UnixMillis) -> Result<Grant> {
        let authority = self.authority_epoch();
        let change = Change::Issue {
            scope: request.scope.clone(),
        };
        let tx = self.connection.write()?;
        if let Some(grant) = replayed(&tx, self.scope, request.request_id, &change)? {
            return Ok(grant);
        }

        let instance = execution(&tx, &request.scope)?;
        let Some(reference) = instance.spec.egress.policy() else {
            return Err(StoreError::conflict(
                "execution has no restricted or brokered policy",
            ));
        };
        validate_selection(&tx, instance.project, instance.spec.egress)?;
        if attempt_grant(&tx, request.scope.attempt)?.is_some() {
            return Err(StoreError::conflict(
                "attempt already owns a network grant; renew or revoke it",
            ));
        }

        let Definition::Policy(policy) = resolve_any(&tx, reference)?.definition else {
            return Err(StoreError::corrupt("invalid restricted policy"));
        };
        let grant = Grant {
            id: EgressGrantId::new(),
            authority,
            scope: request.scope,
            policy: reference,
            issued_at: now,
            observed_at: now,
            expires_at: deadline(&tx, now, &policy)?,
            state: State::Active,
            usage: Usage::default(),
            brokers: policy
                .brokers
                .keys()
                .map(|name| (name.clone(), Usage::default()))
                .collect(),
        };
        put_grant(&tx, &grant)?;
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
            now,
        )?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn renew_egress_grant(
        &mut self,
        request: RequestId,
        handle: &Handle,
        now: UnixMillis,
    ) -> Result<Grant> {
        let change = Change::Renew {
            handle: handle.clone(),
        };
        let tx = self.connection.write()?;
        if let Some(grant) = replayed(&tx, self.scope, request, &change)? {
            return Ok(grant);
        }

        let mut grant = find(&tx, handle.grant)?;
        current(&tx, &grant, handle, now, Expiry::Ignored)?;
        grant.expires_at = deadline(&tx, now, &policy(&tx, &grant)?)?;
        grant.observed_at = now;
        put_grant(&tx, &grant)?;
        let receipt = Receipt {
            change,
            grant: grant.id,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::EgressGrant,
            request,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn revoke_egress_grant(
        &mut self,
        request: RequestId,
        id: EgressGrantId,
        now: UnixMillis,
    ) -> Result<Grant> {
        let change = Change::Revoke { grant: id };
        let tx = self.connection.write()?;
        if let Some(grant) = replayed(&tx, self.scope, request, &change)? {
            return Ok(grant);
        }

        let mut grant = find(&tx, id)?;
        clock(&grant, now)?;
        if grant.state == State::Active {
            grant.state = State::Revoked { at: now };
        }

        grant.observed_at = now;
        put_grant(&tx, &grant)?;
        let receipt = Receipt { change, grant: id };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::EgressGrant,
            request,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(grant)
    }

    pub fn resolve_egress_credential(
        &self,
        handle: &Handle,
        id: RequestId,
        keyring: &Keyring,
        now: UnixMillis,
    ) -> Result<Value> {
        let tx = self.connection.snapshot()?;
        let grant = find(&tx, handle.grant)?;
        current(&tx, &grant, handle, now, Expiry::Enforced)?;
        let operation = owned_operation(&tx, id, handle)?;
        if operation.state != OperationState::Admitted || operation.expires_at.reached_by(now) {
            return Err(StoreError::conflict(
                "a credential requires an active undispatched operation",
            ));
        }

        let policy = policy(&tx, &grant)?;
        target_limits(&tx, &policy, &operation.target)?;
        let secret = match operation.target {
            Target::Broker { route, .. } => {
                let reference = policy
                    .brokers
                    .get(&route)
                    .ok_or_else(|| StoreError::denied("broker route denied"))?;
                let Definition::Broker(route) = resolve_any(&tx, *reference)?.definition else {
                    return Err(StoreError::corrupt("invalid broker revision"));
                };
                route.secret
            }
            Target::Proxy { .. } => {
                policy
                    .login()
                    .ok_or_else(|| StoreError::conflict("the policy has no proxy to log in to"))?
                    .secret
            }
        };
        let value = self.resolve_secret(keyring, StoreScope::All, secret)?;
        if value.expose().len() > MAX_CREDENTIAL_BYTES || !valid_credential(value.expose()) {
            return Err(StoreError::invalid(format!(
                "a credential has 1 to {MAX_CREDENTIAL_BYTES} visible ASCII characters"
            )));
        }
        Ok(value)
    }

    pub fn confirm_egress_termination(&mut self, owner: &Scope, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let id = attempt_grant(&tx, owner.attempt)?;
        let old: Option<Scope> = records::get(&tx, TERMINATED_SCOPE, [owner.attempt])?;
        let already_confirmed = old.is_some();
        if old.is_some_and(|old| old != *owner) {
            return Err(StoreError::conflict(
                "terminated network grant scope mismatch",
            ));
        }

        if already_confirmed && settled(&tx, id, owner)? {
            return Ok(());
        }

        records::execute(
            &tx,
            INSERT_TERMINATED,
            params![owner.attempt, owner.instance, records::encode(owner)?],
        )?;
        if let Some(id) = id {
            revoke_terminated(&tx, id, owner, now)?;
        }

        tx.commit()
    }
}

fn owned_grant(connection: &Connection, id: EgressGrantId, owner: &Scope) -> Result<Grant> {
    let grant = find(connection, id)?;
    if &grant.scope != owner {
        return Err(StoreError::conflict(
            "terminated network grant scope mismatch",
        ));
    }
    Ok(grant)
}

fn settled(connection: &Connection, id: Option<EgressGrantId>, owner: &Scope) -> Result<bool> {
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
    now: UnixMillis,
) -> Result<()> {
    let mut grant = owned_grant(connection, id, owner)?;
    if grant.state == State::Active {
        grant.state = State::Revoked {
            at: now.max(grant.observed_at),
        };
    }

    close_pending(connection, &mut grant)?;
    if grant.usage.active != 0 || grant.brokers.values().any(|usage| usage.active != 0) {
        return Err(StoreError::conflict(
            "network handlers remain after termination recovery",
        ));
    }
    put_grant(connection, &grant)
}

fn close_pending(connection: &Connection, grant: &mut Grant) -> Result<()> {
    let pending: Vec<Reservation> = records::list(
        connection,
        LIST_PENDING_OPERATIONS,
        params![grant.id, MAX_PENDING_OPERATIONS + 1],
    )?;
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
                return Err(StoreError::corrupt("invalid pending network handler"));
            }
        };
        release(grant, &operation.target)?;
        operation.state = OperationState::Closed { outcome };
        put_grant_operation(connection, &operation)?;
    }
    Ok(())
}
