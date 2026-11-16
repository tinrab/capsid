use rusqlite::Connection;

use super::{
    ControllerStore, Expiry, StoreError, admit, broker, broker_usage, charge, current, load,
    operation, owned_operation, policy, release, save, save_operation, scope, target_limits,
};
use crate::{
    domain::RequestId,
    egress::{
        access::Policy,
        grants::{Handle, OperationState, Outcome, Reservation, Target},
    },
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Credit {
    Exact,
    Available,
}

impl ControllerStore {
    pub fn reserve_egress_operation(
        &mut self,
        id: RequestId,
        handle: &Handle,
        target: Target,
        now_ms: i64,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_ms, Expiry::Enforced)?;
        if let Some(old) = operation(&tx, id)? {
            if old.grant != handle.grant || old.target != target {
                return Err(StoreError::Conflict(
                    "network operation ID was used with different input".into(),
                ));
            }

            if now_ms >= old.deadline_millis {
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
            admit(
                broker_usage(&mut grant, route_name(&target, &policy)?)?,
                &limits,
            )?;
        }

        grant.observed_millis = now_ms;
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
        now_ms: i64,
    ) -> Result<Reservation, StoreError> {
        self.reserve_bytes(id, handle, through_bytes, now_ms, Credit::Exact)
    }

    pub fn reserve_available_egress_bytes(
        &mut self,
        id: RequestId,
        handle: &Handle,
        through_bytes: u64,
        now_ms: i64,
    ) -> Result<Reservation, StoreError> {
        self.reserve_bytes(id, handle, through_bytes, now_ms, Credit::Available)
    }

    fn reserve_bytes(
        &mut self,
        id: RequestId,
        handle: &Handle,
        through_bytes: u64,
        now_ms: i64,
        credit: Credit,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_ms, Expiry::Enforced)?;
        let mut reservation = open_operation(&tx, id, handle, now_ms)?;

        let mut additional = through_bytes
            .checked_sub(reservation.bytes)
            .ok_or_else(|| {
                StoreError::Conflict("network byte credit cannot move backwards".into())
            })?;
        let policy = policy(&tx, &grant)?;
        let route_limits = target_limits(&tx, &policy, &reservation.target)?;
        if credit == Credit::Available {
            additional = additional.min(policy.limits.bytes.saturating_sub(grant.usage.bytes));
            if let Some(limits) = &route_limits {
                let name = route_name(&reservation.target, &policy)?;
                let usage = broker_usage(&mut grant, name)?;
                additional = additional.min(limits.bytes.saturating_sub(usage.bytes));
            }
        }

        charge(&mut grant.usage, &policy.limits, additional)?;
        if let Some(limits) = route_limits {
            let name = route_name(&reservation.target, &policy)?;
            charge(broker_usage(&mut grant, name)?, &limits, additional)?;
        }

        grant.observed_millis = now_ms;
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
        now_ms: i64,
    ) -> Result<Reservation, StoreError> {
        let tx = self.connection.write()?;
        let mut grant = load(&tx, handle.grant)?;
        current(&tx, &grant, handle, now_ms, Expiry::Enforced)?;
        let mut reservation = open_operation(&tx, id, handle, now_ms)?;

        reservation.state = OperationState::Dispatched;
        grant.observed_millis = now_ms;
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
        release(&mut grant, &reservation.target)?;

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
            let usage = broker_usage(&mut grant, route_name(&reservation.target, &policy)?)?;
            usage.requests = usage.requests.saturating_add(1).min(limits.requests);
        }

        save(&tx, &grant)?;
        save_operation(&tx, &reservation)?;
        tx.commit()?;
        Ok(reservation)
    }
}

fn route_name<'a>(target: &'a Target, policy: &Policy) -> Result<&'a str, StoreError> {
    broker(target, policy)?.ok_or_else(|| StoreError::Conflict("missing broker route".into()))
}

fn open_operation(
    connection: &Connection,
    id: RequestId,
    handle: &Handle,
    now_ms: i64,
) -> Result<Reservation, StoreError> {
    let reservation = owned_operation(connection, id, handle)?;
    if now_ms >= reservation.deadline_millis {
        return Err(StoreError::Conflict(
            "network operation deadline expired".into(),
        ));
    }

    if matches!(reservation.state, OperationState::Closed { .. }) {
        return Err(StoreError::Conflict(
            "network operation is already closed".into(),
        ));
    }
    Ok(reservation)
}
