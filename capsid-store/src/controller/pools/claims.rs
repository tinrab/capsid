use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, LeaseId, ObservedState, PoolId, ProjectId,
    RequestId,
    pool::{
        self, Claim, ClaimRequest, ClaimState, End, Member, MemberState, Pool, Selection, State,
    },
    time::{BootTime, UnixMillis},
};
use rusqlite::{Connection, params};

use crate::{
    controller::pools::{
        ControllerStore, Receipt, RequestKind, Resource, StoreError, Target, budget, find_instance,
        find_pool,
        members::{member, members, save_member},
        receipts, records,
    },
    named,
};

const OWNING_MEMBER: &str = "
    SELECT m.record FROM pool_members m
    JOIN instances i ON i.creation_request = m.request
    WHERE i.id = ?1";

const WAITING_CLAIMS: &str =
    "SELECT COUNT(*) FROM pool_claims WHERE json_extract(record, '$.state.kind') = 'waiting'";

pub(crate) fn list(connection: &Connection, pool: PoolId) -> Result<Vec<Claim>, StoreError> {
    records::list(
        connection,
        "SELECT record FROM pool_claims WHERE pool = ?1 ORDER BY rowid",
        [pool],
    )
}

fn get_claim(connection: &Connection, request: RequestId) -> Result<Option<Claim>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM pool_claims WHERE request = ?1 OR id = ?1",
        [request],
    )
}

fn find_claim(
    connection: &Connection,
    scope: Option<ProjectId>,
    target: Target<RequestId>,
) -> Result<Claim, StoreError> {
    let claim = match &target {
        Target::Id(id) => records::get(
            connection,
            "SELECT record FROM pool_claims WHERE (request = ?1 OR id = ?1) AND (?2 IS NULL OR
                EXISTS(SELECT 1 FROM sandbox_pools WHERE sandbox_pools.id = pool_claims.pool
                AND sandbox_pools.project = ?2))",
            params![id, scope],
        )?,
        Target::Name(_) => None,
    };
    claim.ok_or_else(|| StoreError::not_found(Resource::Pool, target.to_string()))
}

fn save_claim(connection: &Connection, claim: &Claim) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE pool_claims SET record = ?2 WHERE request = ?1",
        params![claim.request.request_id, records::encode(claim)?],
    )?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum PoolAccess<'a> {
    Lifecycle,

    Lease(&'a BootTime),
}

pub(crate) fn access(
    connection: &Connection,
    instance: InstanceId,
    access: PoolAccess<'_>,
) -> Result<(), StoreError> {
    let Some(owned) = records::get::<Member>(connection, OWNING_MEMBER, [instance])? else {
        return Ok(());
    };
    let PoolAccess::Lease(now) = access else {
        return Err(StoreError::conflict(
            "pool owns instance lifecycle; release its lease or remove the pool",
        ));
    };

    let MemberState::Assigned { claim: request } = owned.state else {
        return Err(StoreError::conflict(
            "pool member has no active caller lease",
        ));
    };
    let selected = find_claim(connection, None, request.into())?;
    if let ClaimState::Active { selection } = selected.state {
        let current = find_instance(connection, instance)?;
        if selection.instance == instance
            && selection.attempt == current.attempt
            && current.desired == DesiredState::Running
            && matches!(current.observed, ObservedState::Running { .. })
        {
            if now.boot_id != selection.deadline.boot_id || selection.deadline.reached_by(now) {
                return Err(StoreError::conflict("pool lease has expired"));
            }
            return Ok(());
        }
    }
    Err(StoreError::conflict(
        "pool member lease is not active for this attempt",
    ))
}

fn assign(
    connection: &Connection,
    value: &mut Claim,
    now: &BootTime,
    wall: UnixMillis,
) -> Result<bool, StoreError> {
    let record = find_pool(connection, value.pool)?;
    if record.state != State::Active {
        return Ok(false);
    }

    let live = members(connection, record.id)?;
    if live
        .iter()
        .filter(|member| member.state != MemberState::Removed)
        .count()
        > usize::from(record.spec.max_total)
    {
        return Ok(false);
    }

    for mut owned in live
        .into_iter()
        .filter(|member| member.state == MemberState::Ready)
    {
        let Some(instance) = records::get::<Instance>(
            connection,
            "SELECT record FROM instances WHERE creation_request = ?1",
            [owned.run_request],
        )?
        else {
            continue;
        };
        if instance.desired != DesiredState::Running
            || !matches!(instance.observed, ObservedState::Running { application_ready, .. } if application_ready || instance.spec.process.readiness.is_none())
        {
            continue;
        }

        let selection = Selection {
            member: owned.run_request,
            instance: instance.id,
            attempt: instance.attempt,
            deadline: now.after(value.lease_ms),
            expires_ms: wall.after(value.lease_ms).as_ms(),
        };
        owned.state = MemberState::Assigned {
            claim: value.request.request_id,
        };
        value.state = ClaimState::Reserved { selection };
        save_member(connection, &owned)?;
        return Ok(true);
    }
    Ok(false)
}

impl ControllerStore {
    pub fn recover_pool_waiters(&mut self) -> Result<(), StoreError> {
        for record in self.list_pools()? {
            for claim in self.list_pool_claims(record.id)? {
                if matches!(
                    claim.state,
                    ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
                ) {
                    self.end_pool_claim(&claim.id.to_string(), End::Cancelled, None)?;
                }
            }
        }
        Ok(())
    }

    pub fn find_pool_claim(
        &self,
        target: impl Into<Target<RequestId>>,
    ) -> Result<Claim, StoreError> {
        find_claim(&self.connection, self.scope, target.into())
    }

    pub fn list_pool_claims(&self, pool: PoolId) -> Result<Vec<Claim>, StoreError> {
        list(&self.connection, pool)
    }

    pub fn claim_pool(
        &mut self,
        target: &str,
        request: ClaimRequest,
        now: &BootTime,
        wall: UnixMillis,
    ) -> Result<Claim, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = get_claim(&tx, request.request_id)? {
            let owner = find_pool(&tx, old.pool)?;
            if old.request != request
                || (target != owner.spec.name && target != owner.id.to_string())
            {
                return Err(StoreError::conflict(
                    "claim request ID already has different input or owner",
                ));
            }
            return Ok(old);
        }

        budget(&tx)?;
        if receipts::get::<Receipt>(&tx, self.scope, RequestKind::Pool, request.request_id)?
            .is_some()
        {
            return Err(StoreError::conflict(
                "request ID belongs to another pool action",
            ));
        }

        let record: Pool = named::find_named(&tx, self.scope, target)?;
        let lease_ms = request.lease_ms.unwrap_or(record.spec.lease_ms);
        if request.wait_ms > pool::MAX_WAIT_MS
            || lease_ms == 0
            || lease_ms > record.spec.max_lease_ms
        {
            return Err(StoreError::invalid(
                "claim wait or lease duration exceeds pool limits",
            ));
        }

        if record.state != State::Active {
            return Err(StoreError::conflict("pool is paused or being removed"));
        }

        let mut value = Claim {
            id: LeaseId::new(),
            pool: record.id,
            lease_ms,
            state: ClaimState::Waiting {
                deadline: now.after(request.wait_ms),
            },
            request,
        };
        if !assign(&tx, &mut value, now, wall)? {
            if value.request.wait_ms == 0 {
                return Err(StoreError::busy("pool has no ready member"));
            }

            records::ensure_capacity(
                &tx,
                WAITING_CLAIMS,
                [],
                u64::from(pool::MAX_WAITERS),
                StoreError::busy("pool claim waiting queue is full"),
            )?;
        }

        tx.execute(
            "INSERT INTO pool_claims (request, id, pool, record) VALUES (?1, ?2, ?3, ?4)",
            params![
                value.request.request_id,
                value.id,
                value.pool,
                records::encode(&value)?
            ],
        )?;
        tx.commit()?;
        Ok(value)
    }

    pub fn assign_pool_claim(
        &mut self,
        request: RequestId,
        now: &BootTime,
        wall: UnixMillis,
    ) -> Result<Claim, StoreError> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        if let ClaimState::Waiting { ref deadline } = value.state {
            if deadline.boot_id != now.boot_id || deadline.reached_by(now) {
                value.state = ClaimState::Ended {
                    selection: None,
                    reason: End::TimedOut,
                };
            } else {
                assign(&tx, &mut value, now, wall)?;
            }

            save_claim(&tx, &value)?;
        }

        tx.commit()?;
        Ok(value)
    }

    pub fn activate_pool_claim(&mut self, request: RequestId) -> Result<Claim, StoreError> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        if let ClaimState::Reserved { selection } = value.state.clone() {
            let owned = member(&tx, selection.member)?;
            if owned.state != (MemberState::Assigned { claim: request })
                || find_pool(&tx, value.pool)?.state != State::Active
            {
                return Err(StoreError::conflict(
                    "claim reservation is no longer active",
                ));
            }

            let current = find_instance(&tx, selection.instance)?;
            if current.attempt != selection.attempt || current.desired != DesiredState::Running {
                return Err(StoreError::conflict(
                    "claim attempt changed during deadline handoff",
                ));
            }

            value.state = ClaimState::Active { selection };
            save_claim(&tx, &value)?;
        }

        tx.commit()?;
        Ok(value)
    }

    pub fn end_pool_claim(
        &mut self,
        target: &str,
        reason: End,
        expected: Option<AttemptId>,
    ) -> Result<Claim, StoreError> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, target.into())?;
        let captured = match &value.state {
            ClaimState::Reserved { selection }
            | ClaimState::Active { selection }
            | ClaimState::Retiring { selection, .. } => Some(selection),
            ClaimState::Ended { selection, .. } => selection.as_ref(),
            ClaimState::Waiting { .. } => None,
        };
        if let Some(expected) = expected
            && captured.is_none_or(|selection| selection.attempt != expected)
        {
            return Err(StoreError::conflict(
                "lease release does not match its captured attempt",
            ));
        }

        if reason == End::Cancelled && matches!(value.state, ClaimState::Active { .. }) {
            return Ok(value);
        }

        match value.state.clone() {
            ClaimState::Waiting { .. } => {
                value.state = ClaimState::Ended {
                    selection: None,
                    reason,
                }
            }
            ClaimState::Reserved { selection } | ClaimState::Active { selection } => {
                let mut owned = member(&tx, selection.member)?;
                if owned.state
                    != (MemberState::Assigned {
                        claim: value.request.request_id,
                    })
                {
                    return Err(StoreError::conflict("lease no longer owns selected member"));
                }

                owned.state = MemberState::Retiring;
                save_member(&tx, &owned)?;
                value.state = ClaimState::Retiring { selection, reason };
            }
            _ => {}
        }

        save_claim(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn finish_pool_claim_if_removed(&mut self, request: RequestId) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        if let ClaimState::Retiring { selection, reason } = value.state.clone() {
            if member(&tx, selection.member)?.state != MemberState::Removed {
                return Ok(());
            }

            value.state = ClaimState::Ended {
                selection: Some(selection),
                reason,
            };
            save_claim(&tx, &value)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn pool_access(
        &self,
        instance: InstanceId,
        access: PoolAccess<'_>,
    ) -> Result<(), StoreError> {
        self::access(&self.connection, instance, access)
    }
}
