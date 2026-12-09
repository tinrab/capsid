use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, LeaseId, ObservedState, PoolId, RequestId,
    pool::{
        self, Claim, ClaimRequest, ClaimState, End, Member, MemberState, Pool, Selection, State,
    },
    time::{BootTime, UnixMillis},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        instances::find_instance,
        pools::{
            Receipt, budget, find_by_id,
            members::{member, members, update_member},
        },
        projects::{self, quota},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_projects, in_scope},
};

const OWNING_MEMBER: &str = "
    SELECT m.record FROM pool_members m
    JOIN instances i ON i.creation_request = m.request
    WHERE i.id = ?1";

const WAITING_CLAIMS: &str = concat!(
    "
    SELECT COUNT(*) FROM pool_claims c JOIN sandbox_pools p ON p.id = c.pool
    WHERE json_extract(c.record, '$.state.kind') = 'waiting'
        AND (",
    in_scope!("p.project", "?1"),
    ")"
);

const CLAIMS: &str = "SELECT record FROM pool_claims WHERE pool = ?1 ORDER BY rowid";

const CLAIM: &str = "SELECT record FROM pool_claims WHERE request = ?1 OR id = ?1";

const SCOPED_CLAIM: &str = concat!(
    "
    SELECT record FROM pool_claims
    WHERE (request = ?1 OR id = ?1)
        AND (?2 IS NULL OR EXISTS(SELECT 1 FROM sandbox_pools
            WHERE sandbox_pools.id = pool_claims.pool
                AND ",
    in_projects!("sandbox_pools.project", "?2"),
    "))"
);

const UPDATE_CLAIM: &str = "UPDATE pool_claims SET record = ?2 WHERE request = ?1";

// Ended claims a pool keeps for status reads; older ones are deleted, so that
// claims do not use up the project's request budget for good.
pub(crate) const MAX_ENDED_CLAIMS: u32 = 64;

const PRUNE_ENDED: &str = "
    DELETE FROM pool_claims WHERE rowid IN (
        SELECT rowid FROM pool_claims
        WHERE pool = ?1 AND json_extract(record, '$.state.kind') = 'ended'
        ORDER BY rowid DESC LIMIT -1 OFFSET ?2)";

const INSERT_CLAIM: &str =
    "INSERT INTO pool_claims (request, id, pool, record) VALUES (?1, ?2, ?3, ?4)";

const MEMBER_INSTANCE: &str = "SELECT record FROM instances WHERE creation_request = ?1";

pub(crate) fn list(connection: &Connection, pool: PoolId) -> Result<Vec<Claim>> {
    records::list(connection, CLAIMS, [pool])
}

fn get_claim(connection: &Connection, request: RequestId) -> Result<Option<Claim>> {
    records::get(connection, CLAIM, [request])
}

fn find_claim(connection: &Connection, scope: Scope, target: Target<RequestId>) -> Result<Claim> {
    let claim = match &target {
        Target::Id(id) => records::get(connection, SCOPED_CLAIM, params![id, scope.glob()])?,
        Target::Name(_) => None,
    };
    claim.ok_or_else(|| StoreError::missing(Resource::Pool, target.to_string()))
}

fn update_claim(connection: &Connection, claim: &Claim) -> Result<()> {
    records::update(
        connection,
        UPDATE_CLAIM,
        params![claim.request.request_id, records::encode(claim)?],
        Resource::Pool,
        claim.request.request_id,
    )?;
    if matches!(claim.state, ClaimState::Ended { .. }) {
        records::execute(
            connection,
            PRUNE_ENDED,
            params![claim.pool, MAX_ENDED_CLAIMS],
        )?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub enum PoolAccess<'a> {
    Lifecycle,

    Lease(&'a BootTime),
}

pub(crate) fn access(
    connection: &Connection,
    instance: InstanceId,
    access: PoolAccess<'_>,
) -> Result<()> {
    let Some(owned) = records::get::<Member>(connection, OWNING_MEMBER, [instance])? else {
        return Ok(());
    };
    let PoolAccess::Lease(boot) = access else {
        return Err(StoreError::conflict(
            "pool owns instance lifecycle; release its lease or remove the pool",
        ));
    };

    let MemberState::Assigned { claim: request } = owned.state else {
        return Err(StoreError::conflict(
            "pool member has no active caller lease",
        ));
    };
    let selected = find_claim(connection, Scope::All, request.into())?;
    if let ClaimState::Active { selection } = selected.state {
        let current = find_instance(connection, instance)?;
        if selection.instance == instance
            && selection.attempt == current.attempt
            && current.desired == DesiredState::Running
            && matches!(current.observed, ObservedState::Running { .. })
        {
            if boot.boot_id != selection.deadline.boot_id || selection.deadline.reached_by(boot) {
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
    boot: &BootTime,
    wall: UnixMillis,
) -> Result<bool> {
    let record = find_by_id(connection, value.pool)?;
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
        let Some(instance) =
            records::get::<Instance>(connection, MEMBER_INSTANCE, [owned.run_request])?
        else {
            continue;
        };
        if !instance.serves_traffic() {
            continue;
        }

        let selection = Selection {
            member: owned.run_request,
            instance: instance.id,
            attempt: instance.attempt,
            deadline: boot.after(value.lease_ms),
            expires_at: wall.after(value.lease_ms),
        };
        owned.state = MemberState::Assigned {
            claim: value.request.request_id,
        };
        value.state = ClaimState::Reserved { selection };
        update_member(connection, &owned)?;
        return Ok(true);
    }
    Ok(false)
}

impl ControllerStore {
    pub fn recover_pool_waiters(&mut self) -> Result<()> {
        for record in self.list_pools()? {
            for claim in self.list_pool_claims(record.id)? {
                if matches!(
                    claim.state,
                    ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
                ) {
                    self.end_pool_claim(claim.request.request_id, End::Cancelled, None)?;
                }
            }
        }
        Ok(())
    }

    pub fn find_pool_claim(&self, target: impl Into<Target<RequestId>>) -> Result<Claim> {
        find_claim(&self.connection, self.scope, target.into())
    }

    pub fn list_pool_claims(&self, pool: PoolId) -> Result<Vec<Claim>> {
        list(&self.connection, pool)
    }

    pub fn claim_pool(
        &mut self,
        target: impl Into<Target<PoolId>>,
        request: ClaimRequest,
        boot: &BootTime,
        wall: UnixMillis,
    ) -> Result<Claim> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(old) = get_claim(&tx, request.request_id)? {
            let owner = find_by_id(&tx, old.pool)?;
            // Another project's claim reads the same as different input.
            if old.request != request
                || !target.matches(&owner.id, owner.spec.name.as_ref())
                || !projects::visible(&tx, self.scope, owner.project)?
            {
                return Err(StoreError::conflict(
                    "claim request ID already has different input or owner",
                ));
            }
            return Ok(old);
        }

        if receipts::get::<Receipt>(&tx, self.scope, RequestKind::Pool, request.request_id)?
            .is_some()
        {
            return Err(StoreError::conflict(
                "request ID belongs to another pool action",
            ));
        }

        let record: Pool = named::find_named(&tx, self.scope, &target)?;
        budget(&tx, record.project)?;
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
                deadline: boot.after(request.wait_ms),
            },
            request,
        };
        if !assign(&tx, &mut value, boot, wall)? {
            if value.request.wait_ms == 0 {
                return Err(StoreError::busy("pool has no ready member"));
            }

            quota::admit_queued(
                &tx,
                record.project,
                WAITING_CLAIMS,
                u64::from(pool::MAX_WAITERS),
                "pool claim waiting queue",
            )?;
        }

        records::execute(
            &tx,
            INSERT_CLAIM,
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
        boot: &BootTime,
        wall: UnixMillis,
    ) -> Result<Claim> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        if let ClaimState::Waiting { ref deadline } = value.state {
            if deadline.boot_id != boot.boot_id || deadline.reached_by(boot) {
                value.state = ClaimState::Ended {
                    selection: None,
                    reason: End::TimedOut,
                };
            } else {
                assign(&tx, &mut value, boot, wall)?;
            }

            update_claim(&tx, &value)?;
        }

        tx.commit()?;
        Ok(value)
    }

    pub fn activate_pool_claim(&mut self, request: RequestId) -> Result<Claim> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        if let ClaimState::Reserved { selection } = value.state.clone() {
            let owned = member(&tx, selection.member)?;
            if owned.state != (MemberState::Assigned { claim: request })
                || find_by_id(&tx, value.pool)?.state != State::Active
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
            update_claim(&tx, &value)?;
        }

        tx.commit()?;
        Ok(value)
    }

    pub fn end_pool_claim(
        &mut self,
        target: impl Into<Target<RequestId>>,
        reason: End,
        expected: Option<AttemptId>,
    ) -> Result<Claim> {
        let target = target.into();
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, target)?;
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
                update_member(&tx, &owned)?;
                value.state = ClaimState::Retiring { selection, reason };
            }
            _ => {}
        }

        update_claim(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn finish_pool_claim_if_removed(&mut self, request: RequestId) -> Result<()> {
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
            update_claim(&tx, &value)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn pool_access(&self, instance: InstanceId, access: PoolAccess<'_>) -> Result<()> {
        self::access(&self.connection, instance, access)
    }
}
