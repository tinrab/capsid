use std::collections::{BTreeMap, BTreeSet};

use capsid_core::units::SECOND_MS;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, LeaseId, NodeId, ObservedState, PoolId,
    RequestId, Validate as _,
    pool::{
        self, Arm, Claim, ClaimRequest, ClaimState, End, Lease, LeaseState, Member, MemberState,
        OnEmpty, Pool, RenewRequest, Selection, State,
    },
    time::UnixMillis,
};
use capsid_protocol::secrets;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, instances, placement,
        pools::{
            Receipt, budget, find,
            members::{Supply, member, members, obstacle, update_member},
        },
        projects::{self, quota},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_projects, in_scope},
};

// How long a worker may take to answer that it holds a member.
const ANSWER_MS: u64 = 30 * SECOND_MS;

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

pub(crate) fn owning_member(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Member>> {
    records::get(connection, OWNING_MEMBER, [instance])
}

#[derive(Debug, Clone, Copy)]
pub enum PoolAccess {
    Lifecycle,

    Lease(UnixMillis),
}

pub(crate) fn access(
    connection: &Connection,
    instance: InstanceId,
    access: PoolAccess,
) -> Result<()> {
    let Some(owned) = owning_member(connection, instance)? else {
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
    let selected = find_claim(connection, Scope::All, request.into())?;
    if let ClaimState::Active {
        selection,
        expires_at,
        ..
    } = selected.state
    {
        let current = instances::find(connection, instance)?;
        if selection.instance == instance
            && selection.attempt == current.attempt
            && current.desired == DesiredState::Running
            && matches!(current.observed, ObservedState::Running { .. })
        {
            if expires_at.reached_by(now) {
                return Err(StoreError::conflict("pool lease has expired"));
            }
            return Ok(());
        }
    }
    Err(StoreError::conflict(
        "pool member lease is not active for this attempt",
    ))
}

// The claim that an instance's worker should hold it for.
pub(crate) fn arm(connection: &Connection, instance: InstanceId) -> Result<Option<Arm>> {
    let Some(Member {
        state: MemberState::Assigned { claim },
        ..
    }) = owning_member(connection, instance)?
    else {
        return Ok(None);
    };
    let claim = find_claim(connection, Scope::All, claim.into())?;
    Ok(match claim.state {
        ClaimState::Reserved { selection, .. } | ClaimState::Active { selection, .. } => {
            Some(Arm {
                lease: claim.id,
                attempt: selection.attempt,
                lease_ms: claim.lease_ms,
                renewal: claim.renewal,
                no_egress: claim.request.no_egress,
                settings: claim.request.settings,
            })
        }
        _ => None,
    })
}

// The secrets and credentials that an instance may read: its own, or those of the
// claim that a pool's member was given to.
pub(crate) fn delivered_secrets(
    connection: &Connection,
    instance: &Instance,
) -> Result<secrets::Delivery> {
    Ok(match arm(connection, instance.id)? {
        Some(arm) => arm.settings.secrets,
        None => instance.spec.secrets.clone(),
    })
}

// Takes a worker's answer to `arm`, or its word that the lease ended.
pub(crate) fn observe_lease(
    tx: &Connection,
    instance: InstanceId,
    lease: Option<&Lease>,
) -> Result<()> {
    let Some(lease) = lease else {
        return Ok(());
    };
    let Some(Member {
        state: MemberState::Assigned { claim },
        ..
    }) = owning_member(tx, instance)?
    else {
        return Ok(());
    };
    let mut claim = find_claim(tx, Scope::All, claim.into())?;
    let (ClaimState::Reserved { selection, .. } | ClaimState::Active { selection, .. }) =
        &claim.state
    else {
        return Ok(());
    };
    if selection.attempt != lease.attempt {
        return Ok(());
    }

    let selection = selection.clone();
    match &lease.state {
        LeaseState::Arming { waiting } if lease.lease == claim.id => {
            if claim.detail == *waiting {
                return Ok(());
            }

            claim.detail.clone_from(waiting);
        }
        LeaseState::Held { expires_at } if lease.lease == claim.id => {
            let next = ClaimState::Active {
                selection,
                expires_at: *expires_at,
                renewal: lease.renewal,
            };
            if claim.state == next {
                return Ok(());
            }

            claim.state = next;
            claim.detail = None;
        }
        LeaseState::Expired if lease.lease == claim.id => {
            retire_claim(tx, &mut claim, End::Expired)?;
        }
        _ => give_up(tx, &mut claim, "the member stopped before it was claimed")?,
    }
    update_claim(tx, &claim)
}

// Retires the member that a claim holds.
fn retire_claim(tx: &Connection, claim: &mut Claim, reason: End) -> Result<()> {
    let (ClaimState::Reserved { selection, .. } | ClaimState::Active { selection, .. }) =
        claim.state.clone()
    else {
        return Ok(());
    };
    retire_assigned(tx, claim, &selection)?;
    claim.state = ClaimState::Retiring { selection, reason };
    Ok(())
}

fn retire_assigned(tx: &Connection, claim: &Claim, selection: &Selection) -> Result<()> {
    let mut owned = member(tx, selection.member)?;
    if owned.state
        != (MemberState::Assigned {
            claim: claim.request.request_id,
        })
    {
        return Err(StoreError::conflict("lease no longer owns selected member"));
    }

    owned.state = MemberState::Retiring;
    update_member(tx, &owned)
}

// The claim looks for another member. The one it reserved goes, since its
// worker may hold it for this claim.
fn give_up(tx: &Connection, claim: &mut Claim, detail: &str) -> Result<()> {
    if let Some(selection) = claim.selection().cloned() {
        retire_assigned(tx, claim, &selection)?;
    }

    claim.state = ClaimState::Waiting;
    claim.detail = Some(detail.to_owned());
    Ok(())
}

// Takes the oldest member on the worker with the most of them, of the newest
// revision that has any ready.
fn assign(
    connection: &Connection,
    value: &mut Claim,
    online: &BTreeSet<NodeId>,
    wall: UnixMillis,
) -> Result<bool> {
    let record = find(connection, value.pool)?;
    if record.state != State::Active {
        return Ok(false);
    }

    let live = members(connection, record.id)?;
    if Supply::of(connection, &live)?.total > usize::from(record.spec.max_total) {
        return Ok(false);
    }

    let mut ready = Vec::new();
    for owned in live
        .into_iter()
        .filter(|member| member.state == MemberState::Ready)
    {
        let Some(instance) =
            records::get::<Instance>(connection, MEMBER_INSTANCE, [owned.run_request])?
        else {
            continue;
        };
        if instance.serves_traffic()
            && online.contains(&instance.worker)
            && !placement::leaving(connection, instance.worker)?
        {
            ready.push((owned, instance));
        }
    }

    let mut counts: BTreeMap<(u32, NodeId), usize> = BTreeMap::new();
    for (owned, instance) in &ready {
        *counts.entry((owned.revision, instance.worker)).or_default() += 1;
    }

    let Some((&(revision, worker), _)) = counts
        .iter()
        .max_by_key(|((revision, _), count)| (*revision, **count))
    else {
        return Ok(false);
    };
    let Some((mut owned, instance)) = ready
        .into_iter()
        .find(|(owned, instance)| owned.revision == revision && instance.worker == worker)
    else {
        return Ok(false);
    };

    owned.state = MemberState::Assigned {
        claim: value.request.request_id,
    };
    value.state = ClaimState::Reserved {
        selection: Selection {
            member: owned.run_request,
            instance: instance.id,
            attempt: instance.attempt,
        },
        answer_by: wall.after(ANSWER_MS),
    };
    value.detail = None;
    update_member(connection, &owned)?;
    Ok(true)
}

fn check_lease(record: &Pool, lease_ms: u64) -> Result<u64> {
    if lease_ms == 0 || lease_ms > record.spec.max_lease_ms {
        return Err(StoreError::invalid(format!(
            "the pool's leases last at most {} ms",
            record.spec.max_lease_ms
        )));
    }
    Ok(lease_ms)
}

impl ControllerStore {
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
        online: &BTreeSet<NodeId>,
        wall: UnixMillis,
    ) -> Result<Claim> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(old) = get_claim(&tx, request.request_id)? {
            let owner = find(&tx, old.pool)?;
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

        request.validate()?;
        let record: Pool = named::find_named(&tx, self.scope, &target)?;
        budget(&tx, record.project)?;
        let lease_ms = check_lease(&record, request.lease_ms.unwrap_or(record.spec.lease_ms))?;
        let wait_ms = record.spec.wait_ms(&request);
        if wait_ms > pool::MAX_WAIT_MS {
            return Err(StoreError::invalid(format!(
                "a claim waits at most {} ms",
                pool::MAX_WAIT_MS
            )));
        }

        if record.state != State::Active {
            return Err(StoreError::conflict("pool is paused or being removed"));
        }

        let mut value = Claim {
            id: LeaseId::new(),
            pool: record.id,
            lease_ms,
            renewal: 0,
            deadline: wall.after(wait_ms),
            state: ClaimState::Waiting,
            detail: None,
            request,
        };
        if !assign(&tx, &mut value, online, wall)? {
            if wait_ms == 0 {
                let why = obstacle(&tx, &record)?;
                return Err(StoreError::busy(format!("no member is ready: {why}")));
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

    // Gives a waiting claim a member, or ends it once it waited long enough.
    pub fn assign_pool_claim(
        &mut self,
        request: RequestId,
        online: &BTreeSet<NodeId>,
        wall: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        if value.state != ClaimState::Waiting {
            return Ok(());
        }

        if !assign(&tx, &mut value, online, wall)? {
            if !value.deadline.reached_by(wall) {
                return Ok(());
            }

            value.detail = Some(obstacle(&tx, &find(&tx, value.pool)?)?);
            value.state = ClaimState::Ended {
                selection: None,
                reason: End::TimedOut,
            };
        }

        update_claim(&tx, &value)?;
        tx.commit()
    }

    // Looks for another member when the worker of the reserved one is silent.
    pub fn abandon_pool_reservation(&mut self, request: RequestId, wall: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, request.into())?;
        let ClaimState::Reserved { answer_by, .. } = &value.state else {
            return Ok(());
        };
        if !answer_by.reached_by(wall) {
            return Ok(());
        }

        // Settings that this member couldn't take on would stop the next one too.
        if value.detail.is_some() {
            retire_claim(&tx, &mut value, End::Unavailable)?;
        } else {
            give_up(&tx, &mut value, "the member's worker did not answer")?;
        }

        update_claim(&tx, &value)?;
        tx.commit()
    }

    // Starts the lease anew. The worker does so when it hears of it, which
    // settles the claim again.
    pub fn renew_pool_claim(
        &mut self,
        target: impl Into<Target<RequestId>>,
        request: &RenewRequest,
        wall: UnixMillis,
    ) -> Result<Claim> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, self.scope, target.into())?;
        let ClaimState::Active { expires_at, .. } = &value.state else {
            return Err(StoreError::conflict("the claim holds no sandbox to renew"));
        };
        if expires_at.reached_by(wall) {
            return Err(StoreError::conflict("pool lease has expired"));
        }

        let record = find(&tx, value.pool)?;
        value.lease_ms = check_lease(&record, request.lease_ms.unwrap_or(value.lease_ms))?;
        value.renewal = value
            .renewal
            .checked_add(1)
            .ok_or_else(|| StoreError::conflict("the claim was renewed too often"))?;
        update_claim(&tx, &value)?;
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
        if let Some(expected) = expected
            && value
                .selection()
                .is_none_or(|selection| selection.attempt != expected)
        {
            return Err(StoreError::conflict(
                "lease release does not match its captured attempt",
            ));
        }

        if reason == End::Cancelled && matches!(value.state, ClaimState::Active { .. }) {
            return Ok(value);
        }

        match value.state {
            ClaimState::Waiting => {
                value.state = ClaimState::Ended {
                    selection: None,
                    reason,
                }
            }
            ClaimState::Reserved { .. } | ClaimState::Active { .. } => {
                retire_claim(&tx, &mut value, reason)?;
            }
            ClaimState::Retiring { .. } | ClaimState::Ended { .. } => return Ok(value),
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

    pub fn pool_access(&self, instance: InstanceId, access: PoolAccess) -> Result<()> {
        self::access(&self.connection, instance, access)
    }
}

// The claims that the pool starts members for, besides those it keeps waiting.
pub(crate) fn awaited(connection: &Connection, record: &Pool) -> Result<usize> {
    if record.spec.on_empty != OnEmpty::Start {
        return Ok(0);
    }

    Ok(list(connection, record.id)?
        .iter()
        .filter(|claim| claim.state == ClaimState::Waiting)
        .count())
}
