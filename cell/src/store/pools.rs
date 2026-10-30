//! Transactional pool ownership, disposable membership, and claim receipts.

use super::{ControllerStore, StoreError, find_instance, templates};
use crate::{
    domain::{
        AttemptId, DesiredState, Instance, InstanceId, InstanceSpec, ObservedState, RequestId,
        RunSource, RunSpec, RunStage, RunState,
    },
    pool::{
        self, Change, Claim, ClaimRequest, ClaimState, End, Member, MemberState, Record, Selection,
        State,
    },
    restart::BootTime,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::io::{self, ErrorKind};
use uuid::Uuid;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS sandbox_pools(id TEXT PRIMARY KEY,name TEXT UNIQUE,record TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS pool_members(request TEXT PRIMARY KEY,pool TEXT NOT NULL REFERENCES sandbox_pools(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS pool_members_owner ON pool_members(pool);
        CREATE TABLE IF NOT EXISTS pool_claims(request TEXT PRIMARY KEY,id TEXT UNIQUE NOT NULL,pool TEXT NOT NULL REFERENCES sandbox_pools(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS pool_claims_owner ON pool_claims(pool);
        CREATE TABLE IF NOT EXISTS pool_requests(request TEXT PRIMARY KEY,pool TEXT NOT NULL REFERENCES sandbox_pools(id),input TEXT NOT NULL);")?;
    Ok(())
}

fn missing() -> StoreError {
    io::Error::new(ErrorKind::NotFound, "pool or claim not found").into()
}
fn conflict(message: &str) -> StoreError {
    StoreError::Conflict(message.into())
}

fn lookup(connection: &Connection, target: &str) -> Result<Record, StoreError> {
    let value: Option<String> = connection
        .query_row(
            "SELECT record FROM sandbox_pools WHERE id=?1 OR name=?1",
            [target],
            |row| row.get(0),
        )
        .optional()?;
    serde_json::from_str(&value.ok_or_else(missing)?).map_err(Into::into)
}
fn save(connection: &Connection, record: &Record) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE sandbox_pools SET name=?2,record=?3 WHERE id=?1",
        params![
            record.id.to_string(),
            (record.state != State::Removed).then_some(&record.spec.name),
            serde_json::to_string(record)?
        ],
    )?;
    Ok(())
}
fn members(connection: &Connection, pool: Uuid) -> Result<Vec<Member>, StoreError> {
    connection
        .prepare("SELECT record FROM pool_members WHERE pool=?1 ORDER BY rowid")?
        .query_map([pool.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| serde_json::from_str(&row?).map_err(Into::into))
        .collect()
}
fn save_member(connection: &Connection, member: &Member) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE pool_members SET record=?2 WHERE request=?1",
        params![
            member.run_request.to_string(),
            serde_json::to_string(member)?
        ],
    )?;
    Ok(())
}
fn compare_member(connection: &Connection, old: &Member, next: &Member) -> Result<(), StoreError> {
    let changed = connection.execute(
        "UPDATE pool_members SET record=?2 WHERE request=?1 AND record=?3",
        params![
            old.run_request.to_string(),
            serde_json::to_string(next)?,
            serde_json::to_string(old)?
        ],
    )?;
    if changed != 1 {
        return Err(conflict("pool member observation was superseded"));
    }
    Ok(())
}
fn member(connection: &Connection, request: RequestId) -> Result<Member, StoreError> {
    let value: String = connection.query_row(
        "SELECT record FROM pool_members WHERE request=?1",
        [request.to_string()],
        |row| row.get(0),
    )?;
    Ok(serde_json::from_str(&value)?)
}
fn optional_claim(connection: &Connection, target: &str) -> Result<Option<Claim>, StoreError> {
    let value: Option<String> = connection
        .query_row(
            "SELECT record FROM pool_claims WHERE request=?1 OR id=?1",
            [target],
            |row| row.get(0),
        )
        .optional()?;
    value
        .map(|text| serde_json::from_str(&text).map_err(Into::into))
        .transpose()
}
fn claim(connection: &Connection, target: &str) -> Result<Claim, StoreError> {
    optional_claim(connection, target)?.ok_or_else(missing)
}
fn save_claim(connection: &Connection, claim: &Claim) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE pool_claims SET record=?2 WHERE request=?1",
        params![
            claim.request.request_id.to_string(),
            serde_json::to_string(claim)?
        ],
    )?;
    Ok(())
}
fn budget(connection: &Connection) -> Result<(), StoreError> {
    let count: u32 = connection.query_row(
        "SELECT (SELECT COUNT(*) FROM pool_requests)+(SELECT COUNT(*) FROM pool_claims)",
        [],
        |row| row.get(0),
    )?;
    if count >= pool::MAX_REQUESTS {
        return Err(StoreError::Busy("pool receipt catalogue is full"));
    }
    Ok(())
}
fn replay(
    connection: &Connection,
    request: RequestId,
    input: &str,
) -> Result<Option<Record>, StoreError> {
    let old: Option<(String, String)> = connection
        .query_row(
            "SELECT pool,input FROM pool_requests WHERE request=?1",
            [request.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((pool, previous)) = old {
        if previous != input {
            return Err(conflict("pool request ID already has different input"));
        }
        return lookup(connection, &pool).map(Some);
    }
    if connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pool_claims WHERE request=?1)",
        [request.to_string()],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(conflict("request ID already belongs to a pool claim"));
    }
    Ok(None)
}
fn receipt(
    connection: &Connection,
    request: RequestId,
    pool: Uuid,
    input: &str,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO pool_requests(request,pool,input) VALUES(?1,?2,?3)",
        params![request.to_string(), pool.to_string(), input],
    )?;
    Ok(())
}

/// Pool references preserve sources even when no member exists.
pub(super) fn template_consumers(
    connection: &Connection,
    template: Uuid,
) -> Result<Vec<Uuid>, StoreError> {
    connection
        .prepare(
            "SELECT id FROM sandbox_pools WHERE json_extract(record,'$.template')=?1
        AND json_extract(record,'$.state')<>'removed' ORDER BY id",
        )?
        .query_map([template.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| Uuid::parse_str(&row?).map_err(|_| conflict("invalid retained pool identity")))
        .collect()
}

/// Internal launch IDs resolve to exactly the environment accepted by their pool.
pub(super) fn launch_source(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<(RunSpec, RunSource)>, StoreError> {
    let owner: Option<String> = connection
        .query_row(
            "SELECT pool FROM pool_members WHERE request=?1",
            [request.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(owner) = owner else {
        return Ok(None);
    };
    let record = lookup(connection, &owner)?;
    let mut run = record.spec.run();
    run.template = Some(record.template.to_string());
    run.name = format!("pool-{request}");
    let mut spec = record.sandbox;
    spec.name = run.name.clone();
    Ok(Some((
        run,
        RunSource::Template {
            template: record.template,
            manifest: record.manifest,
            spec: Box::new(spec),
        },
    )))
}

/// Fence ordinary access until claim commit and after the lease begins retirement.
pub(super) fn access(
    connection: &Connection,
    instance: InstanceId,
    lifecycle: bool,
) -> Result<(), StoreError> {
    let value: Option<String> = connection
        .query_row(
            "SELECT m.record FROM pool_members m JOIN instances i ON
        i.creation_request=m.request WHERE i.id=?1",
            [instance.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(value) = value else {
        return Ok(());
    };
    let owned: Member = serde_json::from_str(&value)?;
    if lifecycle {
        return Err(conflict(
            "pool owns instance lifecycle; release its lease or remove the pool",
        ));
    }
    let MemberState::Assigned { claim: request } = owned.state else {
        return Err(conflict("pool member has no active caller lease"));
    };
    let selected = claim(connection, &request.to_string())?;
    if let ClaimState::Active { selection } = selected.state {
        let current = find_instance(connection, instance)?;
        if selection.instance == instance
            && selection.attempt == current.attempt
            && current.desired == DesiredState::Running
            && matches!(current.observed, ObservedState::Running { .. })
        {
            #[cfg(target_os = "linux")]
            {
                let now = crate::host::boot_time()?;
                if now.boot_id != selection.deadline.boot_id || selection.deadline.reached_by(&now)
                {
                    return Err(conflict("pool lease has expired"));
                }
            }
            return Ok(());
        }
    }
    Err(conflict("pool member lease is not active for this attempt"))
}

fn assign(
    connection: &Connection,
    value: &mut Claim,
    now: &BootTime,
    wall_ms: u64,
) -> Result<bool, StoreError> {
    let record = lookup(connection, &value.pool.to_string())?;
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
        let instance: Option<String> = connection
            .query_row(
                "SELECT record FROM instances WHERE creation_request=?1",
                [owned.run_request.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let Some(instance) = instance else {
            continue;
        };
        let instance: Instance = serde_json::from_str(&instance)?;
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
            expires_ms: wall_ms.saturating_add(value.lease_ms),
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
    /// Lost HTTP waiters cannot gain new ownership after a controller restart.
    pub(crate) fn recover_pool_waiters(&mut self) -> Result<(), StoreError> {
        for record in self.pools()? {
            for claim in self.pool_claims(record.id)? {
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
    /// Retained pool records, including immutable removal receipts.
    pub fn pools(&self) -> Result<Vec<Record>, StoreError> {
        self.connection
            .prepare("SELECT record FROM sandbox_pools ORDER BY rowid")?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| serde_json::from_str(&row?).map_err(Into::into))
            .collect()
    }
    /// Select a pool by immutable identity or its currently owned name.
    pub fn pool(&self, target: &str) -> Result<Record, StoreError> {
        lookup(&self.connection, target)
    }

    pub(crate) fn pool_create_replay(
        &self,
        request: &pool::CreateRequest,
    ) -> Result<Option<Record>, StoreError> {
        replay(
            &self.connection,
            request.request_id,
            &serde_json::to_string(&request.spec)?,
        )
    }

    pub(crate) fn create_pool(
        &mut self,
        request: pool::CreateRequest,
        template: Uuid,
        manifest: cell_image::ContentDigest,
        sandbox: InstanceSpec,
    ) -> Result<Record, StoreError> {
        request.spec.validate()?;
        let input = serde_json::to_string(&request.spec)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(record) = replay(&tx, request.request_id, &input)? {
            return Ok(record);
        }
        budget(&tx)?;
        let count: u32 =
            tx.query_row("SELECT COUNT(*) FROM sandbox_pools", [], |row| row.get(0))?;
        if count >= pool::MAX_POOLS {
            return Err(StoreError::Busy("pool catalogue is full"));
        }
        let source = RunSource::Template {
            template,
            manifest: manifest.clone(),
            spec: Box::new(sandbox.clone()),
        };
        templates::admit_source(&tx, &source)?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sandbox_pools WHERE name=?1)",
            [&request.spec.name],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(conflict("pool name is already owned"));
        }
        let record = Record {
            id: Uuid::new_v4(),
            request_id: request.request_id,
            spec: request.spec,
            template,
            manifest,
            sandbox,
            state: State::Active,
            force: false,
            failures: 0,
            retry_at: None,
            blocked: None,
        };
        tx.execute(
            "INSERT INTO sandbox_pools(id,name,record) VALUES(?1,?2,?3)",
            params![
                record.id.to_string(),
                record.spec.name,
                serde_json::to_string(&record)?
            ],
        )?;
        receipt(&tx, request.request_id, record.id, &input)?;
        tx.commit()?;
        Ok(record)
    }

    /// Replayable operator intent, preserving already accepted lease deadlines.
    pub fn mutate_pool(
        &mut self,
        target: &str,
        request: pool::MutationRequest,
    ) -> Result<Record, StoreError> {
        let input = serde_json::to_string(&(target, &request.change))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(record) = replay(&tx, request.request_id, &input)? {
            return Ok(record);
        }
        budget(&tx)?;
        let mut record = lookup(&tx, target)?;
        if matches!(record.state, State::Removing | State::Removed)
            && !matches!(request.change, Change::Remove { .. })
        {
            return Err(conflict("pool removal already fences changes"));
        }
        match request.change {
            Change::Pause => record.state = State::Paused,
            Change::Resume => {
                record.state = State::Active;
                record.failures = 0;
                record.retry_at = None;
                record.blocked = None;
            }
            Change::Capacity { ready, max_total } => {
                record.spec.ready = ready;
                record.spec.max_total = max_total;
                record.spec.validate()?;
            }
            Change::Remove { force } => {
                if record.state != State::Removed {
                    record.state = State::Removing;
                }
                record.force |= force;
            }
        }
        save(&tx, &record)?;
        receipt(&tx, request.request_id, record.id, &input)?;
        tx.commit()?;
        Ok(record)
    }

    pub(crate) fn pool_members(&self, pool: Uuid) -> Result<Vec<Member>, StoreError> {
        members(&self.connection, pool)
    }

    pub(crate) fn allocate_pool_member(
        &mut self,
        pool: Uuid,
        now: &BootTime,
    ) -> Result<Option<Member>, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let record = lookup(&tx, &pool.to_string())?;
        if record.state != State::Active
            || record.failures >= 5
            || record
                .retry_at
                .as_ref()
                .is_some_and(|at| at.boot_id == now.boot_id && !at.reached_by(now))
        {
            return Ok(None);
        }
        let live = members(&tx, pool)?;
        let total = live
            .iter()
            .filter(|member| member.state != MemberState::Removed)
            .count();
        let available = live
            .iter()
            .filter(|member| matches!(member.state, MemberState::Starting | MemberState::Ready))
            .count();
        if total >= usize::from(record.spec.max_total)
            || available >= usize::from(record.spec.ready)
        {
            return Ok(None);
        }
        let count: u32 = tx.query_row("SELECT COUNT(*) FROM pool_members", [], |row| row.get(0))?;
        if count >= pool::MAX_HISTORY {
            return Err(StoreError::Busy("pool member history is full"));
        }
        let member = Member {
            pool,
            run_request: RequestId::internal(),
            stop_request: RequestId::internal(),
            remove_request: RequestId::internal(),
            state: MemberState::Starting,
            ready_deadline: None,
        };
        tx.execute(
            "INSERT INTO pool_members(request,pool,record) VALUES(?1,?2,?3)",
            params![
                member.run_request.to_string(),
                pool.to_string(),
                serde_json::to_string(&member)?
            ],
        )?;
        tx.commit()?;
        Ok(Some(member))
    }

    pub(crate) fn begin_pool_member(&mut self, member: &Member) -> Result<(), StoreError> {
        let (run, source) =
            launch_source(&self.connection, member.run_request)?.ok_or_else(missing)?;
        self.begin_run(member.run_request, run, source)?;
        Ok(())
    }

    pub(crate) fn observe_pool_member(
        &mut self,
        old: &Member,
        state: MemberState,
    ) -> Result<(), StoreError> {
        let mut next = old.clone();
        next.state = state;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        compare_member(&tx, old, &next)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn pool_readiness_deadline(
        &mut self,
        old: &Member,
        deadline: BootTime,
    ) -> Result<Member, StoreError> {
        let mut next = old.clone();
        if next.ready_deadline.is_none() {
            next.ready_deadline = Some(deadline);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        compare_member(&tx, old, &next)?;
        tx.commit()?;
        Ok(next)
    }

    /// Inspect concrete ownership and actual execution progress without exposing task data.
    pub fn inspect_pool(&self, target: &str) -> Result<pool::Inspection, StoreError> {
        let record = self.pool(target)?;
        let members = self
            .pool_members(record.id)?
            .into_iter()
            .filter(|member| member.state != MemberState::Removed)
            .map(|member| {
                Ok(pool::MemberInspection {
                    instance: self
                        .creation(member.run_request)?
                        .map(|value| value.instance),
                    run: self.run_intent(member.run_request)?,
                    member,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        let claims: Vec<_> = self
            .pool_claims(record.id)?
            .into_iter()
            .filter(|claim| !matches!(claim.state, ClaimState::Ended { .. }))
            .collect();
        let mut counts = pool::Counts::default();
        for entry in &members {
            counts.total += 1;
            match entry.member.state {
                MemberState::Starting => counts.starting += 1,
                MemberState::Ready => counts.ready += 1,
                MemberState::Assigned { .. } => counts.leased += 1,
                MemberState::Retiring => counts.retiring += 1,
                MemberState::Removed => {}
            }
            counts.uncertain += u32::from(entry.instance.as_ref().is_some_and(|instance| {
                matches!(instance.observed, ObservedState::Unknown { .. })
            }));
            counts.capacity_waits += u32::from(entry.run.as_ref().is_some_and(|run| {
                matches!(
                    run.state,
                    RunState::Pending {
                        stage: RunStage::Capacity
                    }
                )
            }));
        }
        counts.waiters = u32::try_from(
            claims
                .iter()
                .filter(|claim| matches!(claim.state, ClaimState::Waiting { .. }))
                .count(),
        )
        .map_err(|_| conflict("pool waiter count exceeds supported bounds"))?;
        Ok(pool::Inspection {
            over_limit: counts.total > u32::from(record.spec.max_total),
            counts,
            pool: record,
            members,
            claims,
        })
    }

    /// Lookup by immutable lease identity or original claim request after a lost response.
    pub fn pool_claim(&self, target: &str) -> Result<Claim, StoreError> {
        claim(&self.connection, target)
    }

    pub(crate) fn pool_claims(&self, pool: Uuid) -> Result<Vec<Claim>, StoreError> {
        self.connection
            .prepare("SELECT record FROM pool_claims WHERE pool=?1 ORDER BY rowid")?
            .query_map([pool.to_string()], |row| row.get::<_, String>(0))?
            .map(|row| serde_json::from_str(&row?).map_err(Into::into))
            .collect()
    }

    /// Accept one bounded claim, atomically reserving a member when one is ready.
    pub fn claim_pool(
        &mut self,
        target: &str,
        request: ClaimRequest,
        now: &BootTime,
        wall_ms: u64,
    ) -> Result<Claim, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = optional_claim(&tx, &request.request_id.to_string())? {
            let owner = lookup(&tx, &old.pool.to_string())?;
            if old.request != request
                || (target != owner.spec.name && target != owner.id.to_string())
            {
                return Err(conflict(
                    "claim request ID already has different input or owner",
                ));
            }
            return Ok(old);
        }
        budget(&tx)?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pool_requests WHERE request=?1)",
            [request.request_id.to_string()],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(conflict("request ID belongs to another pool action"));
        }
        let record = lookup(&tx, target)?;
        let lease_ms = request.lease_ms.unwrap_or(record.spec.lease_ms);
        if request.wait_ms > pool::MAX_WAIT_MS
            || lease_ms == 0
            || lease_ms > record.spec.max_lease_ms
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "claim wait or lease duration exceeds pool limits",
            )
            .into());
        }
        if record.state != State::Active {
            return Err(conflict("pool is paused or being removed"));
        }
        let mut value = Claim {
            id: Uuid::new_v4(),
            pool: record.id,
            lease_ms,
            state: ClaimState::Waiting {
                deadline: now.after(request.wait_ms),
            },
            request,
        };
        if !assign(&tx, &mut value, now, wall_ms)? {
            if value.request.wait_ms == 0 {
                return Err(StoreError::Busy("pool has no ready member"));
            }
            let waiters: u32 = tx.query_row(
                "SELECT COUNT(*) FROM pool_claims WHERE
                json_extract(record,'$.state.kind')='waiting'",
                [],
                |row| row.get(0),
            )?;
            if waiters >= pool::MAX_WAITERS {
                return Err(StoreError::Busy("pool claim waiting queue is full"));
            }
        }
        tx.execute(
            "INSERT INTO pool_claims(request,id,pool,record) VALUES(?1,?2,?3,?4)",
            params![
                value.request.request_id.to_string(),
                value.id.to_string(),
                value.pool.to_string(),
                serde_json::to_string(&value)?
            ],
        )?;
        tx.commit()?;
        Ok(value)
    }

    pub(crate) fn assign_pool_claim(
        &mut self,
        request: RequestId,
        now: &BootTime,
        wall_ms: u64,
    ) -> Result<Claim, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = claim(&tx, &request.to_string())?;
        if let ClaimState::Waiting { ref deadline } = value.state {
            if deadline.boot_id != now.boot_id || deadline.reached_by(now) {
                value.state = ClaimState::Ended {
                    selection: None,
                    reason: End::TimedOut,
                };
            } else {
                assign(&tx, &mut value, now, wall_ms)?;
            }
            save_claim(&tx, &value)?;
        }
        tx.commit()?;
        Ok(value)
    }

    pub(crate) fn activate_pool_claim(&mut self, request: RequestId) -> Result<Claim, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = claim(&tx, &request.to_string())?;
        if let ClaimState::Reserved { selection } = value.state.clone() {
            let owned = member(&tx, selection.member)?;
            if owned.state != (MemberState::Assigned { claim: request })
                || lookup(&tx, &value.pool.to_string())?.state != State::Active
            {
                return Err(conflict("claim reservation is no longer active"));
            }
            let current = find_instance(&tx, selection.instance)?;
            if current.attempt != selection.attempt || current.desired != DesiredState::Running {
                return Err(conflict("claim attempt changed during deadline handoff"));
            }
            value.state = ClaimState::Active { selection };
            save_claim(&tx, &value)?;
        }
        tx.commit()?;
        Ok(value)
    }

    pub(crate) fn end_pool_claim(
        &mut self,
        target: &str,
        reason: End,
        expected: Option<AttemptId>,
    ) -> Result<Claim, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = claim(&tx, target)?;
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
            return Err(conflict(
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
                    return Err(conflict("lease no longer owns selected member"));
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

    pub(crate) fn finish_pool_claim_if_removed(
        &mut self,
        request: RequestId,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = claim(&tx, &request.to_string())?;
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

    pub(crate) fn observe_pool(&mut self, old: &Record, next: &Record) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if serde_json::to_string(&lookup(&tx, &old.id.to_string())?)? != serde_json::to_string(old)?
        {
            return Err(conflict("pool observation was superseded"));
        }
        save(&tx, next)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn pool_access(
        &self,
        instance: InstanceId,
        lifecycle: bool,
    ) -> Result<(), StoreError> {
        access(&self.connection, instance, lifecycle)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
