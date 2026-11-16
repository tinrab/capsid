use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{
    ControllerStore, Resource, Selector, StoreError, find_instance,
    receipts::{self, RequestKind},
    records::{self, Named},
    templates,
};
use crate::{
    domain::{
        AttemptId, DesiredState, Instance, InstanceId, InstanceSpec, LeaseId, ObservedState,
        PoolId, RequestId, RunSpec, Source, TemplateId, restart::BootTime,
    },
    pool::{
        self, Change, Claim, ClaimRequest, ClaimState, End, Member, MemberState, Record, Selection,
        State,
    },
    runs::{RunSource, RunStage, RunState},
};

const TEMPLATE_CONSUMERS: &str = "
    SELECT id FROM sandbox_pools
    WHERE json_extract(record, '$.template') = ?1
        AND json_extract(record, '$.state') <> 'removed'
    ORDER BY id";

const OWNING_MEMBER: &str = "
    SELECT m.record FROM pool_members m
    JOIN instances i ON i.creation_request = m.request
    WHERE i.id = ?1";

const WAITING_CLAIMS: &str =
    "SELECT COUNT(*) FROM pool_claims WHERE json_extract(record, '$.state.kind') = 'waiting'";

#[derive(Serialize, Deserialize)]
struct Receipt {
    pool: PoolId,
    input: String,
}

impl Named for Record {
    type Id = PoolId;

    const RESOURCE: Resource = Resource::Pool;

    const BY_ID: &'static str = "SELECT record FROM sandbox_pools WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM sandbox_pools WHERE name = ?1";
}

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS sandbox_pools(id TEXT PRIMARY KEY,name TEXT UNIQUE,record TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS pool_members(request TEXT PRIMARY KEY,pool TEXT NOT NULL REFERENCES sandbox_pools(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS pool_members_owner ON pool_members(pool);
        CREATE TABLE IF NOT EXISTS pool_claims(request TEXT PRIMARY KEY,id TEXT UNIQUE NOT NULL,pool TEXT NOT NULL REFERENCES sandbox_pools(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS pool_claims_owner ON pool_claims(pool);")?;
    Ok(())
}

fn find_pool(connection: &Connection, id: PoolId) -> Result<Record, StoreError> {
    records::find(connection, Record::BY_ID, [id], Resource::Pool, id)
}

fn save(connection: &Connection, record: &Record) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE sandbox_pools SET name = ?2, record = ?3 WHERE id = ?1",
        params![
            record.id,
            (record.state != State::Removed).then_some(&record.spec.name),
            records::encode(record)?
        ],
    )?;
    Ok(())
}

fn members(connection: &Connection, pool: PoolId) -> Result<Vec<Member>, StoreError> {
    records::list(
        connection,
        "SELECT record FROM pool_members WHERE pool = ?1 ORDER BY rowid",
        [pool],
    )
}

fn save_member(connection: &Connection, member: &Member) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE pool_members SET record = ?2 WHERE request = ?1",
        params![member.run_request, records::encode(member)?],
    )?;
    Ok(())
}

fn compare_member(connection: &Connection, old: &Member, next: &Member) -> Result<(), StoreError> {
    let changed = connection.execute(
        "UPDATE pool_members SET record = ?2 WHERE request = ?1 AND record = ?3",
        params![
            old.run_request,
            records::encode(next)?,
            records::encode(old)?
        ],
    )?;
    if changed != 1 {
        return Err(StoreError::Conflict(
            "pool member observation was superseded".into(),
        ));
    }
    Ok(())
}

fn member(connection: &Connection, request: RequestId) -> Result<Member, StoreError> {
    let record: String = connection.query_row(
        "SELECT record FROM pool_members WHERE request = ?1",
        [request],
        |row| row.get(0),
    )?;
    records::decode(&record)
}

fn get_claim(connection: &Connection, target: &str) -> Result<Option<Claim>, StoreError> {
    let Ok(id) = target.parse::<RequestId>() else {
        return Ok(None);
    };
    records::get(
        connection,
        "SELECT record FROM pool_claims WHERE request = ?1 OR id = ?1",
        [id],
    )
}

fn find_claim(connection: &Connection, target: &str) -> Result<Claim, StoreError> {
    get_claim(connection, target)?.ok_or_else(|| StoreError::not_found(Resource::Pool, target))
}

fn save_claim(connection: &Connection, claim: &Claim) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE pool_claims SET record = ?2 WHERE request = ?1",
        params![claim.request.request_id, records::encode(claim)?],
    )?;
    Ok(())
}

fn budget(connection: &Connection) -> Result<(), StoreError> {
    let claims = records::count(connection, "SELECT COUNT(*) FROM pool_claims", [])?;
    if receipts::count(connection, RequestKind::Pool)? + claims >= u64::from(pool::MAX_REQUESTS) {
        return Err(StoreError::Busy("pool receipt catalogue is full"));
    }
    Ok(())
}

fn previous(
    connection: &Connection,
    request: RequestId,
    input: &str,
) -> Result<Option<Record>, StoreError> {
    if let Some(receipt) = receipts::get::<Receipt>(connection, RequestKind::Pool, request)? {
        if receipt.input != input {
            return Err(StoreError::Conflict(
                "pool request ID already has different input".into(),
            ));
        }
        return find_pool(connection, receipt.pool).map(Some);
    }

    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM pool_claims WHERE request = ?1)",
        [request],
    )? {
        return Err(StoreError::Conflict(
            "request ID already belongs to a pool claim".into(),
        ));
    }
    Ok(None)
}

pub(crate) fn template_consumers(
    connection: &Connection,
    template: TemplateId,
) -> Result<Vec<PoolId>, StoreError> {
    records::values(connection, TEMPLATE_CONSUMERS, [template])
}

pub(crate) fn launch_source(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<(RunSpec, RunSource)>, StoreError> {
    let owner: Option<PoolId> = connection
        .query_row(
            "SELECT pool FROM pool_members WHERE request = ?1",
            [request],
            |row| row.get(0),
        )
        .optional()?;
    let Some(owner) = owner else {
        return Ok(None);
    };
    let record = find_pool(connection, owner)?;
    let mut run = record.spec.run();
    run.launch.source = Source::Template(record.template.to_string());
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

pub(crate) fn access(
    connection: &Connection,
    instance: InstanceId,
    lifecycle: bool,
) -> Result<(), StoreError> {
    let Some(owned) = records::get::<Member>(connection, OWNING_MEMBER, [instance])? else {
        return Ok(());
    };
    if lifecycle {
        return Err(StoreError::Conflict(
            "pool owns instance lifecycle; release its lease or remove the pool".into(),
        ));
    }

    let MemberState::Assigned { claim: request } = owned.state else {
        return Err(StoreError::Conflict(
            "pool member has no active caller lease".into(),
        ));
    };
    let selected = find_claim(connection, &request.to_string())?;
    if let ClaimState::Active { selection } = selected.state {
        let current = find_instance(connection, instance)?;
        if selection.instance == instance
            && selection.attempt == current.attempt
            && current.desired == DesiredState::Running
            && matches!(current.observed, ObservedState::Running { .. })
        {
            {
                let now = crate::host::boot_time()?;
                if now.boot_id != selection.deadline.boot_id || selection.deadline.reached_by(&now)
                {
                    return Err(StoreError::Conflict("pool lease has expired".into()));
                }
            }
            return Ok(());
        }
    }
    Err(StoreError::Conflict(
        "pool member lease is not active for this attempt".into(),
    ))
}

fn assign(
    connection: &Connection,
    value: &mut Claim,
    now: &BootTime,
    wall_ms: u64,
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

    pub fn pools(&self) -> Result<Vec<Record>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM sandbox_pools ORDER BY rowid",
            [],
        )
    }

    pub fn pool(&self, target: impl Selector) -> Result<Record, StoreError> {
        records::find_named(&self.connection, &target.selector())
    }

    pub(crate) fn created_pool(
        &self,
        request: &pool::CreateRequest,
    ) -> Result<Option<Record>, StoreError> {
        previous(
            &self.connection,
            request.request_id,
            &records::encode(&request.spec)?,
        )
    }

    pub(crate) fn create_pool(
        &mut self,
        request: pool::CreateRequest,
        template: TemplateId,
        manifest: cell_protocol::ContentDigest,
        sandbox: InstanceSpec,
    ) -> Result<Record, StoreError> {
        request.spec.validate()?;
        let input = records::encode(&request.spec)?;
        let tx = self.connection.write()?;
        if let Some(record) = previous(&tx, request.request_id, &input)? {
            return Ok(record);
        }

        budget(&tx)?;
        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM sandbox_pools",
            [],
            u64::from(pool::MAX_POOLS),
            StoreError::Busy("pool catalogue is full"),
        )?;

        let source = RunSource::Template {
            template,
            manifest: manifest.clone(),
            spec: Box::new(sandbox.clone()),
        };
        templates::admit_source(&tx, &source)?;
        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM sandbox_pools WHERE name = ?1)",
            [&request.spec.name],
        )? {
            return Err(StoreError::Conflict("pool name is already owned".into()));
        }

        let record = Record {
            id: PoolId::new(),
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
            "INSERT INTO sandbox_pools (id, name, record) VALUES (?1, ?2, ?3)",
            params![record.id, record.spec.name, records::encode(&record)?],
        )?;
        let receipt = Receipt {
            pool: record.id,
            input,
        };
        receipts::insert(&tx, RequestKind::Pool, request.request_id, &receipt)?;
        tx.commit()?;
        Ok(record)
    }

    pub fn mutate_pool(
        &mut self,
        target: &str,
        request: pool::ChangeRequest,
    ) -> Result<Record, StoreError> {
        let input = records::encode(&(target, &request.change))?;
        let tx = self.connection.write()?;
        if let Some(record) = previous(&tx, request.request_id, &input)? {
            return Ok(record);
        }

        budget(&tx)?;
        let mut record: Record = records::find_named(&tx, target)?;
        if matches!(record.state, State::Removing | State::Removed)
            && !matches!(request.change, Change::Remove { .. })
        {
            return Err(StoreError::Conflict(
                "pool removal already fences changes".into(),
            ));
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
        let receipt = Receipt {
            pool: record.id,
            input,
        };
        receipts::insert(&tx, RequestKind::Pool, request.request_id, &receipt)?;
        tx.commit()?;
        Ok(record)
    }

    pub(crate) fn pool_members(&self, pool: PoolId) -> Result<Vec<Member>, StoreError> {
        members(&self.connection, pool)
    }

    pub(crate) fn allocate_pool_member(
        &mut self,
        pool: PoolId,
        now: &BootTime,
    ) -> Result<Option<Member>, StoreError> {
        let tx = self.connection.write()?;
        let record = find_pool(&tx, pool)?;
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

        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM pool_members",
            [],
            u64::from(pool::MAX_HISTORY),
            StoreError::Busy("pool member history is full"),
        )?;

        let member = Member {
            pool,
            run_request: RequestId::internal(),
            stop_request: RequestId::internal(),
            remove_request: RequestId::internal(),
            state: MemberState::Starting,
            ready_deadline: None,
        };
        tx.execute(
            "INSERT INTO pool_members (request, pool, record) VALUES (?1, ?2, ?3)",
            params![member.run_request, pool, records::encode(&member)?],
        )?;
        tx.commit()?;
        Ok(Some(member))
    }

    pub(crate) fn begin_pool_member(&mut self, member: &Member) -> Result<(), StoreError> {
        let (run, source) = launch_source(&self.connection, member.run_request)?
            .ok_or_else(|| StoreError::not_found(Resource::Run, member.run_request.to_string()))?;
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
        let tx = self.connection.write()?;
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

        let tx = self.connection.write()?;
        compare_member(&tx, old, &next)?;
        tx.commit()?;
        Ok(next)
    }

    pub fn inspect_pool(&self, target: impl Selector) -> Result<pool::Inspection, StoreError> {
        let target = &*target.selector();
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
        .map_err(|_| StoreError::Conflict("pool waiter count exceeds supported bounds".into()))?;
        Ok(pool::Inspection {
            over_limit: counts.total > u32::from(record.spec.max_total),
            counts,
            pool: record,
            members,
            claims,
        })
    }

    pub fn pool_claim(&self, target: impl Selector) -> Result<Claim, StoreError> {
        find_claim(&self.connection, &target.selector())
    }

    pub(crate) fn pool_claims(&self, pool: PoolId) -> Result<Vec<Claim>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM pool_claims WHERE pool = ?1 ORDER BY rowid",
            [pool],
        )
    }

    pub fn claim_pool(
        &mut self,
        target: &str,
        request: ClaimRequest,
        now: &BootTime,
        wall_ms: u64,
    ) -> Result<Claim, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = get_claim(&tx, &request.request_id.to_string())? {
            let owner = find_pool(&tx, old.pool)?;
            if old.request != request
                || (target != owner.spec.name && target != owner.id.to_string())
            {
                return Err(StoreError::Conflict(
                    "claim request ID already has different input or owner".into(),
                ));
            }
            return Ok(old);
        }

        budget(&tx)?;
        if receipts::get::<Receipt>(&tx, RequestKind::Pool, request.request_id)?.is_some() {
            return Err(StoreError::Conflict(
                "request ID belongs to another pool action".into(),
            ));
        }

        let record: Record = records::find_named(&tx, target)?;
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
            return Err(StoreError::Conflict(
                "pool is paused or being removed".into(),
            ));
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
        if !assign(&tx, &mut value, now, wall_ms)? {
            if value.request.wait_ms == 0 {
                return Err(StoreError::Busy("pool has no ready member"));
            }

            records::ensure_capacity(
                &tx,
                WAITING_CLAIMS,
                [],
                u64::from(pool::MAX_WAITERS),
                StoreError::Busy("pool claim waiting queue is full"),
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

    pub(crate) fn assign_pool_claim(
        &mut self,
        request: RequestId,
        now: &BootTime,
        wall_ms: u64,
    ) -> Result<Claim, StoreError> {
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, &request.to_string())?;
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
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, &request.to_string())?;
        if let ClaimState::Reserved { selection } = value.state.clone() {
            let owned = member(&tx, selection.member)?;
            if owned.state != (MemberState::Assigned { claim: request })
                || find_pool(&tx, value.pool)?.state != State::Active
            {
                return Err(StoreError::Conflict(
                    "claim reservation is no longer active".into(),
                ));
            }

            let current = find_instance(&tx, selection.instance)?;
            if current.attempt != selection.attempt || current.desired != DesiredState::Running {
                return Err(StoreError::Conflict(
                    "claim attempt changed during deadline handoff".into(),
                ));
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
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, target)?;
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
            return Err(StoreError::Conflict(
                "lease release does not match its captured attempt".into(),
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
                    return Err(StoreError::Conflict(
                        "lease no longer owns selected member".into(),
                    ));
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
        let tx = self.connection.write()?;
        let mut value = find_claim(&tx, &request.to_string())?;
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
        let tx = self.connection.write()?;
        if records::encode(&find_pool(&tx, old.id)?)? != records::encode(old)? {
            return Err(StoreError::Conflict(
                "pool observation was superseded".into(),
            ));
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

#[cfg(test)]
mod tests;
