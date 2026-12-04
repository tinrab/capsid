use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    Name, PoolId, RequestId, RunSpec, Source,
    pool::{self, Member, MemberState, State},
    run::RunSource,
    time::BootTime,
};
use rusqlite::{Connection, params};

use crate::controller::{ControllerStore, pools::find_pool};

const MEMBERS: &str = "SELECT record FROM pool_members WHERE pool = ?1 ORDER BY rowid";

const MEMBER: &str = "SELECT record FROM pool_members WHERE request = ?1";

const MEMBER_POOL: &str = "SELECT pool FROM pool_members WHERE request = ?1";

const UPDATE_MEMBER: &str = "UPDATE pool_members SET record = ?2 WHERE request = ?1";

const COMPARE_MEMBER: &str =
    "UPDATE pool_members SET record = ?2 WHERE request = ?1 AND record = ?3";

pub(crate) fn members(connection: &Connection, pool: PoolId) -> Result<Vec<Member>> {
    records::list(connection, MEMBERS, [pool])
}

pub(crate) fn update_member(connection: &Connection, member: &Member) -> Result<()> {
    let changed = connection.execute(
        UPDATE_MEMBER,
        params![member.run_request, records::encode(member)?],
    )?;
    if changed != 1 {
        return Err(StoreError::not_found(
            Resource::Pool,
            member.run_request.to_string(),
        ));
    }
    Ok(())
}

fn compare_member(connection: &Connection, old: &Member, next: &Member) -> Result<()> {
    let changed = connection.execute(
        COMPARE_MEMBER,
        params![
            old.run_request,
            records::encode(next)?,
            records::encode(old)?
        ],
    )?;
    if changed != 1 {
        return Err(StoreError::conflict(
            "pool member observation was superseded",
        ));
    }
    Ok(())
}

pub(crate) fn member(connection: &Connection, request: RequestId) -> Result<Member> {
    records::find(connection, MEMBER, [request], Resource::Pool, request)
}

pub(crate) struct MemberLaunch {
    pub run: RunSpec,
    pub source: RunSource,
}

pub(crate) fn launch_source(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<MemberLaunch>> {
    let Some(owner) = records::value::<PoolId>(connection, MEMBER_POOL, [request])? else {
        return Ok(None);
    };
    let record = find_pool(connection, owner)?;
    let mut run = record.spec.run();
    run.launch.source = Source::Template(record.template.to_string());
    run.name = Name::create(format!("pool-{request}"))?;
    let mut spec = record.sandbox;
    spec.name = run.name.clone();
    Ok(Some(MemberLaunch {
        run,
        source: RunSource::Template {
            template: record.template,
            manifest: record.manifest,
            spec: Box::new(spec),
        },
    }))
}

impl ControllerStore {
    pub fn list_pool_members(&self, pool: PoolId) -> Result<Vec<Member>> {
        members(&self.connection, pool)
    }

    pub fn allocate_pool_member(&mut self, pool: PoolId, now: &BootTime) -> Result<Option<Member>> {
        let tx = self.connection.write()?;
        let record = find_pool(&tx, pool)?;
        if record.state != State::Active
            || record.failures >= pool::MAX_REPLENISH_FAILURES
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
            StoreError::busy("pool member history is full"),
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

    pub fn begin_pool_member(&mut self, member: &Member) -> Result<()> {
        let MemberLaunch { run, source } = launch_source(&self.connection, member.run_request)?
            .ok_or_else(|| StoreError::not_found(Resource::Run, member.run_request.to_string()))?;
        self.begin_run(member.run_request, run, source)?;
        Ok(())
    }

    pub fn observe_pool_member(&mut self, old: &Member, state: MemberState) -> Result<()> {
        let mut next = old.clone();
        next.state = state;
        let tx = self.connection.write()?;
        compare_member(&tx, old, &next)?;
        tx.commit()?;
        Ok(())
    }

    pub fn pool_readiness_deadline(&mut self, old: &Member, deadline: BootTime) -> Result<Member> {
        let mut next = old.clone();
        if next.ready_deadline.is_none() {
            next.ready_deadline = Some(deadline);
        }

        let tx = self.connection.write()?;
        compare_member(&tx, old, &next)?;
        tx.commit()?;
        Ok(next)
    }
}
