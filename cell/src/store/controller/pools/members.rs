use cell_model::{
    Name, PoolId, RequestId, RunSpec, Source,
    pool::{self, Member, MemberState, State},
    time::BootTime,
};
use rusqlite::{Connection, OptionalExtension, params};

use super::{ControllerStore, Resource, StoreError, find_pool, records};
use crate::runs::RunSource;

pub(crate) fn members(connection: &Connection, pool: PoolId) -> Result<Vec<Member>, StoreError> {
    records::list(
        connection,
        "SELECT record FROM pool_members WHERE pool = ?1 ORDER BY rowid",
        [pool],
    )
}

pub(crate) fn save_member(connection: &Connection, member: &Member) -> Result<(), StoreError> {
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

pub(crate) fn member(connection: &Connection, request: RequestId) -> Result<Member, StoreError> {
    let record: String = connection.query_row(
        "SELECT record FROM pool_members WHERE request = ?1",
        [request],
        |row| row.get(0),
    )?;
    records::decode(&record)
}

pub(crate) struct MemberLaunch {
    pub(crate) run: RunSpec,
    pub(crate) source: RunSource,
}

pub(crate) fn launch_source(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<MemberLaunch>, StoreError> {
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
    pub(crate) fn list_pool_members(&self, pool: PoolId) -> Result<Vec<Member>, StoreError> {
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
        let MemberLaunch { run, source } = launch_source(&self.connection, member.run_request)?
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
}
