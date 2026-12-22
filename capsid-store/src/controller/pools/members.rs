use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    InstanceId, Name, NodeId, PoolId, RequestId,
    pool::{self, Member, MemberState, Pool, State},
    run::{self, RunSource},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore, failure,
    instances::get_intent,
    placement,
    pools::{
        claims::{awaited, get_owning_member},
        find,
    },
    runs::OwnedLaunch,
};

const LIST_MEMBERS: &str = "SELECT record FROM pool_members WHERE pool = ?1 ORDER BY rowid";

const MEMBER_BY_REQUEST: &str = "SELECT record FROM pool_members WHERE request = ?1";

const MEMBER_POOL: &str = "SELECT pool FROM pool_members WHERE request = ?1";

const MEMBER_WORKER: &str = "SELECT node FROM instances WHERE creation_request = ?1";

const UPDATE_MEMBER: &str = "UPDATE pool_members SET record = ?2 WHERE request = ?1";

const COMPARE_MEMBER: &str =
    "UPDATE pool_members SET record = ?2 WHERE request = ?1 AND record = ?3";

const COUNT_LIVE_MEMBERS: &str =
    "SELECT COUNT(*) FROM pool_members WHERE json_extract(record, '$.state.kind') <> 'removed'";

const INSERT_MEMBER: &str = "INSERT INTO pool_members (request, pool, record) VALUES (?1, ?2, ?3)";

pub(crate) fn list_members(connection: &Connection, pool: PoolId) -> Result<Vec<Member>> {
    records::list(connection, LIST_MEMBERS, [pool])
}

pub(crate) fn update_member(connection: &Connection, member: &Member) -> Result<()> {
    records::update(
        connection,
        UPDATE_MEMBER,
        params![member.run_request, records::encode(member)?],
        Resource::PoolMember,
        member.run_request,
    )
}

fn compare_member(connection: &Connection, old: &Member, next: &Member) -> Result<()> {
    let changed = records::execute(
        connection,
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

pub(crate) fn find_member(connection: &Connection, request: RequestId) -> Result<Member> {
    records::find(
        connection,
        MEMBER_BY_REQUEST,
        [request],
        Resource::PoolMember,
        request,
    )
}

fn waits(member: &Member) -> bool {
    matches!(member.state, MemberState::Starting | MemberState::Ready)
}

pub(crate) fn retire(connection: &Connection, member: &Member) -> Result<()> {
    update_member(
        connection,
        &Member {
            state: MemberState::Retiring,
            ..member.clone()
        },
    )
}

fn outdated<'a>(record: &Pool, live: &'a [Member]) -> impl Iterator<Item = &'a Member> {
    let revision = record.revision;
    live.iter()
        .filter(move |member| waits(member) && member.revision != revision)
}

pub(crate) fn get_member_worker(
    connection: &Connection,
    member: &Member,
) -> Result<Option<NodeId>> {
    records::value(connection, MEMBER_WORKER, [member.run_request])
}

// The pool that a run starts a member of.
pub(crate) fn get_member_pool(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<PoolId>> {
    records::value(connection, MEMBER_POOL, [request])
}

// The waiting member that an instance is, which gives way to other work.
pub(crate) fn get_waiting_member(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Member>> {
    Ok(get_owning_member(connection, instance)?.filter(waits))
}

// How many of a pool's members each worker has.
pub(crate) fn count_by_worker(
    connection: &Connection,
    pool: PoolId,
) -> Result<BTreeMap<NodeId, usize>> {
    let mut counts = BTreeMap::new();
    for member in list_members(connection, pool)? {
        if member.state != MemberState::Removed
            && let Some(worker) = get_member_worker(connection, &member)?
        {
            *counts.entry(worker).or_default() += 1;
        }
    }
    Ok(counts)
}

// A pool's members by what they do.
#[derive(Debug, Default)]
pub(crate) struct Supply {
    pub(crate) starting: usize,

    pub(crate) ready: usize,

    pub(crate) claimed: usize,

    pub(crate) retiring: usize,

    // Those that count against the pool's maximum: all but the ones that a
    // worker which is gone for now has yet to stop.
    pub(crate) total: usize,
}

impl Supply {
    pub(crate) fn of(connection: &Connection, live: &[Member]) -> Result<Self> {
        let mut supply = Self::default();
        for member in live {
            match member.state {
                MemberState::Starting => supply.starting += 1,
                MemberState::Ready => supply.ready += 1,
                MemberState::Assigned { .. } => supply.claimed += 1,
                MemberState::Retiring => {
                    if let Some(worker) = get_member_worker(connection, member)?
                        && failure::unavailable(connection, worker)?.is_some()
                    {
                        continue;
                    }

                    supply.retiring += 1;
                }
                MemberState::Removed => continue,
            }

            supply.total += 1;
        }
        Ok(supply)
    }

    pub(crate) fn available(&self) -> usize {
        self.starting + self.ready
    }

    // How many members should wait, those for waiting claims included.
    pub(crate) fn needed(&self, connection: &Connection, record: &Pool) -> Result<usize> {
        Ok(record.spec.target(self.claimed) + awaited(connection, record)?)
    }
}

// Why the pool has no member ready for a claim.
pub(crate) fn obstacle(connection: &Connection, record: &Pool) -> Result<String> {
    if record.state != State::Active {
        return Ok("the pool is paused or being removed".to_owned());
    }

    let live = list_members(connection, record.id)?;
    let supply = Supply::of(connection, &live)?;
    if supply.available() == 0 && supply.total >= usize::from(record.spec.max_total) {
        return Ok(format!(
            "the pool has its maximum of {} members",
            record.spec.max_total
        ));
    }

    if let Some(blocked) = &record.blocked {
        return Ok(blocked.clone());
    }

    for member in live
        .iter()
        .filter(|member| member.state == MemberState::Starting)
    {
        if let Some(intent) = get_intent(connection, member.run_request)?
            && let run::State::Pending {
                blocked: Some(blocked),
                ..
            } = intent.state
        {
            return Ok(blocked.reason);
        }
    }

    Ok(if supply.starting > 0 {
        "its members are still starting".to_owned()
    } else if supply.ready > 0 {
        "the workers of its ready members are offline or draining".to_owned()
    } else {
        "the pool has not started a member yet".to_owned()
    })
}

pub(crate) fn launch_source(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<OwnedLaunch>> {
    let Some(owner) = get_member_pool(connection, request)? else {
        return Ok(None);
    };
    let record = find(connection, owner)?;
    let mut run = record.spec.run();
    run.name = Name::create(format!("pool-{request}"))?;
    let mut spec = record.sandbox;
    spec.name = run.name.clone();
    Ok(Some(OwnedLaunch {
        project: record.project,
        run,
        source: RunSource::Resolved {
            manifest: record.manifest,
            spec: Box::new(spec),
        },
    }))
}

impl ControllerStore {
    pub fn list_pool_members(&self, pool: PoolId) -> Result<Vec<Member>> {
        list_members(&self.connection, pool)
    }

    // Starts the next member that the pool lacks.
    pub fn allocate_pool_member(
        &mut self,
        pool: PoolId,
        now: UnixMillis,
    ) -> Result<Option<Member>> {
        let tx = self.connection.write()?;
        let record = find(&tx, pool)?;
        if record.state != State::Active
            || record.failures >= pool::MAX_REPLENISH_FAILURES
            || record
                .retry_at
                .as_ref()
                .is_some_and(|at| !at.reached_by(now))
        {
            return Ok(None);
        }

        let live = list_members(&tx, pool)?;
        let supply = Supply::of(&tx, &live)?;
        let needed = supply.needed(&tx, &record)?;
        // A member of the new revision starts before an old one goes.
        let replacing = supply.starting == 0 && outdated(&record, &live).next().is_some();
        if supply.total >= usize::from(record.spec.max_total)
            || supply.starting >= pool::MAX_STARTING
            || supply.available() >= needed + usize::from(replacing)
        {
            return Ok(None);
        }

        records::ensure_capacity(&tx, COUNT_LIVE_MEMBERS, [], pool::MAX_LIVE_MEMBERS, || {
            StoreError::quota_exceeded("the cluster holds its maximum of pool members")
        })?;

        let member = Member {
            pool,
            revision: record.revision,
            run_request: RequestId::internal(),
            stop_request: RequestId::internal(),
            remove_request: RequestId::internal(),
            state: MemberState::Starting,
            ready_deadline_at: None,
        };
        records::execute(
            &tx,
            INSERT_MEMBER,
            params![member.run_request, pool, records::encode(&member)?],
        )?;
        tx.commit()?;
        Ok(Some(member))
    }

    // Retires the waiting members that the pool has too many of, that run an
    // older revision, or whose workers drain or went away. A claim can't take one
    // at the same time, since this write reads what it retires.
    pub fn trim_pool(&mut self, pool: PoolId) -> Result<()> {
        let tx = self.connection.write()?;
        let record = find(&tx, pool)?;
        let live = list_members(&tx, pool)?;
        let mut retired = Vec::new();
        let mut kept = Vec::new();
        for member in live.iter().filter(|member| waits(member)) {
            let leaving = match get_member_worker(&tx, member)? {
                Some(worker) => placement::leaving(&tx, worker)?,
                None => false,
            };
            if leaving
                || record.state == State::Removing
                || record.state == State::Paused && member.state == MemberState::Starting
            {
                retired.push(member);
            } else {
                kept.push(member);
            }
        }

        let supply = Supply::of(&tx, &live)?;
        let max_total = usize::from(record.spec.max_total);
        let room = max_total.saturating_sub(supply.claimed);
        let needed = supply.needed(&tx, &record)?.min(room);
        let old = outdated(&record, &live).count();
        let surge = usize::from(old > 0 && supply.starting > 0);
        let mut excess = kept.len().saturating_sub((needed + surge).min(room));
        // Without room for one more, an old member goes before its replacement
        // starts.
        if excess == 0
            && old > 0
            && supply.total >= max_total
            && supply.starting + supply.retiring == 0
            && kept.len() >= needed
        {
            excess = 1;
        }

        // The ones that can serve a claim last go last.
        kept.sort_by_key(|member| {
            (
                member.revision == record.revision,
                member.state == MemberState::Ready,
            )
        });
        retired.extend(kept.into_iter().take(excess));
        if retired.is_empty() {
            return Ok(());
        }

        for member in retired {
            retire(&tx, member)?;
        }
        tx.commit()
    }

    pub fn begin_pool_member(&mut self, member: &Member, now: UnixMillis) -> Result<()> {
        let OwnedLaunch { run, source, .. } = launch_source(&self.connection, member.run_request)?
            .ok_or_else(|| StoreError::missing(Resource::Run, member.run_request.to_string()))?;
        self.begin_run(member.run_request, run, source, now)?;
        Ok(())
    }

    pub fn observe_pool_member(&mut self, old: &Member, state: MemberState) -> Result<()> {
        let mut next = old.clone();
        next.state = state;
        let tx = self.connection.write()?;
        compare_member(&tx, old, &next)?;
        tx.commit()
    }

    pub fn pool_readiness_deadline(
        &mut self,
        old: &Member,
        deadline: UnixMillis,
    ) -> Result<Member> {
        let mut next = old.clone();
        if next.ready_deadline_at.is_none() {
            next.ready_deadline_at = Some(deadline_at);
        }

        let tx = self.connection.write()?;
        compare_member(&tx, old, &next)?;
        tx.commit()?;
        Ok(next)
    }
}
