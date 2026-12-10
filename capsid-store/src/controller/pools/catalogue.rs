use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    InstanceSpec, ObservedState, PoolId, Validate,
    pool::{self, Change, ClaimState, Inspection, MemberInspection, MemberState, Pool, State},
    project::Limit,
    run::{self, RunStage},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::params;

use crate::{
    controller::{
        ControllerStore, datasets, events,
        instances::{INSTANCE_BY_CREATION, get_intent},
        pools::{Receipt, budget, claims, find, members, previous, update_pool},
        projects::{policy, quota},
    },
    conversion::to_u32,
    named,
    receipts::{self, RequestKind},
    scope::in_scope,
};

const LIST_POOLS: &str = concat!(
    "
    SELECT record FROM sandbox_pools
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY rowid"
);

const NAMED_POOL: &str = "SELECT record FROM sandbox_pools WHERE name = ?1 AND project = ?2";

const INSERT_POOL: &str = "
    INSERT INTO sandbox_pools (id, name, record, project)
    VALUES (?1, ?2, ?3, json_extract(?3, '$.project'))";

fn deploy_input(request: &pool::DeployRequest) -> Result<String> {
    records::encode(&(&request.spec, request.recreate))
}

impl ControllerStore {
    pub fn list_pools(&self) -> Result<Vec<Pool>> {
        records::list(&self.connection, LIST_POOLS, [self.scope.glob()])
    }

    pub fn find_pool(&self, target: impl Into<Target<PoolId>>) -> Result<Pool> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn replay_deploy_pool(&self, request: &pool::DeployRequest) -> Result<Option<Pool>> {
        previous(
            &self.connection,
            self.scope,
            request.request_id,
            &deploy_input(request)?,
        )
    }

    // Creates the pool, or changes the one with its name. Members that wait are
    // replaced when the change concerns what they run.
    pub fn deploy_pool(
        &mut self,
        request: &pool::DeployRequest,
        manifest: ContentDigest,
        mut sandbox: InstanceSpec,
    ) -> Result<Pool> {
        request.spec.validate()?;
        let project = self.project();
        let input = deploy_input(request)?;
        let tx = self.connection.write()?;
        if let Some(record) = previous(&tx, self.scope, request.request_id, &input)? {
            return Ok(record);
        }

        budget(&tx, project)?;
        policy::check(&tx, self.home, project, &sandbox)?;
        datasets::pin(&tx, project, &mut sandbox.datasets)?;
        let spec = request.spec.clone();
        let existing: Option<Pool> = records::get(&tx, NAMED_POOL, params![&spec.name, project])?;
        let record = if let Some(mut record) = existing {
            if matches!(record.state, State::Removing | State::Removed) {
                return Err(StoreError::conflict(
                    "a pool of this name is still being removed",
                ));
            }

            if record.manifest != manifest || record.sandbox != sandbox || request.recreate {
                record.revision = record
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| StoreError::conflict("the pool was deployed too often"))?;
                record.manifest = manifest;
                record.sandbox = sandbox;
            }

            record.spec = spec;
            record.failures = 0;
            record.retry_at = None;
            record.blocked = None;
            update_pool(&tx, &record)?;
            if request.recreate {
                for member in members::members(&tx, record.id)? {
                    if matches!(member.state, MemberState::Starting | MemberState::Ready) {
                        members::retire(&tx, &member)?;
                    }
                }
            }
            record
        } else {
            quota::admit_record(&tx, self.home, project, Limit::Pools)?;
            let record = Pool {
                created_by: self.actor.clone(),
                id: PoolId::new(),
                project,
                request_id: request.request_id,
                spec,
                manifest,
                sandbox,
                revision: 1,
                state: State::Active,
                force: false,
                failures: 0,
                retry_at: None,
                blocked: None,
            };
            records::execute(
                &tx,
                INSERT_POOL,
                params![record.id, record.spec.name, records::encode(&record)?],
            )?;
            events::record(&tx, None, &record, UnixMillis::now())?;
            record
        };

        let receipt = Receipt {
            pool: record.id,
            input,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Pool,
            request.request_id,
            &receipt,
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn put_pool(
        &mut self,
        target: impl Into<Target<PoolId>>,
        request: pool::ChangeRequest,
    ) -> Result<Pool> {
        let target = target.into();
        let input = records::encode(&(target.to_string(), &request.change))?;
        let tx = self.connection.write()?;
        if let Some(record) = previous(&tx, self.scope, request.request_id, &input)? {
            return Ok(record);
        }

        let mut record: Pool = named::find_named(&tx, self.scope, &target)?;
        budget(&tx, record.project)?;
        if matches!(record.state, State::Removing | State::Removed)
            && !matches!(request.change, Change::Remove { .. })
        {
            return Err(StoreError::conflict("pool removal already fences changes"));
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
                record.spec.ready_max = record
                    .spec
                    .ready_max
                    .map(|most| most.min(max_total).max(ready));
                record.spec.validate()?;
            }
            Change::Remove { force } => {
                if record.state != State::Removed {
                    record.state = State::Removing;
                }

                record.force |= force;
            }
        }

        update_pool(&tx, &record)?;
        let receipt = Receipt {
            pool: record.id,
            input,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Pool,
            request.request_id,
            &receipt,
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn inspect_pool(&self, target: impl Into<Target<PoolId>>) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let record: Pool = named::find_named(&tx, self.scope, target)?;
        let members = members::members(&tx, record.id)?
            .into_iter()
            .filter(|member| member.state != MemberState::Removed)
            .map(|member| {
                Ok(MemberInspection {
                    instance: records::get(&tx, INSTANCE_BY_CREATION, [member.run_request])?,
                    run: get_intent(&tx, member.run_request)?,
                    member,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let claims: Vec<_> = claims::list(&tx, record.id)?
            .into_iter()
            .filter(|claim| !matches!(claim.state, ClaimState::Ended { .. }))
            .collect();
        let mut counts = pool::Counts::default();
        let mut workers: BTreeMap<_, pool::WorkerMembers> = BTreeMap::new();
        for entry in &members {
            counts.total += 1;
            let mut elsewhere = pool::WorkerMembers::default();
            let worker = match &entry.instance {
                Some(instance) => workers.entry(instance.worker).or_default(),
                None => &mut elsewhere,
            };
            let (pool, worker) = match entry.member.state {
                MemberState::Starting => (&mut counts.starting, &mut worker.starting),
                MemberState::Ready => (&mut counts.ready, &mut worker.ready),
                MemberState::Assigned { .. } => (&mut counts.leased, &mut worker.leased),
                MemberState::Retiring => (&mut counts.retiring, &mut worker.retiring),
                MemberState::Removed => continue,
            };
            *pool += 1;
            *worker += 1;

            counts.uncertain += u32::from(entry.instance.as_ref().is_some_and(|instance| {
                matches!(instance.observed, ObservedState::Unknown { .. })
            }));
            counts.capacity_waits += u32::from(entry.run.as_ref().is_some_and(|intent| {
                matches!(
                    intent.state,
                    run::State::Pending {
                        stage: RunStage::Capacity,
                        ..
                    }
                )
            }));
        }

        let waiters = claims
            .iter()
            .filter(|claim| claim.state == ClaimState::Waiting)
            .count();
        counts.waiters = to_u32(waiters, "pool waiters")?;
        let live: Vec<_> = members.iter().map(|entry| entry.member.clone()).collect();
        let needed = members::Supply::of(&tx, &live)?.needed(&tx, &record)?;
        let target = to_u32(needed, "pool target")?;
        let obstacle = (record.state == State::Active && counts.ready < target)
            .then(|| members::obstacle(&tx, &record))
            .transpose()?;
        Ok(Inspection {
            target,
            obstacle,
            workers,
            over_limit: counts.total > u32::from(record.spec.max_total),
            counts,
            pool: record,
            members,
            claims,
        })
    }

    pub fn observe_pool(&mut self, old: &Pool, next: &Pool) -> Result<()> {
        let tx = self.connection.write()?;
        if records::encode(&find(&tx, old.id)?)? != records::encode(old)? {
            return Err(StoreError::conflict("pool observation was superseded"));
        }

        update_pool(&tx, next)?;
        tx.commit()?;
        Ok(())
    }
}
