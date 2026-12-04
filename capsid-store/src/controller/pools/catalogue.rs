use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    InstanceSpec, ObservedState, PoolId, RequestId, TemplateId, Valid, Validate,
    pool::{self, Change, ClaimState, Inspection, MemberInspection, MemberState, Pool, State},
    run::{self, RunSource, RunStage},
};
use capsid_protocol::ContentDigest;
use rusqlite::params;

use crate::{
    controller::{
        ControllerStore,
        instances::{INSTANCE_BY_CREATION, get_intent},
        pools::{Receipt, budget, claims, find_by_id, members, previous, update_pool},
        projects::policy,
        templates,
    },
    named,
    receipts::{self, RequestKind},
};

const LIST: &str =
    "SELECT record FROM sandbox_pools WHERE ?1 IS NULL OR project = ?1 ORDER BY rowid";

const POOLS: &str = "SELECT COUNT(*) FROM sandbox_pools";

const NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM sandbox_pools WHERE name = ?1 AND project = ?2)";

const INSERT: &str = "
    INSERT INTO sandbox_pools (id, name, template, record, project)
    VALUES (?1, ?2, ?3, ?4, json_extract(?4, '$.project'))";

impl ControllerStore {
    pub fn list_pools(&self) -> Result<Vec<Pool>> {
        records::list(&self.connection, LIST, [self.scope])
    }

    pub fn find_pool(&self, target: impl Into<Target<PoolId>>) -> Result<Pool> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn replay_create_pool(&self, request: &pool::CreateRequest) -> Result<Option<Pool>> {
        previous(
            &self.connection,
            self.scope,
            request.request_id,
            &records::encode(&request.spec)?,
        )
    }

    pub fn create_pool(
        &mut self,
        request: RequestId,
        spec: Valid<pool::Spec>,
        template: TemplateId,
        manifest: ContentDigest,
        sandbox: InstanceSpec,
    ) -> Result<Pool> {
        let project = self.project();
        let spec = spec.into_inner();
        let input = records::encode(&spec)?;
        let tx = self.connection.write()?;
        if let Some(record) = previous(&tx, self.scope, request, &input)? {
            return Ok(record);
        }

        budget(&tx)?;
        records::ensure_capacity(
            &tx,
            POOLS,
            [],
            u64::from(pool::MAX_POOLS),
            StoreError::quota_exceeded("pool catalogue is full"),
        )?;

        let source = RunSource::Template {
            template,
            manifest: manifest.clone(),
            spec: Box::new(sandbox.clone()),
        };
        templates::admit_source(&tx, &source)?;
        policy::check(&tx, project, &sandbox)?;
        if records::exists(&tx, NAME_TAKEN, params![&spec.name, project])? {
            return Err(StoreError::conflict("pool name is already owned"));
        }

        let record = Pool {
            created_by: self.actor.clone(),
            id: PoolId::new(),
            project,
            request_id: request,
            spec,
            template,
            manifest,
            sandbox,
            state: State::Active,
            force: false,
            failures: 0,
            retry_at: None,
            blocked: None,
        };
        tx.prepare_cached(INSERT)?.execute(params![
            record.id,
            record.spec.name,
            record.template,
            records::encode(&record)?
        ])?;
        let receipt = Receipt {
            pool: record.id,
            input,
        };
        receipts::insert(&tx, self.scope, RequestKind::Pool, request, &receipt)?;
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

        budget(&tx)?;
        let mut record: Pool = named::find_named(&tx, self.scope, &target)?;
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
            counts.capacity_waits += u32::from(entry.run.as_ref().is_some_and(|intent| {
                matches!(
                    intent.state,
                    run::State::Pending {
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
        .map_err(|_| StoreError::conflict("pool waiter count exceeds supported bounds"))?;
        Ok(Inspection {
            over_limit: counts.total > u32::from(record.spec.max_total),
            counts,
            pool: record,
            members,
            claims,
        })
    }

    pub fn observe_pool(&mut self, old: &Pool, next: &Pool) -> Result<()> {
        let tx = self.connection.write()?;
        if records::encode(&find_by_id(&tx, old.id)?)? != records::encode(old)? {
            return Err(StoreError::conflict("pool observation was superseded"));
        }

        update_pool(&tx, next)?;
        tx.commit()?;
        Ok(())
    }
}
