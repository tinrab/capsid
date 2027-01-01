use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, LedgerId, NodeId, ObservedState, RequestId, Valid, WorkloadId,
    drain::{self, Blocker, DrainRequest, Mode, Policy},
    function::RunnerState,
    job::State,
    ledger::Shard,
    pool::MemberState,
    time::UnixMillis,
    volume::Volume,
    workload::{HANDOVER_REASON, HandoverStage, Lifecycle, Migration, UpdatePhase, Workload},
};
use capsid_protocol::reason;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        buckets::holders,
        dispatch::departures,
        failure::{self, LIST_INSTANCES_ON_WORKER, LIST_VOLUMES_ON_WORKER},
        functions, jobs, ledgers, pools, relocations,
        volumes::references::movable,
        workloads::{self, budget},
    },
    receipts::{self, RequestKind},
};

const NODE_POLICY_BY_NODE: &str = "SELECT record FROM node_policies WHERE node = ?1";

const LIST_NODE_POLICIES: &str = "SELECT record FROM node_policies ORDER BY node";

const PUT_POLICY: &str = "
    INSERT INTO node_policies (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

const LAUNCH_BY_INSTANCE: &str = "
    SELECT l.workload, l.request FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE i.id = ?1";

struct Drain {
    node: NodeId,

    request: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Mutation {
    Drain { node: NodeId, timeout_ms: u64 },
    Resume { node: NodeId },
}

pub(crate) fn get_policy(connection: &Connection, node: NodeId) -> Result<Option<Policy>> {
    records::get(connection, NODE_POLICY_BY_NODE, [node])
}

pub(crate) fn draining(connection: &Connection, node: NodeId) -> Result<Option<Migration>> {
    Ok(get_policy(connection, node)?
        .filter(|policy| matches!(policy.mode, Mode::Draining { .. }))
        .map(|policy| Migration {
            node,
            request_id: policy.request_id,
        }))
}

pub(crate) fn admit(connection: &Connection, node: NodeId) -> Result<()> {
    if draining(connection, node)?.is_some() {
        return Err(StoreError::busy(
            "worker is draining; resume scheduling before assigning new execution or storage",
        ));
    }
    Ok(())
}

fn put_policy(connection: &Connection, policy: &Policy) -> Result<()> {
    records::execute(
        connection,
        PUT_POLICY,
        params![policy.node, records::encode(policy)?],
    )?;
    Ok(())
}

impl ControllerStore {
    fn put_node_policy(
        &mut self,
        node: NodeId,
        request: RequestId,
        input: Mutation,
        now: UnixMillis,
    ) -> Result<drain::Inspection> {
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::NodePolicy,
            request,
            |previous: Mutation| (previous == input).then_some(()),
        )?;
        if replayed.is_none() {
            let mode = match &input {
                Mutation::Drain { timeout_ms, .. } => Mode::Draining {
                    deadline_at: now.after(*timeout_ms),
                },
                Mutation::Resume { .. } => Mode::Enabled,
            };
            put_policy(
                &tx,
                &Policy {
                    node,
                    request_id: request,
                    mode,
                },
            )?;
            receipts::insert(
                &tx,
                self.scope,
                RequestKind::NodePolicy,
                request,
                &input,
                now,
            )?;
        }

        tx.commit()?;
        let mut status = self.inspect_node_drain(node, now)?;
        status.submission = Some(request);
        Ok(status)
    }

    pub fn drain_node(
        &mut self,
        node: NodeId,
        request: Valid<DrainRequest>,
        now: UnixMillis,
    ) -> Result<drain::Inspection> {
        let request = request.into_inner();
        self.put_node_policy(
            node,
            request.request_id,
            Mutation::Drain {
                node,
                timeout_ms: request.timeout_ms,
            },
            now,
        )
    }

    pub fn resume_node(
        &mut self,
        node: NodeId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<drain::Inspection> {
        self.put_node_policy(node, request, Mutation::Resume { node }, now)
    }

    // The volumes that draining workers still have to move.
    pub fn drain_volume_moves(&self) -> Result<Vec<Volume>> {
        let tx = self.connection.snapshot()?;
        let mut moves = Vec::new();
        for policy in records::list::<Policy>(&tx, LIST_NODE_POLICIES, [])? {
            if !matches!(policy.mode, Mode::Draining { .. }) {
                continue;
            }

            for volume in records::list::<Volume>(&tx, LIST_VOLUMES_ON_WORKER, [policy.node])? {
                if volume.move_error.is_none() && movable(&tx, &volume, None)? {
                    moves.push(volume);
                }
            }
        }
        Ok(moves)
    }

    pub fn list_node_policies(&self) -> Result<Vec<Policy>> {
        records::list(&self.connection, LIST_NODE_POLICIES, [])
    }

    pub fn inspect_node_drain(&self, node: NodeId, now: UnixMillis) -> Result<drain::Inspection> {
        // The blockers read through the store, on the same connection.
        let tx = self.connection.snapshot()?;
        let policy = get_policy(&tx, node)?;
        let blockers = match &policy {
            Some(Policy {
                mode: Mode::Draining { .. },
                request_id,
                ..
            }) => self.drain_blockers(&Drain {
                node,
                request: *request_id,
            })?,
            _ => Vec::new(),
        };
        Ok(drain::Inspection::create(node, policy, blockers, now))
    }

    fn drain_blockers(&self, drain: &Drain) -> Result<Vec<Blocker>> {
        // A lost worker holds nothing that waiting would bring back.
        if failure::lost(&self.connection, drain.node)? {
            return Ok(Vec::new());
        }

        let mut blockers = Vec::new();
        let instances: Vec<Instance> =
            records::list(&self.connection, LIST_INSTANCES_ON_WORKER, [drain.node])?;
        for instance in instances
            .into_iter()
            .filter(|instance| instance.observed != ObservedState::Removed)
        {
            let owner = workloads::get_owner(&self.connection, instance.id)?;
            // A system replica runs until its worker stops, as it is meant to
            // run on every worker.
            if owner.as_ref().is_some_and(|workload| workload.system) {
                continue;
            }

            // The next run of a job that is done goes to another worker.
            if let Some(job) = owner.and_then(|workload| workload.job)
                && jobs::movable(&instance)
                && matches!(
                    jobs::find(&self.connection, job)?.state,
                    State::Finished { .. }
                )
            {
                continue;
            }

            blockers.push(self.instance_blocker(drain, &instance)?);
        }

        // What a sandbox left here stays until it has landed elsewhere.
        for instance in departures::departed(&self.connection, drain.node)? {
            blockers.push(Blocker::Moving { instance });
        }

        // A volume that is moving away has no name, but stays until removed.
        let volumes: Vec<Volume> =
            records::list(&self.connection, LIST_VOLUMES_ON_WORKER, [drain.node])?;
        for volume in volumes {
            if volume.moving.is_some()
                || volume.spare
                || volume.move_error.is_none() && movable(&self.connection, &volume, None)?
            {
                blockers.push(Blocker::MovingVolume { volume: volume.id });
            } else {
                blockers.push(Blocker::Volume { volume: volume.id });
            }
        }

        for run in self
            .list_pending_runs()?
            .into_iter()
            .filter(|run| run.run.launch.placement.node == Some(drain.node))
        {
            blockers.push(Blocker::PendingRun {
                request_id: run.request_id,
            });
        }

        // A drain waits until the worker keeps no ledger's entries, which the
        // ledger pass moves off draining workers.
        let mut kept: BTreeMap<LedgerId, Vec<Shard>> = BTreeMap::new();
        for shard in ledgers::active_shards(&self.connection)? {
            if shard.keeps(drain.node) {
                kept.entry(shard.ledger).or_default().push(shard);
            }
        }

        for (ledger, shards) in kept {
            let waiting = shards.iter().find_map(|shard| shard.waiting.clone());
            blockers.push(Blocker::Ledger {
                ledger,
                name: shards[0].name.clone(),
                shards: shards.len(),
                reason: waiting.unwrap_or_else(|| "its entries move to another worker".to_owned()),
            });
        }

        // The leader's pass over the blobs of buckets copies them to others.
        let (blobs, bytes, movable) = holders::left_on(&self.connection, drain.node)?;
        if blobs > 0 {
            blockers.push(Blocker::Objects {
                blobs,
                bytes,
                alone: !movable,
            });
        }
        Ok(blockers)
    }

    fn instance_blocker(&self, drain: &Drain, instance: &Instance) -> Result<Blocker> {
        if instance.desired == DesiredState::Absent {
            return Ok(Blocker::RemovingInstance {
                instance: instance.id,
            });
        }

        if let Some(member) = pools::get_owning_member(&self.connection, instance.id)? {
            return Ok(match member.state {
                MemberState::Assigned { .. } => Blocker::Lease {
                    instance: instance.id,
                },
                _ => Blocker::RemovingInstance {
                    instance: instance.id,
                },
            });
        }

        if let Some(runner) = functions::owning_runner(&self.connection, instance.id)? {
            return Ok(match runner.state {
                RunnerState::Busy => Blocker::Call {
                    instance: instance.id,
                },
                _ => Blocker::RemovingInstance {
                    instance: instance.id,
                },
            });
        }

        let owner: Option<(WorkloadId, RequestId)> =
            records::row(&self.connection, LAUNCH_BY_INSTANCE, [instance.id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        let Some((id, launch)) = owner else {
            if relocations::drain_pending(&self.connection, instance, drain.request)? {
                return Ok(Blocker::Moving {
                    instance: instance.id,
                });
            }

            if instance.spec.placement.node == Some(instance.worker) {
                return Ok(Blocker::Pinned {
                    instance: instance.id,
                });
            }

            if instance.asleep() {
                return Ok(Blocker::Asleep {
                    instance: instance.id,
                });
            }

            return Ok(Blocker::DirectInstance {
                instance: instance.id,
            });
        };
        let workload = self.find_workload(id)?;
        if let Some(job) = workload.job {
            let run = jobs::find(&self.connection, job)?;
            return Ok(Blocker::Job {
                instance: instance.id,
                active: !matches!(run.state, State::Unknown { .. } | State::Finished { .. }),
            });
        }

        // A service replica with volumes moves as a sandbox does, once its
        // workload's disruption budget allows.
        if relocations::drain_pending(&self.connection, instance, drain.request)? {
            if relocations::moving(&self.connection, instance.id)?.is_none()
                && let Some(allowance) = budget::held(&self.connection, &workload, instance)?
            {
                return Ok(Blocker::Budget {
                    workload: workload.id,
                    instance: instance.id,
                    reason: allowance.reason(),
                });
            }

            return Ok(Blocker::Moving {
                instance: instance.id,
            });
        }

        if instance.asleep() {
            return Ok(Blocker::Asleep {
                instance: instance.id,
            });
        }
        self.service_blocker(drain, instance, &workload, launch)
    }

    fn service_blocker(
        &self,
        drain: &Drain,
        instance: &Instance,
        workload: &Workload,
        launch: RequestId,
    ) -> Result<Blocker> {
        let revision = self.find_workload_revision(workload.revision)?;
        let mut progressing = workload.state == Lifecycle::Active
            && !revision.spec.launch.has_exclusive_storage()
            && !instance.spec.has_exclusive_storage()
            && instance.desired == DesiredState::Running;
        let mut reason = if progressing {
            "waiting for service replacement".to_owned()
        } else {
            "retained service requires operator action".to_owned()
        };
        for replica in &workload.replicas {
            if replica
                .retirement_launches()
                .iter()
                .any(|retiring| retiring.run == launch)
            {
                progressing = true;
                reason = "waiting for service retirement".into();
            }

            let Some(rollout) = &replica.rollout else {
                continue;
            };
            if rollout.previous_instance != instance.id && rollout.selection.run_request != launch {
                continue;
            }

            if !rollout.phase.terminal() {
                progressing = true;
                reason = format!("service replacement: {:?}", rollout.phase);
            } else if let UpdatePhase::Failed { reason: failure } = &rollout.phase {
                let same_drain = rollout.migration.as_ref().is_some_and(|migration| {
                    migration.node == drain.node && migration.request_id == drain.request
                });
                if same_drain
                    || rollout.migration.is_none() && replica.revision != workload.revision
                {
                    progressing = false;
                    reason = format!("service replacement failed: {failure}");
                }
            }
        }

        let waits = instance.handover.and_then(|handover| match handover.stage {
            HandoverStage::Shards => Some(("others to take its shards", handover.deadline_at)),
            HandoverStage::Told => Some(("the replica to answer", handover.deadline_at)),
            HandoverStage::Answered => None,
        });
        if let Some((what, deadline_at)) = waits {
            reason = format!(
                "{HANDOVER_REASON}: waiting for {what} until {}",
                deadline_at.timestamp()
            );
        }
        Ok(Blocker::Service {
            workload: workload.id,
            instance: instance.id,
            progressing,
            reason: reason::truncate(&reason),
        })
    }
}
