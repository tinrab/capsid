use cell_model::{
    DesiredState, Instance, NodeId, ObservedState, RequestId, WorkloadId, time::UnixMillis,
};
use rusqlite::{Connection, OptionalExtension, params};
use cell_model::{
    job::State,
    workload::{Lifecycle, Placement, UpdatePhase, Workload},
};

use super::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records,
};
use crate::{
    drain::{self, Blocker, Mode, Phase, Policy},
    reason,
};

struct Drain {
    node: NodeId,
    request: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Mutation {
    Drain { node: NodeId, timeout_seconds: u32 },
    Resume { node: NodeId },
}

const PUT_POLICY: &str = "
    INSERT INTO node_policies (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

const LAUNCH_OWNER: &str = "
    SELECT l.workload, l.request FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE i.id = ?1";

pub(crate) fn policy(connection: &Connection, node: NodeId) -> Result<Option<Policy>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM node_policies WHERE node = ?1",
        [node],
    )
}

pub(crate) fn draining(
    connection: &Connection,
    node: NodeId,
) -> Result<Option<drain::Migration>, StoreError> {
    Ok(policy(connection, node)?
        .filter(|p| matches!(p.mode, Mode::Draining { .. }))
        .map(|p| drain::Migration {
            node,
            request_id: p.request_id,
        }))
}

pub(crate) fn admit(connection: &Connection, node: NodeId) -> Result<(), StoreError> {
    if draining(connection, node)?.is_some() {
        return Err(StoreError::Busy(
            "worker is draining; resume scheduling before assigning new execution or storage",
        ));
    }
    Ok(())
}

impl ControllerStore {
    fn put_node_policy(
        &mut self,
        node: NodeId,
        request: RequestId,
        input: Mutation,
        now: UnixMillis,
    ) -> Result<drain::Inspection, StoreError> {
        let tx = self.connection.write()?;
        if let Some(previous) = receipts::get::<Mutation>(&tx, RequestKind::NodePolicy, request)? {
            if previous != input {
                return Err(StoreError::Conflict(
                    "node policy request ID was used with different input".into(),
                ));
            }
        } else {
            let mode = match &input {
                Mutation::Drain {
                    timeout_seconds, ..
                } => {
                    if !(1..=86400).contains(timeout_seconds) {
                        return Err(StoreError::Conflict(
                            "drain timeout must be 1..86400 seconds".into(),
                        ));
                    }
                    Mode::Draining {
                        deadline_ms: now.after(u64::from(*timeout_seconds) * 1000).as_ms(),
                    }
                }
                Mutation::Resume { .. } => Mode::Enabled,
            };
            let value = Policy {
                node,
                request_id: request,
                mode,
            };
            tx.execute(PUT_POLICY, params![node, records::encode(&value)?])?;
            receipts::insert(&tx, RequestKind::NodePolicy, request, &input)?;
        }

        tx.commit()?;
        let mut status = self.node_drain(node, now)?;
        status.submission = Some(request);
        Ok(status)
    }

    pub(crate) fn drain_node(
        &mut self,
        node: NodeId,
        request: drain::DrainRequest,
        now: UnixMillis,
    ) -> Result<drain::Inspection, StoreError> {
        self.put_node_policy(
            node,
            request.request_id,
            Mutation::Drain {
                node,
                timeout_seconds: request.timeout_seconds,
            },
            now,
        )
    }

    pub(crate) fn resume_node(
        &mut self,
        node: NodeId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<drain::Inspection, StoreError> {
        self.put_node_policy(node, request, Mutation::Resume { node }, now)
    }

    pub(crate) fn list_node_policies(&self) -> Result<Vec<Policy>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM node_policies ORDER BY node",
            [],
        )
    }

    pub(crate) fn node_drain(
        &self,
        node: NodeId,
        now: UnixMillis,
    ) -> Result<drain::Inspection, StoreError> {
        let policy = policy(&self.connection, node)?;
        let Some(Policy {
            mode: Mode::Draining { deadline_ms },
            request_id,
            ..
        }) = &policy
        else {
            return Ok(drain::Inspection {
                node,
                policy,
                submission: None,
                phase: Phase::Enabled,
                blockers: Vec::new(),
            });
        };
        let drain = Drain {
            node,
            request: *request_id,
        };
        let blockers = self.drain_blockers(&drain)?;
        let phase = if blockers.is_empty() {
            Phase::Drained
        } else if now.reached(*deadline_ms) {
            Phase::DeadlineExceeded
        } else if blockers.iter().any(Blocker::requires_operator) {
            Phase::Blocked
        } else {
            Phase::Draining
        };
        Ok(drain::Inspection {
            node,
            policy,
            submission: None,
            phase,
            blockers,
        })
    }

    fn drain_blockers(&self, drain: &Drain) -> Result<Vec<Blocker>, StoreError> {
        let mut blockers = Vec::new();
        for instance in self
            .list_instances()?
            .into_iter()
            .filter(|i| i.worker == Some(drain.node) && i.observed != ObservedState::Removed)
        {
            blockers.push(self.instance_blocker(drain, &instance)?);
        }

        for volume in self
            .list_volumes()?
            .into_iter()
            .filter(|v| v.worker == Some(drain.node))
        {
            blockers.push(Blocker::Volume { volume: volume.id });
        }

        for run in self
            .list_pending_runs()?
            .into_iter()
            .filter(|r| r.worker == Some(drain.node))
        {
            blockers.push(Blocker::PendingRun {
                request: run.request_id,
            });
        }
        Ok(blockers)
    }

    fn instance_blocker(&self, drain: &Drain, instance: &Instance) -> Result<Blocker, StoreError> {
        if instance.desired == DesiredState::Absent {
            return Ok(Blocker::RemovingInstance {
                instance: instance.id,
            });
        }

        let owner: Option<(WorkloadId, RequestId)> = self
            .connection
            .query_row(LAUNCH_OWNER, [instance.id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        let Some((id, launch)) = owner else {
            return Ok(Blocker::DirectInstance {
                instance: instance.id,
            });
        };
        let workload = self.find_workload(id)?;
        if let Some(job) = workload.job {
            let run = self.find_job_run(&workload.id.to_string(), job)?;
            return Ok(Blocker::Job {
                instance: instance.id,
                active: !matches!(run.state, State::Unknown { .. } | State::Finished { .. }),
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
    ) -> Result<Blocker, StoreError> {
        let revision = self.find_workload_revision(workload.revision)?;
        let mut progressing = workload.state == Lifecycle::Active
            && matches!(revision.spec.placement, Placement::Cluster { .. })
            && !revision.spec.launch.has_exclusive_storage()
            && (workload.managed_publications() || revision.spec.launch.published_ports.is_empty())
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
                .any(|(request, ..)| *request == launch)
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
                let same_drain = rollout
                    .migration
                    .as_ref()
                    .is_some_and(|m| m.node == drain.node && m.request_id == drain.request);
                if same_drain
                    || rollout.migration.is_none() && replica.revision != workload.revision
                {
                    progressing = false;
                    reason = format!("service replacement failed: {failure}");
                }
            }
        }
        Ok(Blocker::Service {
            workload: workload.id,
            instance: instance.id,
            progressing,
            reason: reason::truncate(&reason),
        })
    }
}

#[cfg(test)]
mod tests;
