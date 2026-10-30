//! Scheduling selections and replay receipts share the accepted controller graph.

use super::{ControllerStore, StoreError};
#[cfg(test)]
mod tests;
use crate::{
    domain::DesiredState,
    domain::{NodeId, ObservedState, RequestId, WorkloadId},
    drain::{self, Blocker, Mode, Phase, Policy},
    job::State,
    workload::UpdatePhase,
    workload::{Lifecycle, Placement},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Mutation {
    Drain { node: NodeId, timeout_seconds: u32 },
    Resume { node: NodeId },
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS node_policies(node TEXT PRIMARY KEY,record TEXT NOT NULL);",
    )?;
    Ok(())
}

pub(crate) fn policy(connection: &Connection, node: NodeId) -> Result<Option<Policy>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM node_policies WHERE node=?1",
            [node.to_string()],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
        .transpose()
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
    fn mutate_node_policy(
        &mut self,
        node: NodeId,
        request: RequestId,
        input: Mutation,
        now: u64,
    ) -> Result<drain::Inspection, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = tx
            .query_row(
                "SELECT record FROM requests WHERE kind='node_policy' AND request=?1",
                [request.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        if let Some(previous) = previous {
            if serde_json::from_str::<Mutation>(&previous)? != input {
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
                        deadline_ms: now.saturating_add(u64::from(*timeout_seconds) * 1000),
                    }
                }
                Mutation::Resume { .. } => Mode::Enabled,
            };
            let value = Policy {
                node,
                request_id: request,
                mode,
            };
            tx.execute(
                "INSERT INTO node_policies VALUES(?1,?2) ON CONFLICT(node) DO UPDATE SET
                record=excluded.record",
                params![node.to_string(), serde_json::to_string(&value)?],
            )?;
            tx.execute(
                "INSERT INTO requests(kind,request,record) VALUES('node_policy',?1,?2)",
                params![request.to_string(), serde_json::to_string(&input)?],
            )?;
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
        now: u64,
    ) -> Result<drain::Inspection, StoreError> {
        self.mutate_node_policy(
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
        now: u64,
    ) -> Result<drain::Inspection, StoreError> {
        self.mutate_node_policy(node, request, Mutation::Resume { node }, now)
    }
    pub(crate) fn node_policies(&self) -> Result<Vec<Policy>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM node_policies ORDER BY node")?;
        statement
            .query_map([], |r| r.get::<_, String>(0))?
            .map(|r| Ok(serde_json::from_str(&r?)?))
            .collect()
    }
    pub(crate) fn node_drain(
        &self,
        node: NodeId,
        now: u64,
    ) -> Result<drain::Inspection, StoreError> {
        let policy = policy(&self.connection, node)?;
        let mut result = drain::Inspection {
            node,
            policy,
            submission: None,
            phase: Phase::Enabled,
            blockers: Vec::new(),
        };
        let Some(Policy {
            mode: Mode::Draining { deadline_ms },
            ..
        }) = &result.policy
        else {
            return Ok(result);
        };
        for instance in self
            .list()?
            .into_iter()
            .filter(|i| i.worker == Some(node) && i.observed != ObservedState::Removed)
        {
            if instance.desired == DesiredState::Absent {
                result.blockers.push(Blocker::RemovingInstance {
                    instance: instance.id,
                });
                continue;
            }
            let owner: Option<(String, String)> = self
                .connection
                .query_row(
                    "SELECT l.workload,l.request FROM workload_launches l JOIN instances i ON
                i.creation_request=l.request WHERE i.id=?1",
                    [instance.id.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let blocker = if let Some((owner, launch)) = owner {
                let launch: RequestId = launch
                    .parse()
                    .map_err(|e| StoreError::Conflict(format!("invalid launch owner: {e}")))?;
                let id: WorkloadId = owner
                    .parse()
                    .map_err(|e| StoreError::Conflict(format!("invalid workload owner: {e}")))?;
                let workload = self.workload(&id.to_string())?;
                if let Some(job) = workload.job {
                    let run = self.job_run(&workload.id.to_string(), job)?;
                    Blocker::Job {
                        instance: instance.id,
                        active: !matches!(
                            run.state,
                            State::Unknown { .. } | State::Finished { .. }
                        ),
                    }
                } else {
                    let revision = self.workload_revision(workload.revision)?;
                    let mut progressing = workload.state == Lifecycle::Active
                        && matches!(revision.spec.placement, Placement::Cluster { .. })
                        && !revision.spec.has_exclusive_storage()
                        && (workload.managed_publications() || revision.spec.publish.is_empty())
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
                        if let Some(rollout) = &replica.rollout
                            && (rollout.previous_instance == instance.id
                                || rollout.selection.run_request == launch)
                        {
                            if !rollout.phase.terminal() {
                                progressing = true;
                                reason = format!("service replacement: {:?}", rollout.phase);
                            } else if let UpdatePhase::Failed { reason: failure } = &rollout.phase {
                                let same_drain = rollout.migration.as_ref().is_some_and(|m| {
                                    m.node == node
                                        && result
                                            .policy
                                            .as_ref()
                                            .is_some_and(|p| p.request_id == m.request_id)
                                });
                                if same_drain
                                    || rollout.migration.is_none()
                                        && replica.revision != workload.revision
                                {
                                    progressing = false;
                                    reason = format!("service replacement failed: {failure}");
                                }
                            }
                        }
                    }
                    Blocker::Service {
                        workload: id,
                        instance: instance.id,
                        progressing,
                        reason: reason.chars().take(1024).collect(),
                    }
                }
            } else {
                Blocker::DirectInstance {
                    instance: instance.id,
                }
            };
            result.blockers.push(blocker);
        }
        for volume in self
            .volumes()?
            .into_iter()
            .filter(|v| v.worker == Some(node))
        {
            result.blockers.push(Blocker::Volume { volume: volume.id });
        }
        for run in self
            .pending_runs()?
            .into_iter()
            .filter(|r| r.worker == Some(node))
        {
            result.blockers.push(Blocker::PendingRun {
                request: run.request_id,
            });
        }
        result.phase = if result.blockers.is_empty() {
            Phase::Drained
        } else if now >= *deadline_ms {
            Phase::DeadlineExceeded
        } else if result.blockers.iter().any(Blocker::requires_operator) {
            Phase::Blocked
        } else {
            Phase::Draining
        };
        Ok(result)
    }
}
