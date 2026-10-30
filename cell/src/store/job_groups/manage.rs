//! Replayable group inspection, cancellation, and retained cleanup ownership.

use super::{
    ControllerStore, Request, StoreError, find, members, receipt, request, save, workloads,
};
use crate::{
    domain::{JobGroupId, OperationKind, RequestId, RunState},
    job::{Outcome, State as JobState},
    job_group::{Group, Inspection, Member, Progress, State},
    restart::Origin,
    store::{jobs, request_in_transaction},
    workload::{Lifecycle, State as ReplicaState},
};
use rusqlite::TransactionBehavior;

fn matches_target(target: &str, accepted: &str, group: JobGroupId) -> bool {
    target == accepted || target == group.to_string()
}

impl ControllerStore {
    /// Inspect current member runs without changing execution or queue state.
    pub fn inspect_job_group(&self, target: &str) -> Result<Inspection, StoreError> {
        let group = find(&self.connection, target)?;
        let mut values = Vec::new();
        for member in members(&self.connection, Some(group.id))? {
            let workload = workloads::find(&self.connection, &member.workload.to_string())?;
            let run = jobs::read(
                &self.connection,
                workload.job.ok_or_else(|| {
                    StoreError::Conflict("group member is not a finite job".into())
                })?,
            )?;
            let replica = workload
                .job_replica()
                .ok_or_else(|| StoreError::Conflict("group member lost its allocation".into()))?;
            let instance = workloads::created(&self.connection, replica.run_request)?;
            let blocked = if matches!(run.state, JobState::Finished { .. }) && member.slot.is_none()
            {
                None
            } else {
                replica.blocked.clone().or_else(|| match &run.state {
                    JobState::Retrying { blocked, .. } => blocked
                        .clone()
                        .or_else(|| Some("waiting for retry backoff or group admission".into())),
                    JobState::Unknown { reason, .. } => Some(reason.clone()),
                    JobState::Preparing { .. } => {
                        Some("waiting for worker admission or preparation".into())
                    }
                    JobState::Pending if member.slot.is_none() => Some(
                        if group.state == State::Active {
                            "waiting for job-group admission"
                        } else {
                            "group cancellation or removal is pending"
                        }
                        .into(),
                    ),
                    JobState::Finished { .. } if member.slot.is_some() => {
                        Some("waiting for application termination proof".into())
                    }
                    _ => None,
                })
            };
            values.push(Member {
                workload: workload.id,
                name: workload.name,
                submission: member.submission,
                queue_order: member.queue_order,
                admitted: member.slot.is_some(),
                run,
                instance: instance.as_ref().map(|instance| instance.id),
                attempt: instance.as_ref().map(|instance| instance.attempt),
                worker: instance.and_then(|instance| instance.worker),
                removed: workload.state == Lifecycle::Removed,
                blocked,
            });
        }
        let occupied = values.iter().filter(|member| member.admitted).count();
        let queued = values
            .iter()
            .filter(|member| {
                !member.admitted
                    && matches!(
                        member.run.state,
                        JobState::Pending | JobState::Retrying { .. }
                    )
            })
            .count();
        let progress = if group.state == State::Removed {
            Progress::Removed
        } else if group.state == State::Cancelled {
            Progress::Cancelled
        } else if values
            .iter()
            .any(|member| matches!(member.run.state, JobState::Unknown { .. }))
        {
            Progress::Unknown
        } else if group.state != State::Active
            || values.is_empty()
            || occupied != 0
            || values
                .iter()
                .any(|member| !matches!(member.run.state, JobState::Finished { .. }))
        {
            Progress::Pending
        } else if values.iter().any(|member| {
            matches!(
                member.run.state,
                JobState::Finished {
                    result: Outcome::Cancelled { .. }
                }
            )
        }) {
            Progress::Cancelled
        } else if values.iter().any(|member| {
            !matches!(
                member.run.state,
                JobState::Finished {
                    result: Outcome::Exited {
                        outcome: cell_protocol::ExitOutcome::Code(0),
                        ..
                    }
                }
            )
        }) {
            Progress::Failed
        } else {
            Progress::Succeeded
        };
        Ok(Inspection {
            group,
            progress,
            occupied,
            queued,
            members: values,
        })
    }

    /// Persist cancellation and every member stop before acknowledging the request.
    pub fn cancel_job_group(&mut self, target: &str, id: RequestId) -> Result<Group, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = request(&tx, id)? {
            return match old {
                Request::Cancel {
                    target: accepted,
                    group,
                } if matches_target(target, &accepted, group) => find(&tx, &group.to_string()),
                _ => Err(StoreError::Conflict(
                    "group request ID already used with different input".into(),
                )),
            };
        }
        let mut group = find(&tx, target)?;
        if matches!(group.state, State::Removing | State::Removed) {
            return Err(StoreError::Conflict(
                "group removal is already in progress".into(),
            ));
        }
        if group.state == State::Active {
            group.state = State::Cancelling;
            save(&tx, &group)?;
        }
        for member in members(&tx, Some(group.id))? {
            let mut workload = workloads::find(&tx, &member.workload.to_string())?;
            let mut run = jobs::read(
                &tx,
                workload.job.ok_or_else(|| {
                    StoreError::Conflict("group member is not a finite job".into())
                })?,
            )?;
            if matches!(run.state, JobState::Finished { .. }) || workload.state != Lifecycle::Active
            {
                continue;
            }
            let replica = workload
                .job_replica()
                .ok_or_else(|| StoreError::Conflict("group member lost its allocation".into()))?;
            if let Some(instance) = workloads::created(&tx, replica.run_request)? {
                run.state = JobState::Stopping {
                    attempt: instance.attempt,
                    stop: member.cancel,
                    timed_out: false,
                };
                request_in_transaction(
                    &tx,
                    instance.id,
                    member.cancel,
                    OperationKind::Stop,
                    Origin::Job { previous: None },
                )?;
            } else {
                if let Some(mut intent) = super::super::find_intent(&tx, replica.run_request)?
                    && matches!(intent.state, RunState::Pending { .. })
                {
                    intent.state = RunState::Cancelled;
                    super::super::save_intent(&tx, &intent)?;
                }
                for replica in &mut workload.replicas {
                    replica.state = ReplicaState::Failed {
                        reason: "group cancelled before application creation".into(),
                    };
                }
                workloads::save(&tx, &workload)?;
                run.state = JobState::Finished {
                    result: Outcome::Cancelled { attempt: None },
                };
            }
            jobs::save(&tx, &run)?;
        }
        receipt(
            &tx,
            id,
            &Request::Cancel {
                target: target.into(),
                group: group.id,
            },
        )?;
        tx.commit()?;
        Ok(group)
    }

    /// Accept cleanup only after admitted and queued execution has ended.
    pub fn remove_job_group(&mut self, target: &str, id: RequestId) -> Result<Group, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = request(&tx, id)? {
            return match old {
                Request::Remove {
                    target: accepted,
                    group,
                } if matches_target(target, &accepted, group) => find(&tx, &group.to_string()),
                _ => Err(StoreError::Conflict(
                    "group request ID already used with different input".into(),
                )),
            };
        }
        let mut group = find(&tx, target)?;
        for member in members(&tx, Some(group.id))? {
            let workload = workloads::find(&tx, &member.workload.to_string())?;
            let run = jobs::read(
                &tx,
                workload.job.ok_or_else(|| {
                    StoreError::Conflict("group member is not a finite job".into())
                })?,
            )?;
            if member.slot.is_some()
                || workload.state != Lifecycle::Removed
                    && !matches!(
                        run.state,
                        JobState::Finished { .. } | JobState::Unknown { .. }
                    )
            {
                return Err(StoreError::Conflict("group still owns queued, active, or uncertain execution; cancel and wait for termination before removal".into()));
            }
        }
        if group.state != State::Removed {
            group.state = State::Removing;
            save(&tx, &group)?;
        }
        receipt(
            &tx,
            id,
            &Request::Remove {
                target: target.into(),
                group: group.id,
            },
        )?;
        tx.commit()?;
        Ok(group)
    }
}
