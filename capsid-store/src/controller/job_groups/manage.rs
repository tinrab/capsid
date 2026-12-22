use capsid_database::{Result, StoreError, target::Target};
use capsid_model::{
    JobGroupId, OperationKind, RequestId,
    job::{
        Outcome, Run, State as JobState,
        group::{Group, Inspection, Member, Progress, State},
    },
    placement::Blocked,
    restart::Origin,
    run,
    time::UnixMillis,
    workload::{Lifecycle, Replica, State as ReplicaState},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore,
        instances::{get_intent, request_in_transaction, update_intent},
        job_groups::{Membership, Request, find, insert_receipt, members, update_group},
        jobs, workloads,
    },
    named,
    receipts::{self, RequestKind},
};

fn blocked_reason(
    group: &Group,
    member: &Membership,
    run: &Run,
    replica: &Replica,
) -> Option<Blocked> {
    if matches!(run.state, JobState::Finished { .. }) && member.slot.is_none() {
        return None;
    }

    if let Some(blocked) = &replica.blocked {
        return Some(blocked.clone());
    }

    let reason = match &run.state {
        JobState::Retrying {
            blocked: Some(blocked),
            ..
        } => return Some(blocked.clone()),
        JobState::Retrying { blocked: None, .. } => "waiting for retry backoff or group admission",
        JobState::Unknown { reason, .. } => reason,
        JobState::Preparing { .. } => "waiting for worker admission or preparation",
        JobState::Pending if member.slot.is_none() => {
            if group.state == State::Active {
                "waiting for job-group admission"
            } else {
                "group cancellation or removal is pending"
            }
        }
        JobState::Finished { .. } if member.slot.is_some() => {
            "waiting for application termination proof"
        }
        _ => return None,
    };
    Some(Blocked::new(reason, None))
}

fn inspect_member(connection: &Connection, group: &Group, member: Membership) -> Result<Member> {
    let workload = workloads::find(connection, member.workload)?;
    let run = jobs::find(
        connection,
        workload
            .job
            .ok_or_else(|| StoreError::conflict("group member is not a finite job"))?,
    )?;
    let replica = workload
        .job_replica()
        .ok_or_else(|| StoreError::conflict("group member lost its allocation"))?;
    let instance = workloads::created(connection, replica.run_request)?;
    let blocked = blocked_reason(group, &member, &run, replica);
    Ok(Member {
        workload: workload.id,
        name: workload.name,
        submission: member.submission,
        queue_order: member.queue_order,
        admitted: member.slot.is_some(),
        run,
        instance: instance.as_ref().map(|instance| instance.id),
        attempt: instance.as_ref().map(|instance| instance.attempt),
        worker: instance.map(|instance| instance.worker),
        removed: workload.state == Lifecycle::Removed,
        blocked,
    })
}

fn progress(group: &Group, members: &[Member], occupied: usize) -> Progress {
    if group.state == State::Removed {
        Progress::Removed
    } else if group.state == State::Cancelled {
        Progress::Cancelled
    } else if members
        .iter()
        .any(|member| matches!(member.run.state, JobState::Unknown { .. }))
    {
        Progress::Unknown
    } else if group.state != State::Active
        || members.is_empty()
        || occupied != 0
        || members
            .iter()
            .any(|member| !matches!(member.run.state, JobState::Finished { .. }))
    {
        Progress::Pending
    } else if members.iter().any(|member| {
        matches!(
            member.run.state,
            JobState::Finished {
                result: Outcome::Cancelled { .. }
            }
        )
    }) {
        Progress::Cancelled
    } else if members.iter().any(|member| {
        !matches!(
            member.run.state,
            JobState::Finished {
                result: Outcome::Exited {
                    outcome: capsid_protocol::ExitOutcome::Code(0),
                    ..
                }
            }
        )
    }) {
        Progress::Failed
    } else {
        Progress::Succeeded
    }
}

impl ControllerStore {
    pub fn inspect_job_group(&self, target: impl Into<Target<JobGroupId>>) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let group = named::find_named::<Group>(&tx, self.scope, target)?;
        let values = members(&tx, Some(group.id))?
            .into_iter()
            .map(|member| inspect_member(&tx, &group, member))
            .collect::<Result<Vec<_>, _>>()?;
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
        Ok(Inspection {
            progress: progress(&group, &values, occupied),
            group,
            occupied,
            queued,
            members: values,
        })
    }

    pub fn cancel_job_group(
        &mut self,
        target: impl Into<Target<JobGroupId>>,
        id: RequestId,
        wall: UnixMillis,
    ) -> Result<Group> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(group) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::JobGroup,
            id,
            |old: Request| match old {
                Request::Cancel {
                    target: accepted,
                    group,
                } if target.matches(&group, &accepted) => Some(group),
                _ => None,
            },
        )? {
            return find(&tx, group);
        }

        let mut group = named::find_named::<Group>(&tx, self.scope, &target)?;
        if matches!(group.state, State::Removing | State::Removed) {
            return Err(StoreError::conflict("group removal is already in progress"));
        }

        if group.state == State::Active {
            group.state = State::Cancelling;
            update_group(&tx, &group, wall)?;
        }

        for member in members(&tx, Some(group.id))? {
            let mut workload = workloads::find(&tx, member.workload)?;
            let mut run = jobs::find(
                &tx,
                workload
                    .job
                    .ok_or_else(|| StoreError::conflict("group member is not a finite job"))?,
            )?;
            if matches!(run.state, JobState::Finished { .. }) || workload.state != Lifecycle::Active
            {
                continue;
            }

            let replica = workload
                .job_replica()
                .ok_or_else(|| StoreError::conflict("group member lost its allocation"))?;
            if let Some(instance) = workloads::created(&tx, replica.run_request)? {
                run.state = JobState::Stopping {
                    attempt: instance.attempt,
                    stop: member.cancel,
                    timed_out: false,
                };
                request_in_transaction(
                    &tx,
                    self.home,
                    instance.id,
                    member.cancel,
                    OperationKind::Stop,
                    Origin::Job { previous: None },
                    wall,
                )?;
            } else {
                if let Some(mut intent) = get_intent(&tx, replica.run_request)?
                    && matches!(intent.state, run::State::Pending { .. })
                {
                    intent.state = run::State::Cancelled;
                    update_intent(&tx, &intent, wall)?;
                }

                for replica in &mut workload.replicas {
                    if replica.failure.is_some() {
                        continue;
                    }

                    replica.state = ReplicaState::Failed {
                        reason: "group cancelled before application creation".into(),
                    };
                }

                workloads::update_workload(&tx, &workload, wall)?;
                run.state = JobState::Finished {
                    result: Outcome::Cancelled { attempt: None },
                };
            }

            jobs::update_run(&tx, &run, wall)?;
        }

        insert_receipt(
            &tx,
            self.scope,
            id,
            &Request::Cancel {
                target: target.to_string(),
                group: group.id,
            },
            wall,
        )?;
        tx.commit()?;
        Ok(group)
    }

    pub fn remove_job_group(
        &mut self,
        target: impl Into<Target<JobGroupId>>,
        id: RequestId,
        now: UnixMillis,
    ) -> Result<Group> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(group) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::JobGroup,
            id,
            |old: Request| match old {
                Request::Remove {
                    target: accepted,
                    group,
                } if target.matches(&group, &accepted) => Some(group),
                _ => None,
            },
        )? {
            return find(&tx, group);
        }

        let mut group = named::find_named::<Group>(&tx, self.scope, &target)?;
        for member in members(&tx, Some(group.id))? {
            let workload = workloads::find(&tx, member.workload)?;
            let run = jobs::find(
                &tx,
                workload
                    .job
                    .ok_or_else(|| StoreError::conflict("group member is not a finite job"))?,
            )?;
            if member.slot.is_some()
                || workload.state != Lifecycle::Removed
                    && !matches!(
                        run.state,
                        JobState::Finished { .. } | JobState::Unknown { .. }
                    )
            {
                return Err(StoreError::conflict(
                    "group still owns queued, active, or uncertain execution; cancel and wait for termination before removal",
                ));
            }
        }

        if group.state != State::Removed {
            group.state = State::Removing;
            update_group(&tx, &group, now)?;
        }

        insert_receipt(
            &tx,
            self.scope,
            id,
            &Request::Remove {
                target: target.to_string(),
                group: group.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(group)
    }
}
