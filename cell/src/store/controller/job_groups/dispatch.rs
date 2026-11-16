use rusqlite::params;

use super::{
    ControllerStore, Membership, StoreError, job_group, members, membership, next_order, ordinal,
    records, save, workloads,
};
use crate::{
    domain::{DesiredState, Instance, ObservedState, restart::BootTime},
    job::{Run, State as JobState},
    job_group::{Group, State},
    store::controller::jobs,
    workload::{Lifecycle, State as ReplicaState},
};

pub(crate) struct Observation {
    pub member: Membership,
    pub run: Run,
    pub instance: Option<Instance>,
    pub terminated: bool,
}

fn same_instance(left: Option<&Instance>, right: Option<&Instance>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            left.id == right.id
                && left.attempt == right.attempt
                && left.operation == right.operation
                && left.desired == right.desired
                && left.observed == right.observed
        }
        _ => false,
    }
}

const OCCUPIED: &str =
    "SELECT COUNT(*) FROM job_group_members WHERE group_id = ?1 AND slot_run IS NOT NULL";

const RELEASE: &str =
    "UPDATE job_group_members SET slot_run = NULL, slot_order = NULL WHERE workload = ?1";

const ADMIT: &str = "
    UPDATE job_group_members SET slot_run = ?1, slot_order = ?2
    WHERE workload = ?3 AND slot_run IS NULL";

impl ControllerStore {
    pub(crate) fn reconcile_job_groups(
        &mut self,
        observations: &[Observation],
        now: &BootTime,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut groups: Vec<Group> = records::list(
            &tx,
            "SELECT record FROM job_groups WHERE name IS NOT NULL",
            [],
        )?;
        let mut eligible = Vec::new();
        for observation in observations {
            let Some(mut member) = membership(&tx, observation.member.workload)? else {
                continue;
            };
            if member.slot != observation.member.slot
                || member.queue_order != observation.member.queue_order
            {
                continue;
            }

            let workload = workloads::find_by_id(&tx, member.workload)?;
            if workload.job != Some(observation.run.id)
                || jobs::find(&tx, observation.run.id)? != observation.run
            {
                continue;
            }

            let replica = workload.job_replica().ok_or_else(|| {
                StoreError::Conflict("group member lost its finite-job allocation".into())
            })?;
            let instance = workloads::created(&tx, replica.run_request)?;
            if !same_instance(instance.as_ref(), observation.instance.as_ref()) {
                continue;
            }

            let safe_to_release = workload.state == Lifecycle::Removed
                || observation.terminated
                    && match &observation.run.state {
                        JobState::Finished { .. } | JobState::Retrying { .. } => true,
                        JobState::Unknown { .. } => instance
                            .as_ref()
                            .is_some_and(|instance| instance.desired != DesiredState::Running),
                        _ => false,
                    };
            if member.slot.is_some() && safe_to_release {
                if matches!(observation.run.state, JobState::Retrying { .. }) {
                    let order = next_order(&tx)?;
                    tx.execute(
                        "UPDATE job_group_members SET queue_order = ?1 WHERE workload = ?2",
                        params![order, member.workload],
                    )?;
                    member.queue_order = ordinal(order)?;
                }

                tx.execute(RELEASE, [member.workload])?;
                member.slot = None;
                member.slot_order = None;
            }

            let ready = match &observation.run.state {
                JobState::Pending => replica.state == ReplicaState::Pending && instance.is_none(),
                JobState::Retrying { plan, .. } => {
                    observation.terminated
                        && plan.not_before.reached_by(now)
                        && instance.as_ref().is_some_and(|instance| {
                            instance.attempt == plan.attempt
                                && matches!(
                                    instance.observed,
                                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                                )
                        })
                }
                _ => false,
            };
            if member.slot.is_none() && workload.state == Lifecycle::Active && ready {
                eligible.push((member, observation.run.id));
            }
        }

        eligible.sort_by_key(|(member, _)| member.queue_order);
        let mut last: u64 = groups
            .iter()
            .map(|group| group.last_dispatch)
            .max()
            .unwrap_or(0);
        for _ in 0..job_group::DISPATCH_BUDGET {
            groups.sort_by_key(|group| (group.last_dispatch, group.id));
            let mut selection = None;
            for (index, group) in groups.iter().enumerate() {
                if group.state != State::Active {
                    continue;
                }

                let occupied = records::count(&tx, OCCUPIED, [group.id])?;
                if occupied >= u64::from(group.spec.concurrency.get()) {
                    continue;
                }
                if let Some(candidate) = eligible
                    .iter()
                    .position(|(member, _)| member.group == group.id)
                {
                    selection = Some((index, candidate));
                    break;
                }
            }

            let Some((group, candidate)) = selection else {
                break;
            };
            let (member, run) = eligible.remove(candidate);
            last = last
                .checked_add(1)
                .filter(|value| *value <= i64::MAX as u64)
                .ok_or_else(|| StoreError::Conflict("group dispatch order exhausted".into()))?;
            let order =
                i64::try_from(last).map_err(|_| StoreError::Corrupt("group dispatch order"))?;
            tx.execute(ADMIT, params![run, order, member.workload])?;
            groups[group].last_dispatch = last;
            save(&tx, &groups[group])?;
        }

        for group in &mut groups {
            let members = members(&tx, Some(group.id))?;
            let mut all_finished = true;
            let mut all_removed = true;
            for member in &members {
                let workload = workloads::find_by_id(&tx, member.workload)?;
                let run = jobs::find(
                    &tx,
                    workload.job.ok_or_else(|| {
                        StoreError::Conflict("group member is not a finite job".into())
                    })?,
                )?;
                all_finished &=
                    member.slot.is_none() && matches!(run.state, JobState::Finished { .. });
                all_removed &= workload.state == Lifecycle::Removed;
            }

            let next = match group.state {
                State::Cancelling if all_finished => Some(State::Cancelled),
                State::Removing if all_removed => Some(State::Removed),
                _ => None,
            };
            if let Some(next) = next {
                group.state = next;
                save(&tx, group)?;
            }
        }

        tx.commit()?;
        Ok(())
    }
}
