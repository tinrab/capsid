use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, JobRunId, ObservedState,
    job::{
        Run, State as JobState,
        group::{self, Group, State},
    },
    time::UnixMillis,
    workload::{Lifecycle, State as ReplicaState},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    job_groups::{Membership, members, membership, next_order, update_group},
    jobs, workloads,
};

pub struct Observation {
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

const LIVE_GROUPS: &str = "SELECT record FROM job_groups WHERE name IS NOT NULL";

const REQUEUE: &str = "UPDATE job_group_members SET queue_order = ?1 WHERE workload = ?2";

const RELEASE: &str =
    "UPDATE job_group_members SET slot_run = NULL, slot_order = NULL WHERE workload = ?1";

const ADMIT: &str = "
    UPDATE job_group_members SET slot_run = ?1, slot_order = ?2
    WHERE workload = ?3 AND slot_run IS NULL";

struct Eligible {
    member: Membership,

    run: JobRunId,
}

fn observe_member(
    tx: &Connection,
    observation: &Observation,
    now: UnixMillis,
) -> Result<Option<Eligible>> {
    let Some(mut member) = membership(tx, observation.member.workload)? else {
        return Ok(None);
    };
    if member.slot != observation.member.slot
        || member.queue_order != observation.member.queue_order
    {
        return Ok(None);
    }

    let workload = workloads::find(tx, member.workload)?;
    if workload.job != Some(observation.run.id)
        || jobs::find(tx, observation.run.id)? != observation.run
    {
        return Ok(None);
    }

    let replica = workload
        .job_replica()
        .ok_or_else(|| StoreError::conflict("group member lost its finite-job allocation"))?;
    let instance = workloads::created(tx, replica.run_request)?;
    if !same_instance(instance.as_ref(), observation.instance.as_ref()) {
        return Ok(None);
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
        release(tx, &mut member, &observation.run)?;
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
    Ok(
        (member.slot.is_none() && workload.state == Lifecycle::Active && ready).then_some(
            Eligible {
                member,
                run: observation.run.id,
            },
        ),
    )
}

fn release(tx: &Connection, member: &mut Membership, run: &Run) -> Result<()> {
    if matches!(run.state, JobState::Retrying { .. }) {
        let order = next_order(tx)?;
        records::execute(tx, REQUEUE, params![order, member.workload])?;
        member.queue_order = order;
    }

    records::execute(tx, RELEASE, [member.workload])?;
    member.slot = None;
    member.slot_order = None;
    Ok(())
}

fn dispatch(
    tx: &Connection,
    groups: &mut [Group],
    mut eligible: Vec<Eligible>,
    now: UnixMillis,
) -> Result<()> {
    eligible.sort_by_key(|candidate| candidate.member.queue_order);
    let mut last: u64 = groups
        .iter()
        .map(|group| group.last_dispatch)
        .max()
        .unwrap_or(0);
    for _ in 0..group::DISPATCH_BUDGET {
        groups.sort_by_key(|group| (group.last_dispatch, group.id));
        let mut selection = None;
        for (index, group) in groups.iter().enumerate() {
            if group.state != State::Active {
                continue;
            }

            let occupied = records::count(tx, OCCUPIED, [group.id])?;
            if occupied >= u64::from(group.spec.concurrency.get()) {
                continue;
            }
            if let Some(candidate) = eligible
                .iter()
                .position(|candidate| candidate.member.group == group.id)
            {
                selection = Some((index, candidate));
                break;
            }
        }

        let Some((group, candidate)) = selection else {
            break;
        };
        let Eligible { member, run } = eligible.remove(candidate);
        last = records::next_sequence(last, "group dispatch order")?;
        records::execute(tx, ADMIT, params![run, last, member.workload])?;
        groups[group].last_dispatch = last;
        update_group(tx, &groups[group], now)?;
    }
    Ok(())
}

fn settle(tx: &Connection, group: &mut Group, now: UnixMillis) -> Result<()> {
    let mut all_finished = true;
    let mut all_removed = true;
    for member in &members(tx, Some(group.id))? {
        let workload = workloads::find(tx, member.workload)?;
        let run = jobs::find(
            tx,
            workload
                .job
                .ok_or_else(|| StoreError::conflict("group member is not a finite job"))?,
        )?;
        all_finished &= member.slot.is_none() && matches!(run.state, JobState::Finished { .. });
        all_removed &= workload.state == Lifecycle::Removed;
    }

    let next = match group.state {
        State::Cancelling if all_finished => Some(State::Cancelled),
        State::Removing if all_removed => Some(State::Removed),
        _ => None,
    };
    if let Some(next) = next {
        group.state = next;
        update_group(tx, group, now)?;
    }
    Ok(())
}

impl ControllerStore {
    pub fn reconcile_job_groups(
        &mut self,
        observations: &[Observation],
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut groups: Vec<Group> = records::list(&tx, LIVE_GROUPS, [])?;
        let mut eligible = Vec::new();
        for observation in observations {
            eligible.extend(observe_member(&tx, observation, now)?);
        }

        dispatch(&tx, &mut groups, eligible, now)?;
        for group in &mut groups {
            settle(&tx, group, now)?;
        }

        tx.commit()?;
        Ok(())
    }
}
