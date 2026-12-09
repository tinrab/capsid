use std::cmp::Ordering;

use capsid_error::Error;
use capsid_model::{
    autoscale::queue::{Observation, Phase, Retirement, State},
    time::BootTime,
    workload::Workload,
};
use capsid_store::ControllerStore;

use crate::autoscale::{
    Blocked, Control, Demand, Direction, Progress, Source, ready_targets, step, waiting,
};

pub(crate) fn observe(
    store: &mut ControllerStore,
    workload: &Workload,
    control: &mut Control,
    boot: &BootTime,
) -> Result<Option<u16>, Blocked> {
    let Source::Queue {
        capacity_per_replica,
        report_ttl_ms,
        ..
    } = control.policy.source
    else {
        return Err(Error::internal("queue policy no longer selected").into());
    };
    let state = store.autoscale_queue(workload.id)?;
    let sample = current_sample(store, workload, control, &state, report_ttl_ms, boot)?;
    if demand_changed(control.demand.as_ref(), sample, report_ttl_ms) {
        control.window = None;
    }

    control.demand = Some(Demand::Queue(sample.clone()));
    let desired = desired(
        sample.report.queued,
        sample.report.active,
        capacity_per_replica,
        control.policy.min_replicas,
        control.policy.max_replicas,
    );
    if let Some(operation) = state
        .retirement
        .as_ref()
        .filter(|operation| !operation.phase.terminal())
    {
        return continue_retirement(store, workload, control, sample, operation, desired);
    }

    let direction = match desired.cmp(&workload.desired_replicas) {
        Ordering::Greater => Direction::Up,
        Ordering::Less => Direction::Down,
        Ordering::Equal => {
            control.window = None;
            control.progress = balanced(control, sample, capacity_per_replica);
            return Ok(None);
        }
    };
    let target = step(
        control,
        workload.desired_replicas,
        direction,
        &sample.received_at,
        boot,
    );
    if target.is_some() && direction == Direction::Down {
        begin_retirement(store, workload, control, sample, boot)?;
        return Ok(None);
    }
    Ok(target)
}

fn current_sample<'a>(
    store: &ControllerStore,
    workload: &Workload,
    control: &Control,
    state: &'a State,
    report_ttl_ms: u64,
    boot: &BootTime,
) -> Result<&'a Observation, Blocked> {
    let sample = state
        .observation
        .as_ref()
        .ok_or_else(|| waiting("waiting for a registered reporter and complete queue report"))?;
    if state.authority.as_ref() != Some(&sample.report.authority)
        || sample.report.authority.policy_generation != control.generation
        || Some(sample.observer) != control.observer
        || !sample.received_at.reached_by(boot)
        || boot.ms - sample.received_at.ms > report_ttl_ms
    {
        return Err(waiting(
            "queue report unavailable, expired, or from a previous controller or reporter",
        ));
    }

    let targets = ready_targets(store, workload)?;
    if workload.desired_replicas == 0 && !store.list_workload_instances(workload.id)?.is_empty() {
        return Err(waiting(
            "waiting for owned launch termination and disk cleanup before activation",
        ));
    }

    if sample.report.workers.len() != targets.len()
        || !sample
            .report
            .workers
            .iter()
            .all(|worker| targets.contains(&worker.target))
    {
        return Err(waiting(
            "queue report does not cover every current ready worker attempt",
        ));
    }
    Ok(sample)
}

fn begin_retirement(
    store: &mut ControllerStore,
    workload: &Workload,
    control: &mut Control,
    sample: &Observation,
    boot: &BootTime,
) -> Result<(), Blocked> {
    let worker = sample
        .report
        .workers
        .iter()
        .min_by_key(|worker| worker.active)
        .ok_or_else(|| Error::internal("no current worker is eligible for retirement"))?;
    store.begin_queue_retirement(control, workload, &worker.target, boot)?;
    control.window = None;
    control.progress = Progress::Blocked {
        reason: "waiting for selected worker to acknowledge idle".into(),
    };
    Ok(())
}

fn demand_changed(old: Option<&Demand>, sample: &Observation, report_ttl_ms: u64) -> bool {
    let Some(old) = old else {
        return true;
    };
    let Demand::Queue(old) = old else {
        return true;
    };
    old.report.authority != sample.report.authority
        || old.report.workers.len() != sample.report.workers.len()
        || !old.report.workers.iter().all(|old_worker| {
            sample
                .report
                .workers
                .iter()
                .any(|worker| worker.target == old_worker.target)
        })
        || old.received_at.boot_id != sample.received_at.boot_id
        || sample.received_at.ms.saturating_sub(old.received_at.ms) > report_ttl_ms
}

fn balanced(control: &Control, sample: &Observation, capacity_per_replica: u32) -> Progress {
    let required = sample
        .report
        .queued
        .saturating_add(sample.report.active)
        .div_ceil(u64::from(capacity_per_replica));
    if required > u64::from(control.policy.max_replicas) {
        Progress::AtLimit {
            direction: Direction::Up,
        }
    } else if required < u64::from(control.policy.min_replicas) {
        Progress::AtLimit {
            direction: Direction::Down,
        }
    } else {
        Progress::Balanced
    }
}

// An unfinished retirement holds scaling until it completes or is cancelled.
fn continue_retirement(
    store: &mut ControllerStore,
    workload: &Workload,
    control: &mut Control,
    sample: &Observation,
    operation: &Retirement,
    desired: u16,
) -> Result<Option<u16>, Blocked> {
    match operation.phase {
        Phase::Idle if desired < workload.desired_replicas => {
            let idle = sample
                .report
                .workers
                .iter()
                .any(|worker| worker.target == operation.target && worker.active == 0);
            if idle {
                return Ok(Some(workload.desired_replicas - 1));
            }
            return Err(waiting(
                "waiting for a fresh report confirming the acknowledged worker holds no tasks",
            ));
        }
        Phase::Quiescing { .. } | Phase::Idle if desired >= workload.desired_replicas => {
            store.cancel_queue_retirement(workload.id, "demand no longer permits retirement")?;
        }
        _ => {}
    }

    control.window = None;
    Err(waiting(match operation.phase {
        Phase::Cancelling { .. } => {
            "waiting for retirement cancellation acknowledgement; worker preserved"
        }
        Phase::Retiring { .. } => "waiting for acknowledged idle worker termination",
        _ => "waiting for selected worker to stop claiming tasks and acknowledge idle",
    }))
}

fn desired(queued: u64, active: u64, capacity: u32, minimum: u16, maximum: u16) -> u16 {
    let wanted = queued.saturating_add(active).div_ceil(u64::from(capacity));
    // More replicas than a u16 counts are as many as the maximum allows.
    u16::try_from(wanted).map_or(maximum, |wanted| wanted.clamp(minimum, maximum))
}

#[cfg(test)]
mod tests {
    use super::desired;

    #[test]
    fn test_busy_workers_remain_demand_when_queue_is_empty() {
        assert_eq!(desired(0, 0, 1, 0, 2), 0);
        assert_eq!(desired(0, 1, 1, 0, 2), 1);
        assert_eq!(desired(10, 0, 1, 0, 2), 2);
        assert_eq!(desired(0, 2, 1, 1, 2), 2);
        assert_eq!(desired(0, 1, 1, 1, 2), 1);
        assert_eq!(desired(1, 1, 1, 1, 2), 2);
        assert_eq!(desired(3, 0, 2, 1, 16), 2);
        assert_eq!(desired(u64::MAX, u64::MAX, 1, 1, 2), 2);
    }
}
