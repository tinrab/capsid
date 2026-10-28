//! Queue observations share count policy, but require application idle retirement.

use std::io;

use super::{Control, Demand, Direction, Progress, Source, ready_targets, step};
use crate::{
    autoscale::queue::Phase, restart::BootTime, store::ControllerStore, workload::Workload,
};

pub(super) fn observe(
    store: &mut ControllerStore,
    workload: &Workload,
    control: &mut Control,
    now: &BootTime,
) -> io::Result<Option<u16>> {
    let Source::Queue {
        capacity_per_replica,
        report_ttl_ms,
        ..
    } = control.policy.source
    else {
        return Err(io::Error::other("queue policy no longer selected"));
    };
    let state = store
        .autoscale_queue(workload.id)
        .map_err(io::Error::other)?;
    let sample = state.observation.as_ref().ok_or_else(|| {
        io::Error::other("waiting for a registered reporter and complete queue report")
    })?;
    if state.authority.as_ref() != Some(&sample.report.authority)
        || sample.report.authority.policy_generation != control.generation
        || Some(sample.observer) != control.observer
        || !sample.received_at.reached_by(now)
        || now.millis - sample.received_at.millis > report_ttl_ms
    {
        return Err(io::Error::other(
            "queue report unavailable, expired, or from a previous controller or reporter",
        ));
    }
    let targets = ready_targets(store, workload)?;
    if workload.desired_replicas == 0
        && !store
            .workload_instances(workload.id)
            .map_err(io::Error::other)?
            .is_empty()
    {
        return Err(io::Error::other(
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
        return Err(io::Error::other(
            "queue report does not cover every current ready worker attempt",
        ));
    }
    let changed = control.demand.as_ref().is_none_or(|old| match old {
        Demand::Queue(old) => {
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
                || sample
                    .received_at
                    .millis
                    .saturating_sub(old.received_at.millis)
                    > report_ttl_ms
        }
        Demand::Connections(_) | Demand::Http(_) => true,
    });
    if changed {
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
                return Err(io::Error::other(
                    "waiting for a fresh report confirming the acknowledged worker holds no tasks",
                ));
            }
            Phase::Quiescing { .. } | Phase::Idle if desired >= workload.desired_replicas => {
                store
                    .cancel_queue_retirement(workload.id, "demand no longer permits retirement")
                    .map_err(io::Error::other)?;
            }
            _ => {}
        }
        control.window = None;
        return Err(io::Error::other(match operation.phase {
            Phase::Cancelling { .. } => {
                "waiting for retirement cancellation acknowledgement; worker preserved"
            }
            Phase::Retiring { .. } => "waiting for acknowledged idle worker termination",
            _ => "waiting for selected worker to stop claiming tasks and acknowledge idle",
        }));
    }
    let direction = match desired.cmp(&workload.desired_replicas) {
        std::cmp::Ordering::Greater => Direction::Up,
        std::cmp::Ordering::Less => Direction::Down,
        std::cmp::Ordering::Equal => {
            control.window = None;
            let required = sample
                .report
                .queued
                .saturating_add(sample.report.active)
                .div_ceil(u64::from(capacity_per_replica));
            control.progress = if required > u64::from(control.policy.max_replicas) {
                Progress::AtLimit {
                    direction: Direction::Up,
                }
            } else if required < u64::from(control.policy.min_replicas) {
                Progress::AtLimit {
                    direction: Direction::Down,
                }
            } else {
                Progress::Balanced
            };
            return Ok(None);
        }
    };
    let target = step(
        control,
        workload.desired_replicas,
        direction,
        &sample.received_at,
        now,
    );
    if target.is_some() && direction == Direction::Down {
        let worker = sample
            .report
            .workers
            .iter()
            .min_by_key(|worker| worker.active)
            .ok_or_else(|| io::Error::other("no current worker is eligible for retirement"))?;
        store
            .begin_queue_retirement(control, workload, &worker.target, now)
            .map_err(io::Error::other)?;
        control.window = None;
        control.progress = Progress::Blocked {
            reason: "waiting for selected worker to acknowledge idle".into(),
        };
        return Ok(None);
    }
    Ok(target)
}

fn desired(queued: u64, active: u64, capacity: u32, minimum: u16, maximum: u16) -> u16 {
    queued
        .saturating_add(active)
        .div_ceil(u64::from(capacity))
        .clamp(u64::from(minimum), u64::from(maximum)) as u16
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
