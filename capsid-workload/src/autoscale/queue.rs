use std::collections::BTreeMap;

use capsid_error::{Error, Result};
use capsid_model::{
    autoscale::{
        Measured, Progress, Source, Status,
        queue::{Observation, Phase, Retirement},
    },
    publication::PublicationTarget,
};
use capsid_store::ControllerStore;

use crate::autoscale::{
    Round, explained,
    rate::{Demand, History, Outcome},
    service::Service,
};

// The application reports its queue, and each worker confirms that it is idle
// before it stops, so a queue's workers leave one at a time.
pub(crate) fn scale(
    round: &Round<'_>,
    store: &mut ControllerStore,
    history: &mut History,
) -> Result<Status> {
    let Source::Queue { report_ttl_ms, .. } = round.control.policy.source else {
        return Err(Error::internal("queue policy no longer selected"));
    };
    let state = store.find_autoscale_queue(round.workload.id)?;
    let fresh = state.observation.as_ref().filter(|sample| {
        state.authority.as_ref() == Some(&sample.report.authority)
            && sample.report.authority.policy_generation == round.control.generation
            && sample.received_at.reached_by(round.wall)
            && round.wall <= sample.received_at.after(report_ttl_ms)
    });
    let Some(sample) = fresh else {
        history.interrupt();
        let reason = "queue report unavailable, expired, or from a previous reporter".into();
        return Ok(Status::unmeasured(Progress::Blocked { reason }));
    };

    let service = Service::read(store, round.workload)?;
    let measured = Measured {
        waiting: sample.report.queued,
        active: sample.report.active,
        cpu_percent: None,
    };
    let demand = Demand {
        target: round.target(measured),
        complete: service.unready == 0 && covers(sample, &service.ready),
        waking: measured.total() > 0,
    };
    let count = round.workload.desired_replicas;
    let outcome = history.decide(&round.control.policy, count, demand, round.now);
    let retirement = state
        .retirement
        .as_ref()
        .filter(|operation| !operation.phase.terminal());
    let policy = &round.control.policy;
    let wanted = demand
        .target
        .clamp(policy.min_replicas, policy.max_replicas);
    let progress = match (retirement, outcome) {
        (Some(operation), _) => finish(
            round,
            store,
            sample,
            operation,
            wanted,
            demand.complete,
            measured,
        )?,
        (None, Outcome::Set(target)) => match service.holds(round.workload, target) {
            Some(reason) => Progress::Blocked { reason },
            None if target < count => begin(round, store, sample)?,
            None => round.apply(store, target, measured, &BTreeMap::new())?,
        },
        (None, other) => explained(other),
    };
    Ok(Status {
        measured: Some(measured),
        target: Some(demand.target),
        missing: Vec::new(),
        progress,
    })
}

fn covers(sample: &Observation, ready: &[PublicationTarget]) -> bool {
    sample.report.workers.len() == ready.len()
        && sample
            .report
            .workers
            .iter()
            .all(|worker| ready.contains(&worker.target))
}

fn begin(round: &Round<'_>, store: &mut ControllerStore, sample: &Observation) -> Result<Progress> {
    let worker = sample
        .report
        .workers
        .iter()
        .min_by_key(|worker| worker.active)
        .ok_or_else(|| Error::internal("no current worker is eligible for retirement"))?;
    store.begin_queue_retirement(round.control, round.workload, &worker.target, round.wall)?;
    Ok(blocked("waiting for selected worker to acknowledge idle"))
}

// An unfinished retirement holds scaling until it completes or is cancelled.
fn finish(
    round: &Round<'_>,
    store: &mut ControllerStore,
    sample: &Observation,
    operation: &Retirement,
    wanted: u16,
    complete: bool,
    measured: Measured,
) -> Result<Progress> {
    let count = round.workload.desired_replicas;
    match operation.phase {
        Phase::Idle if wanted < count => {
            let idle = complete
                && sample
                    .report
                    .workers
                    .iter()
                    .any(|worker| worker.target == operation.target && worker.active == 0);
            if idle {
                return round.apply(store, count - 1, measured, &BTreeMap::new());
            }
            return Ok(blocked(
                "waiting for a fresh report confirming the acknowledged worker holds no tasks",
            ));
        }
        Phase::Quiescing { .. } | Phase::Idle if wanted >= count => {
            store.cancel_queue_retirement(
                round.workload.id,
                "demand no longer permits retirement",
            )?;
        }
        _ => {}
    }
    Ok(blocked(match operation.phase {
        Phase::Cancelling { .. } => {
            "waiting for retirement cancellation acknowledgement; worker preserved"
        }
        Phase::Retiring { .. } => "waiting for acknowledged idle worker termination",
        _ => "waiting for selected worker to stop claiming tasks and acknowledge idle",
    }))
}

fn blocked(reason: &str) -> Progress {
    Progress::Blocked {
        reason: reason.to_owned(),
    }
}
