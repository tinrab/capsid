mod queue;
mod rate;
mod reports;
mod service;

use std::{
    collections::{BTreeMap, HashMap},
    time::{Duration, Instant},
};

use capsid_controller::Context;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, WorkloadId,
    autoscale::{Control, Measured, Progress, Source, Status},
    time::UnixMillis,
    workload::{MAX_REPLICAS, Workload},
};
use capsid_store::{ControllerStore, Scaled};

use crate::autoscale::{
    rate::{Demand, History, Outcome},
    reports::Reports,
    service::Service,
};

const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Default)]
pub struct Controller {
    histories: HashMap<WorkloadId, History>,
    led_since: Option<Instant>,
    last_poll: Option<Instant>,
}

impl Controller {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        if self
            .last_poll
            .is_some_and(|last| context.now.duration_since(last) < POLL_INTERVAL)
        {
            return Ok(());
        }

        self.last_poll = Some(context.now);
        let commits = context.store.commits();
        // What it remembers from an earlier lead says nothing about the time
        // in between.
        if self.led_since != commits.led_since() {
            self.led_since = commits.led_since();
            self.histories.clear();
        }

        context.store.reconcile_queue_retirements(context.wall)?;
        let controls = context.store.list_autoscale_controls()?;
        let scaled = |id: WorkloadId| controls.iter().any(|control| control.workload == id);
        self.histories.retain(|id, _| scaled(*id));
        commits.loads().retain_statuses(scaled);
        for control in &controls {
            if let Err(error) = self.scale(
                context.root,
                context.store,
                control,
                context.wall,
                context.now,
            ) {
                diagnostic::error!("service autoscaling: {}", error.report());
            }
        }
        Ok(())
    }

    fn scale(
        &mut self,
        root: &StateRoot,
        store: &mut ControllerStore,
        control: &Control,
        wall: UnixMillis,
        now: Instant,
    ) -> Result<()> {
        let workload = store.find_workload(control.workload)?;
        let status = if control.mode.is_active() {
            let round = Round {
                root,
                control,
                workload: &workload,
                wall,
                now,
            };
            let history = self.histories.entry(workload.id).or_default();
            match control.policy.source {
                Source::Queue { .. } => queue::scale(&round, store, history)?,
                Source::Connections { .. } | Source::Http { .. } => {
                    round.scale_by_reports(store, history)?
                }
            }
        } else {
            self.histories.remove(&workload.id);
            Status::unmeasured(Progress::Paused)
        };
        store.commits().loads().explain(workload.id, status);
        Ok(())
    }
}

// One look at one service.
struct Round<'a> {
    root: &'a StateRoot,
    control: &'a Control,
    workload: &'a Workload,
    wall: UnixMillis,
    now: Instant,
}

impl Round<'_> {
    fn scale_by_reports(
        &self,
        store: &mut ControllerStore,
        history: &mut History,
    ) -> Result<Status> {
        let service = Service::read(store, self.workload)?;
        let reports = Reports::collect(self, store, &service)?;
        let demand = Demand {
            target: self.target(reports.measured),
            complete: reports.missing.is_empty(),
            waking: reports.measured.waiting > 0,
        };
        let count = self.workload.desired_replicas;
        let outcome = history.decide(&self.control.policy, count, demand, self.now);
        let progress = match outcome {
            Outcome::Set(target) => match service.holds(self.workload, target) {
                Some(reason) => Progress::Blocked { reason },
                None => self.apply(store, target, reports.measured, &reports.busy)?,
            },
            other => explained(other),
        };
        Ok(Status {
            measured: Some(reports.measured),
            target: Some(demand.target),
            missing: reports.missing,
            progress,
        })
    }

    // The replicas for a load, however many the policy allows.
    fn target(&self, measured: Measured) -> u16 {
        let policy = &self.control.policy;
        let by_load = measured
            .total()
            .div_ceil(u64::from(policy.source.per_replica()));
        let by_cpu = match (measured.cpu_percent, policy.cpu_percent) {
            // Even an idle replica uses some, which must not keep the last one.
            (Some(used), Some(wanted)) if used > u64::from(wanted) => {
                used.div_ceil(u64::from(wanted))
            }
            _ => 0,
        };
        let needed = by_load.max(by_cpu);
        // No policy allows more, and one past the limit still shows as too much.
        u16::try_from(needed).unwrap_or(MAX_REPLICAS + 1)
    }

    fn apply(
        &self,
        store: &mut ControllerStore,
        target: u16,
        measured: Measured,
        busy: &BTreeMap<AttemptId, u32>,
    ) -> Result<Progress> {
        let scaled = store.scale_automatically(
            self.workload,
            self.control,
            target,
            measured,
            busy,
            self.wall,
        )?;
        Ok(match scaled {
            Scaled::Applied | Scaled::Superseded => Progress::Scaling,
            Scaled::Refused(reason) => Progress::Blocked { reason },
        })
    }
}

fn explained(outcome: Outcome) -> Progress {
    match outcome {
        Outcome::Keep => Progress::Balanced,
        Outcome::Set(_) => Progress::Scaling,
        Outcome::AtLimit(direction) => Progress::AtLimit { direction },
        Outcome::Window(direction) => Progress::Observing { direction },
        Outcome::Rate(direction) => Progress::Limited { direction },
        Outcome::Incomplete => Progress::Incomplete,
    }
}

#[cfg(test)]
mod tests;
