mod http;
mod queue;

use std::time::{Duration, Instant};

use capsid_controller::Context;
use capsid_core::{ErrorReport, diagnostic};
use capsid_database::StoreError;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, ObserverId,
    autoscale::{ConnectionDemand, Control, Demand, Direction, Mode, Progress, Source, Window},
    publication::{PublicationTarget, SAMPLE_MAX_AGE_MS},
    time::{BootTime, UnixMillis},
    workload::{State, Workload},
};
use capsid_protocol::reason;
use capsid_publication as publication;
use capsid_store::ControllerStore;

use crate::conversion::to_u16;

const POLL_INTERVAL: Duration = Duration::from_secs(1);

// Why demand cannot be evaluated this round: a condition to wait out, or a failure.
enum Blocked {
    Waiting(String),

    Failed(Error),
}

impl Blocked {
    fn reason(self) -> String {
        match self {
            Self::Waiting(reason) => reason,
            Self::Failed(error) => reason::of(&error),
        }
    }
}

impl From<Error> for Blocked {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

impl From<StoreError> for Blocked {
    fn from(error: StoreError) -> Self {
        Self::Failed(error.into())
    }
}

fn waiting(reason: impl Into<String>) -> Blocked {
    Blocked::Waiting(reason.into())
}

pub struct Controller {
    observer: ObserverId,
    last_poll: Option<Instant>,
}

impl Controller {
    pub fn new() -> Self {
        Self {
            observer: ObserverId::new(),
            last_poll: None,
        }
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        if self
            .last_poll
            .is_some_and(|last| context.now.duration_since(last) < POLL_INTERVAL)
        {
            return Ok(());
        }

        self.last_poll = Some(context.now);
        context.store.reconcile_queue_retirements(&context.boot)?;
        for control in context.store.list_autoscale_controls()? {
            if let Err(error) = self.scale(
                context.root,
                context.store,
                control,
                context.wall,
                &context.boot,
            ) {
                diagnostic::error!("service autoscaling: {}", error.report());
            }
        }
        Ok(())
    }

    fn scale(
        &self,
        root: &StateRoot,
        store: &mut ControllerStore,
        mut control: Control,
        wall: UnixMillis,
        boot: &BootTime,
    ) -> Result<()> {
        let workload = store.find_workload(control.workload)?;
        if control.observer != Some(self.observer) {
            control.observer = Some(self.observer);
            control.observer_started = Some(boot.clone());
            control.window = None;
            control.demand = None;
            if control
                .cooldown_until
                .as_ref()
                .is_some_and(|until| until.boot_id != boot.boot_id)
            {
                control.cooldown_until = Some(boot.after(control.policy.cooldown_ms));
            }
        }

        let target = if matches!(control.mode, Mode::Paused { .. }) {
            control.demand = None;
            control.window = None;
            control.progress = Progress::Paused;
            None
        } else {
            let floor = control
                .observer_started
                .as_ref()
                .ok_or_else(|| {
                    Error::internal("autoscale observation owner has no sample boundary")
                })?
                .clone();
            let result = match control.policy.source {
                Source::Queue { .. } => queue::observe(store, &workload, &mut control, boot),
                Source::Http { .. } => {
                    http::observe(root, store, &workload, &mut control, floor, boot)
                }
                Source::Connections { .. } => {
                    connection_demand(root, store, &workload, &floor, boot).map(|sample| {
                        evaluate(&mut control, workload.desired_replicas, sample, boot)
                    })
                }
            };
            match result {
                Ok(target) => target,
                Err(blocked) => {
                    control.demand = None;
                    control.window = None;
                    control.progress = Progress::Blocked {
                        reason: blocked.reason(),
                    };
                    None
                }
            }
        };
        store.observe_autoscale(workload.generation, control, target, wall, boot)?;
        Ok(())
    }
}

impl Default for Controller {
    fn default() -> Self {
        Self::new()
    }
}

fn connection_demand(
    root: &StateRoot,
    store: &ControllerStore,
    workload: &Workload,
    floor: &BootTime,
    boot: &BootTime,
) -> Result<ConnectionDemand, Blocked> {
    let targets = ready_targets(store, workload)?;
    if targets.is_empty() {
        return Err(waiting(
            "connection metrics require at least one ready replica",
        ));
    }

    let sample = publication::connection_sample(root, workload.id, floor, boot)?;
    if sample.targets.len() != targets.len()
        || !sample.targets.iter().all(|target| targets.contains(target))
    {
        return Err(waiting(
            "publication sample does not describe current ready replica attempts",
        ));
    }

    let mut serving = 0_u64;
    let mut draining = 0_u64;
    for (attempt, count) in sample.connections {
        if targets.iter().any(|target| target.attempt == attempt) {
            serving += u64::from(count);
        } else {
            draining += u64::from(count);
        }
    }
    Ok(ConnectionDemand {
        publisher: sample.process,
        route_generation: sample.route_generation,
        collected_at: sample.collected_at,
        serving_connections: serving,
        draining_connections: draining,
        ready_replicas: to_u16(targets.len(), "ready replicas")?,
        targets,
    })
}

fn ready_targets(
    store: &ControllerStore,
    workload: &Workload,
) -> Result<Vec<PublicationTarget>, Blocked> {
    let mut targets = Vec::new();
    for replica in &workload.replicas {
        if replica.state == State::Removed {
            continue;
        }

        if replica
            .rollout
            .as_ref()
            .is_some_and(|rollout| !rollout.phase.terminal())
        {
            return Err(waiting("waiting for template rollout to resolve"));
        }

        if replica.revision != workload.revision
            || replica.generation != workload.template_generation
        {
            return Err(waiting(
                "serving replicas have not converged to the desired template",
            ));
        }

        let State::Bound { instance } = replica.state else {
            return Err(waiting(format!(
                "waiting for replica startup, admission, or draining{}",
                replica
                    .blocked
                    .as_ref()
                    .map_or(String::new(), |blocked| format!(": {}", blocked.reason))
            )));
        };
        let instance = store.find_instance(instance)?;
        if instance.desired != DesiredState::Running {
            return Err(waiting(if store.manually_stopped(&instance)? {
                "replica is manually suspended; explicit start is required"
            } else {
                "waiting for replica execution ownership"
            }));
        }

        if !instance.observed_ready() {
            return Err(waiting("waiting for replica readiness or capacity"));
        }

        targets.push(PublicationTarget {
            revision: replica.revision,
            instance: instance.id,
            attempt: instance.attempt,
        });
    }

    if targets.len() != usize::from(workload.desired_replicas) {
        return Err(waiting("no complete set of ready serving replicas"));
    }
    Ok(targets)
}

fn evaluate(
    control: &mut Control,
    replicas: u16,
    sample: ConnectionDemand,
    boot: &BootTime,
) -> Option<u16> {
    let changed_owner = control.demand.as_ref().is_none_or(|old| {
        let Demand::Connections(old) = old else {
            return true;
        };
        old.publisher != sample.publisher
            || old.route_generation != sample.route_generation
            || old.ready_replicas != sample.ready_replicas
            || old.collected_at.boot_id != sample.collected_at.boot_id
            || old.collected_at.ms > sample.collected_at.ms
            || sample.collected_at.ms.saturating_sub(old.collected_at.ms) > SAMPLE_MAX_AGE_MS
    });
    if changed_owner {
        control.window = None;
    }

    control.demand = Some(Demand::Connections(sample.clone()));
    let count = sample.serving_connections;
    let ready = u64::from(sample.ready_replicas);
    let Source::Connections {
        upper_connections,
        lower_connections,
    } = control.policy.source
    else {
        return None;
    };
    let direction = if count > u64::from(upper_connections) * ready {
        Direction::Up
    } else if count < u64::from(lower_connections) * ready {
        Direction::Down
    } else {
        control.window = None;
        control.progress = Progress::Balanced;
        return None;
    };
    step(control, replicas, direction, &sample.collected_at, boot)
}

fn step(
    control: &mut Control,
    replicas: u16,
    direction: Direction,
    collected_at: &BootTime,
    boot: &BootTime,
) -> Option<u16> {
    if control
        .cooldown_until
        .as_ref()
        .is_some_and(|until| !until.reached_by(boot))
    {
        control.window = None;
        control.progress = Progress::Cooldown;
        return None;
    }

    if direction == Direction::Up && replicas >= control.policy.max_replicas
        || direction == Direction::Down && replicas <= control.policy.min_replicas
    {
        control.window = None;
        control.progress = Progress::AtLimit { direction };
        return None;
    }

    let window = control.window.get_or_insert_with(|| Window {
        direction,
        since: collected_at.clone(),
    });
    if window.direction != direction {
        *window = Window {
            direction,
            since: collected_at.clone(),
        };
    }

    let required = match direction {
        Direction::Up => control.policy.scale_up_window_ms,
        Direction::Down => control.policy.scale_down_window_ms,
    };
    if !window.since.after(required).reached_by(collected_at) {
        control.progress = Progress::Observing;
        return None;
    }
    Some(match direction {
        Direction::Up => replicas + 1,
        Direction::Down => replicas - 1,
    })
}

#[cfg(test)]
mod tests;
