//! One bounded observation loop on the controller actor; ordinary reconciliation owns execution.

use super::{ConnectionDemand, Control, Demand, Direction, Mode, Progress, Source, Window};
use crate::{
    domain::{DesiredState, ObservedState},
    host, publication,
    restart::BootTime,
    store::ControllerStore,
    workload::{PublicationTarget, State, Workload},
};
use std::{
    io,
    path::Path,
    time::{Duration, Instant},
};

mod http;
mod queue;
#[cfg(test)]
mod zero;

pub(crate) struct Runtime {
    observer: uuid::Uuid,
    last_poll: Option<Instant>,
}
impl Runtime {
    pub(crate) fn new() -> Self {
        Self {
            observer: uuid::Uuid::new_v4(),
            last_poll: None,
        }
    }
    pub(crate) fn poll(&mut self, root: &Path, store: &mut ControllerStore) -> io::Result<()> {
        if self
            .last_poll
            .is_some_and(|last| last.elapsed() < Duration::from_secs(1))
        {
            return Ok(());
        }
        self.last_poll = Some(Instant::now());
        let now = host::boot_time()?;
        store
            .reconcile_queue_retirements(&now)
            .map_err(io::Error::other)?;
        for control in store.autoscale_controls().map_err(io::Error::other)? {
            if let Err(error) = self.one(root, store, control, &now) {
                eprintln!("service autoscaling: {error}");
            }
        }
        Ok(())
    }
    fn one(
        &self,
        root: &Path,
        store: &mut ControllerStore,
        mut control: Control,
        now: &BootTime,
    ) -> io::Result<()> {
        let workload = store
            .workload(&control.workload.to_string())
            .map_err(io::Error::other)?;
        if control.observer != Some(self.observer) {
            control.observer = Some(self.observer);
            control.observer_started = Some(now.clone());
            control.window = None;
            control.demand = None;
            if control
                .cooldown_until
                .as_ref()
                .is_some_and(|until| until.boot_id != now.boot_id)
            {
                control.cooldown_until = Some(now.after(control.policy.cooldown_ms));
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
                    io::Error::other("autoscale observation owner has no sample boundary")
                })?
                .clone();
            let result = if matches!(control.policy.source, Source::Queue { .. }) {
                queue::observe(store, &workload, &mut control, now)
            } else if matches!(control.policy.source, Source::Http { .. }) {
                http::observe(root, store, &workload, &mut control, floor.clone(), now)
            } else {
                connection_demand(root, store, &workload, &floor, now)
                    .map(|sample| evaluate(&mut control, workload.desired_replicas, sample, now))
            };
            match result {
                Ok(target) => target,
                Err(error) => {
                    control.demand = None;
                    control.window = None;
                    control.progress = Progress::Blocked {
                        reason: error.to_string().chars().take(512).collect(),
                    };
                    None
                }
            }
        };
        store
            .observe_autoscale(workload.generation, control, target, now)
            .map_err(io::Error::other)?;
        Ok(())
    }
}

fn connection_demand(
    root: &Path,
    store: &ControllerStore,
    workload: &Workload,
    floor: &BootTime,
    now: &BootTime,
) -> io::Result<ConnectionDemand> {
    let targets = ready_targets(store, workload)?;
    if targets.is_empty() {
        return Err(io::Error::other(
            "connection metrics require at least one ready replica",
        ));
    }
    let sample = publication::connection_sample(root, workload.id, floor, now)?;
    if sample.targets.len() != targets.len()
        || !sample.targets.iter().all(|target| targets.contains(target))
    {
        return Err(io::Error::other(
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
        ready_replicas: targets.len().try_into().map_err(io::Error::other)?,
        targets,
    })
}

fn ready_targets(
    store: &ControllerStore,
    workload: &Workload,
) -> io::Result<Vec<PublicationTarget>> {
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
            return Err(io::Error::other("waiting for template rollout to resolve"));
        }
        if replica.revision != workload.revision
            || replica.generation != workload.template_generation
        {
            return Err(io::Error::other(
                "serving replicas have not converged to the desired template",
            ));
        }
        let State::Bound { instance } = replica.state else {
            return Err(io::Error::other(format!(
                "waiting for replica startup, admission, or draining{}",
                replica
                    .blocked
                    .as_ref()
                    .map_or(String::new(), |reason| format!(": {reason}"))
            )));
        };
        let instance = store.get(&instance.to_string()).map_err(io::Error::other)?;
        if instance.desired != DesiredState::Running {
            return Err(io::Error::other(
                if store
                    .manually_stopped(&instance)
                    .map_err(io::Error::other)?
                {
                    "replica is manually suspended; explicit start is required"
                } else {
                    "waiting for replica execution ownership"
                },
            ));
        }
        if !matches!(instance.observed, ObservedState::Running { application_ready, .. } if application_ready || instance.spec.process.readiness.is_none())
        {
            return Err(io::Error::other(
                "waiting for replica readiness or capacity",
            ));
        }
        targets.push(PublicationTarget {
            revision: replica.revision,
            instance: instance.id,
            attempt: instance.attempt,
        });
    }
    if targets.len() != usize::from(workload.desired_replicas) {
        return Err(io::Error::other(
            "no complete set of ready serving replicas",
        ));
    }
    Ok(targets)
}

fn evaluate(
    control: &mut Control,
    replicas: u16,
    sample: ConnectionDemand,
    now: &BootTime,
) -> Option<u16> {
    let changed_owner = control.demand.as_ref().is_none_or(|old| {
        let Demand::Connections(old) = old else {
            return true;
        };
        old.publisher != sample.publisher
            || old.route_generation != sample.route_generation
            || old.ready_replicas != sample.ready_replicas
            || old.collected_at.boot_id != sample.collected_at.boot_id
            || old.collected_at.millis > sample.collected_at.millis
            || sample
                .collected_at
                .millis
                .saturating_sub(old.collected_at.millis)
                > super::SAMPLE_MAX_AGE_MS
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
    step(control, replicas, direction, &sample.collected_at, now)
}

fn step(
    control: &mut Control,
    replicas: u16,
    direction: Direction,
    collected_at: &BootTime,
    now: &BootTime,
) -> Option<u16> {
    if control
        .cooldown_until
        .as_ref()
        .is_some_and(|until| !until.reached_by(now))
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
