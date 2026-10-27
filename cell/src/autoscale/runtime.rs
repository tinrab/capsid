//! One bounded observation loop on the controller actor; ordinary reconciliation owns execution.

use super::{Control, Demand, Direction, Mode, Progress, Window};
use crate::{
    domain::{DesiredState, ObservedState},
    host,
    restart::BootTime,
    store::ControllerStore,
    workload::{PublicationTarget, State, Workload},
};
use std::{
    io,
    path::Path,
    time::{Duration, Instant},
};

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
            let floor = control.observer_started.as_ref().ok_or_else(|| {
                io::Error::other("autoscale observation owner has no sample boundary")
            })?;
            match demand(root, store, &workload, floor, now) {
                Ok(sample) => evaluate(&mut control, workload.desired_replicas, sample, now),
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
        if target.is_some() {
            crate::publication::validate_scaling(
                root,
                &workload,
                target.unwrap_or(workload.desired_replicas),
            )?;
        }
        store
            .observe_autoscale(workload.generation, control, target, now)
            .map_err(io::Error::other)?;
        Ok(())
    }
}

fn demand(
    root: &Path,
    store: &ControllerStore,
    workload: &Workload,
    floor: &BootTime,
    now: &BootTime,
) -> io::Result<Demand> {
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
    if targets.is_empty() || targets.len() != usize::from(workload.desired_replicas) {
        return Err(io::Error::other(
            "no complete set of ready serving replicas",
        ));
    }
    let sample = crate::publication::connection_sample(root, workload.id, floor, now)?;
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
    Ok(Demand {
        publisher: sample.process,
        route_generation: sample.route_generation,
        collected_at: sample.collected_at,
        serving_connections: serving,
        draining_connections: draining,
        ready_replicas: targets.len().try_into().map_err(io::Error::other)?,
        targets,
    })
}

fn evaluate(control: &mut Control, replicas: u16, sample: Demand, now: &BootTime) -> Option<u16> {
    let changed_owner = control.demand.as_ref().is_none_or(|old| {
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
    control.demand = Some(sample.clone());
    if control
        .cooldown_until
        .as_ref()
        .is_some_and(|until| !until.reached_by(now))
    {
        control.window = None;
        control.progress = Progress::Cooldown;
        return None;
    }
    let count = sample.serving_connections;
    let ready = u64::from(sample.ready_replicas);
    let direction = if count > u64::from(control.policy.upper_connections) * ready {
        Direction::Up
    } else if count < u64::from(control.policy.lower_connections) * ready {
        Direction::Down
    } else {
        control.window = None;
        control.progress = Progress::Balanced;
        return None;
    };
    if direction == Direction::Up && replicas >= control.policy.max_replicas
        || direction == Direction::Down && replicas <= control.policy.min_replicas
    {
        control.window = None;
        control.progress = Progress::AtLimit { direction };
        return None;
    }
    let window = control.window.get_or_insert_with(|| Window {
        direction,
        since: sample.collected_at.clone(),
    });
    if window.direction != direction {
        *window = Window {
            direction,
            since: sample.collected_at.clone(),
        };
    }
    let required = match direction {
        Direction::Up => control.policy.scale_up_window_ms,
        Direction::Down => control.policy.scale_down_window_ms,
    };
    if !window
        .since
        .after(required)
        .reached_by(&sample.collected_at)
    {
        control.progress = Progress::Observing;
        return None;
    }
    Some(match direction {
        Direction::Up => replicas + 1,
        Direction::Down => replicas - 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        autoscale::Policy,
        domain::{ProcessIdentity, WorkloadId},
    };

    fn time(millis: u64) -> BootTime {
        BootTime {
            boot_id: "boot".into(),
            millis,
        }
    }
    fn sample(millis: u64, connections: u64, replicas: u16) -> Demand {
        Demand {
            publisher: ProcessIdentity {
                pid: 1,
                start_ticks: 1,
            },
            route_generation: 1,
            collected_at: time(millis),
            serving_connections: connections,
            draining_connections: 0,
            ready_replicas: replicas,
            targets: Vec::new(),
        }
    }
    fn control() -> Control {
        Control {
            workload: WorkloadId::new(),
            generation: 1,
            policy: Policy::default(),
            mode: Mode::Active,
            demand: None,
            window: None,
            cooldown_until: None,
            last_decision: None,
            progress: Progress::Balanced,
            observer: None,
            observer_started: None,
        }
    }

    #[test]
    fn test_upscale_requires_fresh_sustained_samples_and_respects_bound() {
        let mut control = control();
        assert_eq!(evaluate(&mut control, 1, sample(0, 9, 1), &time(0)), None);
        assert_eq!(
            evaluate(&mut control, 1, sample(0, 9, 1), &time(10_000)),
            None
        );
        assert_eq!(
            evaluate(&mut control, 1, sample(2_500, 9, 1), &time(2_500)),
            None
        );
        assert_eq!(
            evaluate(&mut control, 1, sample(5_000, 9, 1), &time(5_000)),
            Some(2)
        );
        assert_eq!(
            evaluate(&mut control, 2, sample(6_000, 100, 2), &time(6_000)),
            None
        );
        assert_eq!(
            control.progress,
            Progress::AtLimit {
                direction: Direction::Up
            }
        );
    }

    #[test]
    fn test_downscale_requires_longer_window_and_cooldown() {
        let mut control = control();
        control.cooldown_until = Some(time(10_000));
        assert_eq!(
            evaluate(&mut control, 2, sample(9_000, 0, 2), &time(9_000)),
            None
        );
        assert_eq!(control.progress, Progress::Cooldown);
        for millis in (10_000..70_000).step_by(1_000) {
            assert_eq!(
                evaluate(&mut control, 2, sample(millis, 0, 2), &time(millis)),
                None
            );
        }
        assert_eq!(
            evaluate(&mut control, 2, sample(70_000, 0, 2), &time(70_000)),
            Some(1)
        );
    }

    #[test]
    fn test_route_owner_change_and_sample_gap_reset_observation_window() {
        let mut control = control();
        let _ = evaluate(&mut control, 1, sample(0, 9, 1), &time(0));
        let mut changed = sample(4_000, 9, 1);
        changed.publisher.start_ticks = 2;
        assert_eq!(
            evaluate(&mut control, 1, changed.clone(), &time(4_000)),
            None
        );
        assert_eq!(
            control.window.as_ref().map(|window| window.since.millis),
            Some(4_000)
        );
        changed.collected_at = time(10_000);
        assert_eq!(evaluate(&mut control, 1, changed, &time(10_000)), None);
        assert_eq!(
            control.window.as_ref().map(|window| window.since.millis),
            Some(10_000)
        );
    }
}
