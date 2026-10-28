//! One bounded observation loop on the controller actor; ordinary reconciliation owns execution.

use super::{ConnectionDemand, Control, Demand, Direction, Mode, Progress, Source, Window};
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
    fn sample(millis: u64, connections: u64, replicas: u16) -> ConnectionDemand {
        ConnectionDemand {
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

    #[test]
    fn test_queue_requires_complete_fresh_reports_after_restart_and_keeps_unordered_worker_window()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::{
            autoscale::queue::{Activity, Mutation, Operation, Phase, Report},
            domain::{InstanceSpec, NamedCreation, RequestId},
            workload::Spec,
        };
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let specification: Spec = serde_json::from_value(serde_json::json!({
            "name":"workers","kind":"service","image":"fixture","egress":"none","replicas":2,
            "autoscale":{"scale_up_window_ms":1000,"scale_down_window_ms":4000,"cooldown_ms":1000,
                "source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
        }))?;
        let workload = store.deploy_workload(RequestId::new(), specification)?;
        let mut workers = Vec::new();
        for replica in &workload.replicas {
            let revision = store.workload_revision(replica.revision)?;
            let mut run = revision.spec.run(revision.id);
            run.name = format!("wl-{}", replica.run_request);
            let resolved: InstanceSpec = serde_json::from_value(serde_json::json!({
                "name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},
                "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
            }))?;
            let instance = store
                .create_run(
                    replica.run_request,
                    NamedCreation {
                        run,
                        manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
                    },
                    resolved,
                )?
                .instance;
            store.observe(
                instance.id,
                instance.attempt,
                ObservedState::Running {
                    application_ready: true,
                    readiness: None,
                },
            )?;
            store.observe_replica(
                workload.id,
                replica.id,
                &State::Pending,
                State::Bound {
                    instance: instance.id,
                },
            )?;
            workers.push(Activity {
                target: PublicationTarget {
                    revision: replica.revision,
                    instance: instance.id,
                    attempt: instance.attempt,
                },
                active: 0,
            });
        }
        let observe = |runtime: &Runtime,
                       store: &mut ControllerStore,
                       millis|
         -> Result<(), Box<dyn std::error::Error>> {
            let control = store.autoscale(workload.id)?.ok_or("missing policy")?;
            runtime.one(root.path(), store, control, &time(millis))?;
            Ok(())
        };
        let runtime = Runtime::new();
        observe(&runtime, &mut store, 0)?;
        let authority = store
            .mutate_autoscale_queue(
                "workers",
                &Mutation {
                    request_id: RequestId::new(),
                    operation: Operation::Register {
                        reporter: uuid::Uuid::new_v4(),
                    },
                },
                &time(0),
            )?
            .authority
            .ok_or("missing reporter")?;
        let mut report = Report {
            authority,
            sequence: 1,
            queued: 0,
            active: 0,
            oldest_waiting_ms: None,
            workers: workers[..1].to_vec(),
        };
        store.report_autoscale_queue("workers", &report, &time(1))?;
        observe(&runtime, &mut store, 1)?;
        assert!(matches!(
            store
                .autoscale(workload.id)?
                .ok_or("missing policy")?
                .progress,
            Progress::Blocked { .. }
        ));
        report.sequence += 1;
        report.workers = workers;
        store.report_autoscale_queue("workers", &report, &time(10))?;
        observe(&runtime, &mut store, 10)?;
        observe(&runtime, &mut store, 3000)?;
        assert!(matches!(
            store
                .autoscale(workload.id)?
                .ok_or("missing policy")?
                .progress,
            Progress::Blocked { .. }
        ));
        report.sequence += 1;
        store.report_autoscale_queue("workers", &report, &time(3000))?;
        observe(&runtime, &mut store, 3000)?;
        let restarted = Runtime::new();
        observe(&restarted, &mut store, 4000)?;
        assert!(matches!(
            store
                .autoscale(workload.id)?
                .ok_or("missing policy")?
                .progress,
            Progress::Blocked { .. }
        ));
        store.report_autoscale_queue("workers", &report, &time(4001))?;
        observe(&restarted, &mut store, 4001)?;
        assert!(matches!(
            store
                .autoscale(workload.id)?
                .ok_or("missing policy")?
                .progress,
            Progress::Blocked { .. }
        ));
        for millis in (5000..=9000).step_by(1000) {
            report.sequence += 1;
            report.workers.reverse();
            store.report_autoscale_queue("workers", &report, &time(millis))?;
            observe(&restarted, &mut store, millis)?;
            assert_eq!(store.workload("workers")?.desired_replicas, 2);
        }
        assert!(matches!(
            store
                .autoscale_queue(workload.id)?
                .retirement
                .ok_or("missing retirement")?
                .phase,
            Phase::Quiescing { .. }
        ));
        Ok(())
    }
}
