use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use capsid_authority::{Commits, FRESH, Order};
use capsid_error::Result;
use capsid_model::{
    AttemptId,
    autoscale::Measured,
    load::{Load, Reporter},
};
use capsid_proxy::{ingress::GRANT_TTL, routes};
use capsid_publication as publication;
use capsid_store::ControllerStore;

use crate::{
    autoscale::{Round, service::Service},
    publishers::publishes,
};

const PERCENT: u64 = 100;

const CPU_MILLI: u64 = 1000;

pub(crate) struct Reports {
    // From the fresh reports, so at least this much.
    pub measured: Measured,

    pub busy: BTreeMap<AttemptId, u32>,

    pub missing: Vec<Reporter>,
}

impl Reports {
    pub(crate) fn collect(
        round: &Round<'_>,
        store: &ControllerStore,
        service: &Service,
    ) -> Result<Self> {
        let commits = store.commits();
        let revision = store.find_workload_revision(round.workload.revision)?;
        let mut missing = Vec::new();
        let published = publishes(round.workload, &revision);
        if published && !read_publisher(round, &commits)? {
            missing.push(Reporter::Publisher);
        }

        let reports = commits.loads().of(round.workload.id);
        for node in routes::serving(round.root, store, round.workload.id)? {
            let reporter = Reporter::Proxy { node };
            let silence = reports.get(&reporter).map_or_else(
                || led_for(&commits, round.now),
                |received| received.age(round.now),
            );
            let fresh = reports.get(&reporter).is_some_and(|received| {
                received.fresh(round.now) && received.load.admission == round.control.generation
            });
            // Without credentials it can open no connection, so there is
            // nothing left to wait for.
            if !fresh && silence < GRANT_TTL {
                missing.push(reporter);
            }
        }

        let mut measured = Measured {
            waiting: commits.loads().waiting_calls(round.workload.id, round.now),
            active: 0,
            cpu_percent: None,
        };
        let mut busy = BTreeMap::new();
        if revision.spec.provides_privately() || !revision.spec.launch.exposed_ports.is_empty() {
            for node in service.workers() {
                let calls = commits.loads().calls(node, round.now);
                let silence = calls
                    .as_ref()
                    .map_or_else(|| led_for(&commits, round.now), |(_, age)| *age);
                match calls {
                    Some((calls, age)) if age < FRESH => {
                        for (attempt, count) in calls.active {
                            if service.attempts.contains_key(&attempt) && count > 0 {
                                measured.active += u64::from(count);
                                busy.insert(attempt, count);
                            }
                        }
                    }
                    _ if silence < GRANT_TTL => missing.push(Reporter::Worker { node }),
                    _ => {}
                }
            }
        }

        for received in reports.values().filter(|r| r.fresh(round.now)) {
            measured.waiting += u64::from(received.load.waiting);
            for (attempt, count) in &received.load.active {
                // What a retiring replica still carries needs no replacement.
                if service.attempts.contains_key(attempt) {
                    measured.active += u64::from(*count);
                    let total: &mut u32 = busy.entry(*attempt).or_default();
                    *total = total.saturating_add(*count);
                }
            }
        }

        if round.control.policy.cpu_percent.is_some() {
            let mut total = 0;
            for target in &service.ready {
                let Some(node) = service.attempts.get(&target.attempt).copied() else {
                    continue;
                };
                let vcpus = u64::from(revision.spec.launch.resources.vcpus).max(1);
                match commits.loads().usage(node, target.attempt, round.now) {
                    Some(usage) => {
                        total += u64::from(usage.cpu_milli) * PERCENT / (CPU_MILLI * vcpus);
                    }
                    None if missing.contains(&Reporter::Worker { node }) => {}
                    None => missing.push(Reporter::Worker { node }),
                }
            }

            measured.cpu_percent = Some(total);
        }

        Ok(Self {
            measured,
            busy,
            missing,
        })
    }
}

fn led_for(commits: &Commits, now: Instant) -> Duration {
    commits
        .led_since()
        .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
}

// Takes in what the publisher on this host counted. False if it has not
// lately, or not under the current policy.
fn read_publisher(round: &Round<'_>, commits: &Commits) -> Result<bool> {
    let id = round.workload.id;
    let Some(sample) = publication::connection_sample(round.root, id, round.wall)? else {
        return Ok(false);
    };
    let age = Duration::from_millis(round.wall.as_ms() - sample.collected_at.as_ms());
    let order = Order {
        run: sample.process.start_ticks,
        sequence: sample.collected_at.as_ms(),
    };
    let load = Load {
        route: sample.route_generation,
        admission: sample.admission,
        waiting: sample.waiting,
        active: sample.connections,
    };
    commits.loads().record(
        id,
        Reporter::Publisher,
        order,
        load,
        round.now.checked_sub(age).unwrap_or(round.now),
    );
    // Before it follows the current policy, it may turn requests away that
    // the last replica would have taken.
    Ok(sample.admission == round.control.generation)
}
