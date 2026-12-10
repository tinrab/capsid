use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use capsid_authority::{Commits, Order};
use capsid_error::Result;
use capsid_model::{
    AttemptId,
    autoscale::Measured,
    load::{Load, Reporter},
};
use capsid_proxy::{ingress::GRANT_TTL, routes};
use capsid_publication as publication;
use capsid_store::ControllerStore;

use crate::autoscale::{Round, service::Service};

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
        let mut missing = Vec::new();
        if !read_publisher(round, &commits)? {
            missing.push(Reporter::Publisher);
        }

        let reports = commits.loads().of(round.workload.id);
        for node in routes::serving(round.root, store, round.workload.id)? {
            let reporter = Reporter::Proxy { node };
            let silence = reports.get(&reporter).map_or_else(
                || led_for(&commits, round.now),
                |received| received.age(round.now),
            );
            let fresh = reports
                .get(&reporter)
                .is_some_and(|received| received.fresh(round.now));
            // Without credentials it can open no connection, so there is
            // nothing left to wait for.
            if !fresh && silence < GRANT_TTL {
                missing.push(reporter);
            }
        }

        let mut measured = Measured::default();
        let mut busy = BTreeMap::new();
        for received in reports.values().filter(|r| r.fresh(round.now)) {
            measured.waiting += u64::from(received.load.waiting);
            for (attempt, count) in &received.load.active {
                // What a retiring replica still carries needs no replacement.
                if service.attempts.contains(attempt) {
                    measured.active += u64::from(*count);
                    let total: &mut u32 = busy.entry(*attempt).or_default();
                    *total = total.saturating_add(*count);
                }
            }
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
        waiting: sample.http.as_ref().map_or(0, |http| http.waiting),
        active: sample.connections,
    };
    commits.loads().record(
        id,
        Reporter::Publisher,
        order,
        load,
        round.now.checked_sub(age).unwrap_or(round.now),
    );
    Ok(sample
        .http
        .is_none_or(|http| http.accepting && http.policy_generation == round.control.generation))
}
