use std::{collections::BTreeMap, time::Duration};

use capsid_authority::REPORT_TTL;
use capsid_error::Result;
use capsid_model::{AttemptId, autoscale::Measured, load::Reporter};
use capsid_proxy::routes::{self, SILENCE_TTL};
use capsid_store::ControllerStore;

use crate::{
    autoscale::{Round, service::Service},
    publishers::{self, publishes},
};

const PERCENT: u64 = 100;

// How long the number of replicas waits for a worker that says nothing of its
// calls before it counts none there.
const CALLS_TTL: Duration = Duration::from_secs(300);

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
        if publishes(round.workload, &revision) {
            let id = round.workload.id;
            let admission = publishers::read_load(round.root, &commits, id, round.wall, round.now)?;
            // Before it follows the current policy, it may turn requests away
            // that the last replica would have taken.
            if admission != Some(round.control.generation) {
                missing.push(Reporter::Publisher);
            }
        }

        let reports = commits.loads().of(round.workload.id);
        for node in routes::serving(round.root, store, round.workload.id)? {
            let reporter = Reporter::Proxy { node };
            let fresh = reports.get(&reporter).is_some_and(|received| {
                received.fresh(round.now) && received.load.admission == round.control.generation
            });
            if !fresh {
                let silence = routes::silence(&commits, round.workload.id, node, round.now);
                let tables = service.workers().into_iter().map(|worker| {
                    commits
                        .loads()
                        .table_age(worker, round.now)
                        .unwrap_or_else(|| commits.led_for(round.now))
                });
                if !shut_out(silence, tables) {
                    missing.push(reporter);
                }
            }
        }

        let mut measured = Measured {
            waiting: commits.loads().waiting(round.workload.id, round.now),
            active: 0,
            cpu_percent: None,
        };
        let mut busy = BTreeMap::new();
        if revision.spec.provides_privately() || !revision.spec.launch.exposed_ports.is_empty() {
            for node in service.workers() {
                let calls = commits.loads().calls(node, round.now);
                let silence = calls
                    .as_ref()
                    .map_or_else(|| commits.led_for(round.now), |(_, age)| *age);
                match calls {
                    Some((calls, age)) if age < REPORT_TTL => {
                        for (attempt, count) in calls.active {
                            if service.attempts.contains_key(&attempt) && count > 0 {
                                measured.active += u64::from(count);
                                busy.insert(attempt, count);
                            }
                        }
                    }
                    _ if silence < CALLS_TTL => missing.push(Reporter::Worker { node }),
                    _ => {}
                }
            }
        }

        for received in reports.values().filter(|r| r.fresh(round.now)) {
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

// Whether a proxy that said nothing for `silence` can open no connection any more:
// each worker of the service has had a table without it, or is silent too.
// `tables` has the age of the newest table of each.
fn shut_out(silence: Duration, mut tables: impl Iterator<Item = Duration>) -> bool {
    silence
        .checked_sub(SILENCE_TTL)
        .is_some_and(|left_out_for| tables.all(|age| age <= left_out_for || age >= SILENCE_TTL))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_silent_proxy_is_waited_for_until_every_worker_has_a_table_without_it() {
        let second = Duration::from_secs(1);
        let shut_out = |silence, tables: [Duration; 2]| shut_out(silence, tables.into_iter());
        assert!(!shut_out(
            SILENCE_TTL.saturating_sub(second),
            [Duration::ZERO; 2]
        ));
        let silence = SILENCE_TTL + 10 * second;
        assert!(shut_out(silence, [second, 10 * second]));
        assert!(!shut_out(silence, [second, 11 * second]));
        assert!(shut_out(silence, [second, SILENCE_TTL]));
    }
}
