use std::{
    collections::{BTreeMap, HashMap},
    sync::Mutex,
    time::{Duration, Instant},
};

use capsid_core::sync;
use capsid_model::{
    AttemptId, NodeId, WorkloadId,
    autoscale::Status,
    load::{Calls, Load, Reporter, Usage, Wakes},
    time::UnixMillis,
};

// A few times the slowest reporter's interval.
pub const REPORT_TTL: Duration = Duration::from_secs(5);

// The same for what attempts use, which is measured over a longer time.
const USAGE_TTL: Duration = Duration::from_secs(15);

// Orders the reports of one reporter: a restarted one counts as later.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Order {
    pub run: u64,

    pub sequence: u64,
}

#[derive(Debug, Clone)]
pub struct Received {
    pub load: Load,

    order: Order,

    at: Instant,
}

impl Received {
    pub fn fresh(&self, now: Instant) -> bool {
        self.age(now) < REPORT_TTL
    }

    pub fn age(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.at)
    }
}

type Usages = (BTreeMap<AttemptId, Usage>, Instant);

// When a sandbox that may sleep was last busy: what its worker reported, or
// when this leader first heard of the attempt, and when it last heard.
#[derive(Debug, Clone, Copy)]
struct Busy {
    at: UnixMillis,

    heard: Instant,
}

// The load of every service, as its reporters last told this leader. It is
// never stored, and its times are those of this host.
#[derive(Debug, Default)]
pub struct Loads {
    services: Mutex<HashMap<WorkloadId, BTreeMap<Reporter, Received>>>,

    // Private calls, by the worker that reported them.
    calls: Mutex<HashMap<NodeId, (Calls, Instant)>>,

    // What the attempts on each worker use.
    usages: Mutex<HashMap<NodeId, Usages>>,

    // What the autoscaler made of them.
    statuses: Mutex<HashMap<WorkloadId, Status>>,

    busy: Mutex<HashMap<AttemptId, Busy>>,

    // When each worker last had the table of routes that this leader gives it.
    tables: Mutex<HashMap<NodeId, Instant>>,
}

impl Loads {
    // False for a report that a later one overtook.
    pub fn record(
        &self,
        workload: WorkloadId,
        reporter: Reporter,
        order: Order,
        load: Load,
        at: Instant,
    ) -> bool {
        let mut services = sync::lock(&self.services);
        let reports = services.entry(workload).or_default();
        if reports.get(&reporter).is_some_and(|old| old.order > order) {
            return false;
        }

        reports.insert(reporter, Received { load, order, at });
        true
    }

    pub fn of(&self, workload: WorkloadId) -> BTreeMap<Reporter, Received> {
        sync::lock(&self.services)
            .get(&workload)
            .cloned()
            .unwrap_or_default()
    }

    // A reporter that has given up its listeners holds nothing.
    pub fn forget(&self, workload: WorkloadId, reporter: Reporter) {
        let mut services = sync::lock(&self.services);
        if let Some(reports) = services.get_mut(&workload) {
            reports.remove(&reporter);
            if reports.is_empty() {
                services.remove(&workload);
            }
        }
    }

    // The session that carries them keeps the reports of a worker in order.
    pub fn record_calls(&self, node: NodeId, calls: Calls, at: Instant) {
        sync::lock(&self.calls).insert(node, (calls, at));
    }

    // The calls that a worker last reported, and how long ago.
    pub fn calls(&self, node: NodeId, now: Instant) -> Option<(Calls, Duration)> {
        let calls = sync::lock(&self.calls);
        let (calls, at) = calls.get(&node)?;
        Some((calls.clone(), now.saturating_duration_since(*at)))
    }

    // The callers that wait for a replica of `workload`, whoever holds them:
    // workers and edges, the publisher, and proxies.
    pub fn waiting(&self, workload: WorkloadId, now: Instant) -> u64 {
        let connections: u64 = self
            .of(workload)
            .values()
            .filter(|received| received.fresh(now))
            .map(|received| u64::from(received.load.waiting))
            .sum();
        self.calls_waiting(Wakes::Workload(workload), now) + connections
    }

    // Those that workers and edges hold.
    pub fn calls_waiting(&self, wakes: Wakes, now: Instant) -> u64 {
        sync::lock(&self.calls)
            .values()
            .filter(|(_, at)| now.saturating_duration_since(*at) < REPORT_TTL)
            .filter_map(|(calls, _)| calls.waiting.get(&wakes))
            .map(|count| u64::from(*count))
            .sum()
    }

    pub fn record_usage(&self, node: NodeId, usage: BTreeMap<AttemptId, Usage>, at: Instant) {
        sync::lock(&self.usages).insert(node, (usage, at));
    }

    // None for an attempt that its worker has not measured lately.
    pub fn usage(&self, node: NodeId, attempt: AttemptId, now: Instant) -> Option<Usage> {
        let usages = sync::lock(&self.usages);
        let (usage, at) = usages.get(&node)?;
        (now.saturating_duration_since(*at) < USAGE_TTL)
            .then(|| usage.get(&attempt).copied())
            .flatten()
    }

    // `attempts` are a worker's sandboxes that may sleep, with when each was
    // last busy, if it ever was; one it has not been is idle from `wall`.
    pub fn record_busy(
        &self,
        attempts: &BTreeMap<AttemptId, Option<UnixMillis>>,
        wall: UnixMillis,
        at: Instant,
    ) {
        let mut busy = sync::lock(&self.busy);
        busy.retain(|_, known| at.saturating_duration_since(known.heard) < USAGE_TTL);
        for (attempt, reported) in attempts {
            let known = busy.entry(*attempt).or_insert(Busy {
                at: wall,
                heard: at,
            });
            known.at = known.at.max(reported.unwrap_or(known.at));
            known.heard = at;
        }
    }

    // Restarts the idle time of `attempt`, as a failed sleep does.
    pub fn touch(&self, attempt: AttemptId, wall: UnixMillis) {
        if let Some(known) = sync::lock(&self.busy).get_mut(&attempt) {
            known.at = known.at.max(wall);
        }
    }

    // When `attempt` was last busy; None when its worker hasn't reported it
    // lately, so a sandbox whose worker went quiet never sleeps.
    pub fn busy_at(&self, attempt: AttemptId, now: Instant) -> Option<UnixMillis> {
        let busy = sync::lock(&self.busy);
        let known = busy.get(&attempt)?;
        (now.saturating_duration_since(known.heard) < USAGE_TTL).then_some(known.at)
    }

    pub fn record_table(&self, node: NodeId, at: Instant) {
        sync::lock(&self.tables).insert(node, at);
    }

    // How old the newest table is that `node` was seen to have.
    pub fn table_age(&self, node: NodeId, now: Instant) -> Option<Duration> {
        let tables = sync::lock(&self.tables);
        Some(now.saturating_duration_since(*tables.get(&node)?))
    }

    pub fn status(&self, workload: WorkloadId) -> Option<Status> {
        sync::lock(&self.statuses).get(&workload).cloned()
    }

    pub fn explain(&self, workload: WorkloadId, status: Status) {
        sync::lock(&self.statuses).insert(workload, status);
    }

    pub fn retain_statuses(&self, scaled: impl Fn(WorkloadId) -> bool) {
        sync::lock(&self.statuses).retain(|workload, _| scaled(*workload));
    }

    pub(crate) fn clear(&self) {
        sync::lock(&self.statuses).clear();
        sync::lock(&self.calls).clear();
        sync::lock(&self.usages).clear();
        sync::lock(&self.services).clear();
        sync::lock(&self.busy).clear();
        sync::lock(&self.tables).clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(run: u64, sequence: u64) -> Order {
        Order { run, sequence }
    }

    fn waiting(waiting: u32) -> Load {
        Load {
            waiting,
            ..Load::default()
        }
    }

    #[test]
    fn test_an_overtaken_report_changes_nothing_and_a_restarted_reporter_is_later() {
        let (loads, service, now) = (Loads::default(), WorkloadId::new(), Instant::now());
        let record = |order, load| loads.record(service, Reporter::Publisher, order, load, now);
        let seen = || loads.of(service)[&Reporter::Publisher].load.waiting;
        assert!(record(order(1, 7), waiting(3)));
        assert!(!record(order(1, 6), waiting(9)));
        assert_eq!(seen(), 3);
        assert!(record(order(2, 1), waiting(0)));
        assert_eq!(seen(), 0);
    }

    #[test]
    fn test_a_sandbox_is_idle_from_its_last_busy_report_or_from_when_it_was_first_heard() {
        let (loads, now) = (Loads::default(), Instant::now());
        let (first, second) = (AttemptId::new(), AttemptId::new());
        let wall = UnixMillis::from_ms(10_000);
        let reported = BTreeMap::from([(first, None), (second, Some(UnixMillis::from_ms(12_000)))]);
        loads.record_busy(&reported, wall, now);
        assert_eq!(loads.busy_at(first, now), Some(wall));
        assert_eq!(
            loads.busy_at(second, now),
            Some(UnixMillis::from_ms(12_000))
        );

        // A later report without a busy time keeps the last one.
        let later = UnixMillis::from_ms(20_000);
        loads.record_busy(&BTreeMap::from([(first, None)]), later, now);
        assert_eq!(loads.busy_at(first, now), Some(wall));
        loads.touch(first, later);
        assert_eq!(loads.busy_at(first, now), Some(later));
        assert_eq!(loads.busy_at(first, now + USAGE_TTL), None);
        assert_eq!(loads.busy_at(AttemptId::new(), now), None);
    }

    #[test]
    fn test_a_report_ages_and_stays_until_it_is_replaced() {
        let (loads, service, now) = (Loads::default(), WorkloadId::new(), Instant::now());
        loads.record(service, Reporter::Publisher, order(1, 1), waiting(2), now);
        let report = &loads.of(service)[&Reporter::Publisher];
        assert!(report.fresh(now));
        assert!(!report.fresh(now + REPORT_TTL));
        assert_eq!(report.load.total(), 2);
        loads.forget(service, Reporter::Publisher);
        assert!(loads.of(service).is_empty());
    }
}
