use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Mutex,
    time::{Duration, Instant},
};

use capsid_core::sync;
use capsid_model::{
    AttemptId, LedgerId, NodeId, VolumeId, WorkloadId,
    autoscale::Status,
    egress,
    image::RuntimeImage,
    load::{Calls, Load, PreparedImage, Reporter, Shortage, Usage, Wakes},
    time::UnixMillis,
    volume,
};
use capsid_protocol::ContentDigest;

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

// How long what an attempt reached is known after its last report.
const EGRESS_TTL: Duration = Duration::from_hours(1);

type Usages = (BTreeMap<AttemptId, Usage>, Instant);

// When a sandbox that may sleep was last busy: what its worker reported, or
// when this leader first heard of the attempt, and when it last heard. `since`
// is when it first did, or when the sandbox last failed to sleep.
#[derive(Debug, Clone, Copy)]
struct Busy {
    at: UnixMillis,

    since: Instant,

    heard: Instant,
}

// How long a replica that asked for its shards of a ledger counts as alive.
const ASK_TTL: Duration = Duration::from_secs(10);

// Longer than a replica that no longer asks keeps its shards.
const ASK_MEMORY_TTL: Duration = Duration::from_mins(1);

type Asker = (AttemptId, LedgerId);

// The last question of a replica for its shards.
#[derive(Debug)]
struct Ask {
    ready: BTreeSet<u32>,

    // When it asked, by the clock of its host.
    asked_ms: u64,

    at: Instant,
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

    // What the sandboxes on each worker lack of memory.
    shortages: Mutex<HashMap<NodeId, (Shortage, Instant)>>,

    // The images that each worker got ready ahead of an instance.
    images: Mutex<HashMap<NodeId, (Vec<PreparedImage>, Instant)>>,

    egress: Mutex<HashMap<AttemptId, Egress>>,

    // How full the volumes on each worker are.
    volumes: Mutex<HashMap<NodeId, BTreeMap<VolumeId, volume::Usage>>>,

    // When each worker last had the table of routes that this leader gives it.
    tables: Mutex<HashMap<NodeId, Instant>>,

    asks: Mutex<HashMap<Asker, Ask>>,
}

// What an attempt under an egress policy last said through its helper.
#[derive(Debug)]
struct Egress {
    // The version of the terms that it has.
    terms: Option<ContentDigest>,

    seen: egress::Status,

    heard: Instant,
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
                since: at,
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
            known.since = Instant::now();
        }
    }

    // How long this leader has known `attempt` to run, or since a failed sleep.
    pub fn awake_for(&self, attempt: AttemptId, now: Instant) -> Duration {
        sync::lock(&self.busy)
            .get(&attempt)
            .map_or(Duration::ZERO, |known| {
                now.saturating_duration_since(known.since)
            })
    }

    pub fn record_shortage(&self, node: NodeId, shortage: Shortage, at: Instant) {
        sync::lock(&self.shortages).insert(node, (shortage, at));
    }

    // Nothing is short on a worker that hasn't said so lately.
    pub fn shortage(&self, node: NodeId, now: Instant) -> Shortage {
        sync::lock(&self.shortages)
            .get(&node)
            .filter(|(_, at)| now.saturating_duration_since(*at) < REPORT_TTL)
            .map_or_default(|(shortage, _)| shortage.clone())
    }

    pub fn record_volumes(&self, node: NodeId, usage: BTreeMap<VolumeId, volume::Usage>) {
        sync::lock(&self.volumes).insert(node, usage);
    }

    // What the worker of a volume last said of it, however long ago.
    pub fn volume(&self, node: NodeId, volume: VolumeId) -> Option<volume::Usage> {
        sync::lock(&self.volumes).get(&node)?.get(&volume).copied()
    }

    pub fn record_images(&self, node: NodeId, images: Vec<PreparedImage>, at: Instant) {
        sync::lock(&self.images).insert(node, (images, at));
    }

    // What `node` said lately of an image that it is to get ready.
    pub fn prepared_image(
        &self,
        node: NodeId,
        image: &RuntimeImage,
        now: Instant,
    ) -> Option<PreparedImage> {
        let images = sync::lock(&self.images);
        let (images, at) = images.get(&node)?;
        (now.saturating_duration_since(*at) < REPORT_TTL)
            .then(|| images.iter().find(|prepared| prepared.image == *image))
            .flatten()
            .cloned()
    }

    // When `attempt` was last busy; None when its worker hasn't reported it
    // lately, so a sandbox whose worker went quiet never sleeps.
    pub fn busy_at(&self, attempt: AttemptId, now: Instant) -> Option<UnixMillis> {
        let busy = sync::lock(&self.busy);
        let known = busy.get(&attempt)?;
        (now.saturating_duration_since(known.heard) < USAGE_TTL).then_some(known.at)
    }

    // False if nothing is known of what the attempt reached.
    pub fn record_egress(
        &self,
        attempt: AttemptId,
        terms: Option<ContentDigest>,
        seen: Option<egress::Status>,
        at: Instant,
    ) -> bool {
        let mut egress = sync::lock(&self.egress);
        if let Some(seen) = seen {
            egress.retain(|_, known| at.saturating_duration_since(known.heard) < EGRESS_TTL);
            egress.insert(
                attempt,
                Egress {
                    terms,
                    seen,
                    heard: at,
                },
            );
            return true;
        }

        let Some(known) = egress.get_mut(&attempt) else {
            return false;
        };
        known.terms = terms;
        known.heard = at;
        true
    }

    pub fn egress_terms(&self, attempt: AttemptId) -> Option<ContentDigest> {
        sync::lock(&self.egress).get(&attempt)?.terms.clone()
    }

    pub fn egress(&self, attempt: AttemptId) -> Option<egress::Status> {
        let egress = sync::lock(&self.egress);
        Some(egress.get(&attempt)?.seen.clone())
    }

    pub fn record_table(&self, node: NodeId, at: Instant) {
        sync::lock(&self.tables).insert(node, at);
    }

    // How old the newest table is that `node` was seen to have.
    pub fn table_age(&self, node: NodeId, now: Instant) -> Option<Duration> {
        let tables = sync::lock(&self.tables);
        Some(now.saturating_duration_since(*tables.get(&node)?))
    }

    // Takes a question that `asker` asked `asked_ms` after its host started. One
    // that waits for its answer is heard again and again, and counts once.
    pub fn record_ask(&self, asker: Asker, ready: &BTreeSet<u32>, asked_ms: u64, at: Instant) {
        let mut asks = sync::lock(&self.asks);
        if asks
            .get(&asker)
            .is_some_and(|known| known.asked_ms >= asked_ms)
        {
            return;
        }

        asks.retain(|_, known| at.saturating_duration_since(known.at) < ASK_MEMORY_TTL);
        asks.insert(
            asker,
            Ask {
                ready: ready.clone(),
                asked_ms,
                at,
            },
        );
    }

    // Gives one that has shards the time to ask this leader, which may be new.
    pub fn expect_ask(&self, asker: Asker, at: Instant) {
        sync::lock(&self.asks).entry(asker).or_insert(Ask {
            ready: BTreeSet::new(),
            asked_ms: 0,
            at,
        });
    }

    // The shards that `asker` has the state of, if it asked lately.
    pub fn asked(&self, asker: Asker, now: Instant) -> Option<BTreeSet<u32>> {
        sync::lock(&self.asks)
            .get(&asker)
            .filter(|ask| now.saturating_duration_since(ask.at) < ASK_TTL)
            .map(|ask| ask.ready.clone())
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
        sync::lock(&self.shortages).clear();
        sync::lock(&self.images).clear();
        sync::lock(&self.egress).clear();
        sync::lock(&self.tables).clear();
        sync::lock(&self.asks).clear();
    }
}
