use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    time::{Duration, Instant},
};

use capsid_cluster_protocol::MAX_EXECUTION_BODY_BYTES;
use capsid_core::{IgnoreNotFound as _, len_u64, throttle::Every};
use capsid_durable_storage::Keys;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, ObservedState, VolumeId,
    cluster::WorkerSession,
    durable::{Activity, KeyAlarm},
    execution::Observation,
    load::{Calls, Shortage, Wakes},
    time::UnixMillis,
    volume::{State, Usage, Volume},
};
use capsid_protocol::{ContentDigest, reason};
use capsid_worker_journal::WorkerJournal;
use tokio::time;

use crate::{
    delivery::{Handles, Loop, RETRY_INTERVAL, Status, usage::UsageSampler},
    dispatch::{Changes, Reported, WorkerReport},
    polling::SessionWork,
    private_services::RouteTable,
};

const MAX_OBSERVATIONS: usize = 64;

// Leaves room in a request for the volumes beside the observations.
const MAX_OBSERVATION_BYTES: u64 = MAX_EXECUTION_BODY_BYTES / 2;

// Changes that no signal announced are noticed this late.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

// Between reports of private calls: at least, while they change, and at most.
const CALLS_INTERVAL: Duration = Duration::from_millis(250);

const CALLS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

// Requests through routes are counted this late.
const TRAFFIC_INTERVAL: Duration = Duration::from_secs(10);

// Requests to durable sandboxes, and when sandboxes that may sleep were busy,
// are counted this late; a sandbox's idle time is far longer.
const ACTIVITY_INTERVAL: Duration = Duration::from_secs(2);

// The sizes of durable shards, the requests their sandboxes took, and their
// commits are counted this late; the leader adds stored sizes to the meter
// once a minute.
const SHARDS_INTERVAL: Duration = Duration::from_secs(30);

// Where the shards of ledgers sequenced here stand, and their appends, are told
// this often. A claim or a release is told at once, since the lists of shards
// that sandboxes watch name the holders.
const LEDGERS_INTERVAL: Duration = Duration::from_secs(2);

// How full the volumes here are is told this late.
const VOLUMES_INTERVAL: Duration = Duration::from_secs(30);

// How often the leader hears of a shortage that lasts.
const SHORTAGE_INTERVAL: Duration = Duration::from_secs(1);

// Puts calls that come together into one report.
const SETTLE_INTERVAL: Duration = Duration::from_millis(20);

// The requests and alarms of durable sandboxes, which their shards hand out
// once. Whatever keeps the leader from taking them, such as the end of the
// session, puts them back.
struct Drained<'a> {
    keys: &'a Keys,

    durables: Vec<Activity>,

    alarms: Vec<KeyAlarm>,
}

impl<'a> Drained<'a> {
    fn take(keys: &'a Keys) -> Self {
        let (durables, alarms) = keys.report();
        Self {
            keys,
            durables,
            alarms,
        }
    }

    fn delivered(mut self) {
        self.durables.clear();
        self.alarms.clear();
    }
}

impl Drop for Drained<'_> {
    fn drop(&mut self) {
        self.keys.restore(&self.durables, &self.alarms);
    }
}

// Tells the leader what changed here as soon as it does.
pub(crate) struct Reports {
    handles: Handles,

    status: Status,

    // The volume facts that this session's leader has.
    volumes: Option<ContentDigest>,

    usage: UsageSampler,

    // The private calls that it last heard of, and when.
    sent: Option<(Calls, Instant)>,

    // The shortage of memory that it last heard of, and when.
    shortage: Option<(Shortage, Instant)>,

    traffic: Every,

    activity: Every,

    shards: Every,

    ledgers: Every,

    // Somebody claimed or released a shard that this worker sequences.
    claimed: bool,

    volume_usage: Every,
}

impl Reports {
    pub(crate) fn new(handles: Handles, status: Status) -> Self {
        Self {
            handles,
            status,
            volumes: None,
            usage: UsageSampler::default(),
            sent: None,
            shortage: None,
            traffic: Every::new(TRAFFIC_INTERVAL),
            activity: Every::new(ACTIVITY_INTERVAL),
            shards: Every::new(SHARDS_INTERVAL),
            ledgers: Every::new(LEDGERS_INTERVAL),
            claimed: false,
            volume_usage: Every::new(VOLUMES_INTERVAL),
        }
    }

    // The private calls, if the leader should hear of them now.
    fn calls(&self) -> Result<Option<Calls>> {
        let Handles {
            root,
            calls,
            shares,
            sleepers,
            ..
        } = &self.handles;
        let table = RouteTable::load(root)?;
        let mut calls = calls.report(table.as_ref(), &shares.current());
        for (instance, waiting) in sleepers.waiting() {
            *calls.waiting.entry(Wakes::Instance(instance)).or_default() += waiting;
        }

        let due = self.sent.as_ref().is_none_or(|(sent, at)| {
            let age = at.elapsed();
            calls.waiting != sent.waiting
                || calls != *sent && age >= CALLS_INTERVAL
                || calls != Calls::default() && age >= CALLS_HEARTBEAT_INTERVAL
        });
        Ok(due.then_some(calls))
    }

    // What sandboxes lack of memory, if the leader should hear of it now.
    fn shortage(&self) -> Option<Shortage> {
        let shortage = self.handles.shortage.borrow().clone();
        let due = self.shortage.as_ref().is_none_or(|(sent, at)| {
            shortage.stalled != sent.stalled
                || (shortage.missing_mib == 0) != (sent.missing_mib == 0)
                || shortage != Shortage::default() && at.elapsed() >= SHORTAGE_INTERVAL
        });
        due.then_some(shortage)
    }

    // Sends what the leader doesn't know yet, and answers whether there was any.
    async fn send(&mut self, session: WorkerSession) -> Result<bool> {
        let calls = self.calls()?;
        let Handles {
            root,
            link,
            shares,
            shards,
            ledgers,
            ..
        } = &self.handles;
        let faults = self.handles.calls.faults();
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let instances = journal.list_execution_instances()?;
        // A worker that never accepted a volume snapshot has no facts to report.
        let facts = journal.volume_report()?;
        let digest = ContentDigest::of(&serde_json::to_vec(&facts)?);
        let volumes = facts.digest.is_some() && self.volumes.as_ref() != Some(&digest);
        let volume_usage = if self.volume_usage.due() {
            volume_usage(root, &facts.volumes)?
        } else {
            BTreeMap::new()
        };
        let mut changes = Changes {
            observations: batch(reportable(root, journal.list_execution_observations()?)?)?,
            volumes: volumes.then_some(facts),
            volume_usage,
            calls,
            shortage: self.shortage(),
            shards_settled: shards.settled(),
            ledgers_settled: ledgers.settled(),
            ledgers_stopped: ledgers.stopped(),
            ..Changes::default()
        };
        if self.usage.due() {
            changes.usage =
                Some(self.usage.sample(root, &instances)?).filter(|usage| !usage.is_empty());
        }

        if self.traffic.due() {
            changes.traffic = shares.traffic.batch();
        }

        if self.shards.due() {
            changes.shards = shards.report().await?;
        }

        if self.ledgers.due() || mem::take(&mut self.claimed) {
            changes.ledgers = ledgers.report();
            changes.faults = faults.report();
        }

        let mut drained = None;
        if self.activity.due() {
            let taken = drained.insert(Drained::take(shards.keys()));
            changes.durables.clone_from(&taken.durables);
            changes.alarms.clone_from(&taken.alarms);
            changes.busy = busy(root, &instances, &self.handles.shortage.borrow())?;
            changes.images =
                Some(self.handles.images.prepared()?).filter(|images| !images.is_empty());
        }

        if changes == Changes::default() {
            return Ok(false);
        }

        let request = WorkerReport {
            session,
            receipt: journal.get_execution_receipt()?,
            changes,
        };
        let reported = link.call(&request).await?;
        if let Some(drained) = drained {
            drained.delivered();
        }

        if reported.session != session {
            return Err(Error::invalid(
                "report reply belongs to another worker session",
            ));
        }

        let changes = &request.changes;
        if let Some(traffic) = &changes.traffic {
            shares.traffic.counted(traffic.sequence);
        }

        if let Some(report) = &changes.shards {
            shards.reported(report.sequence);
        }

        if let Some(report) = &changes.ledgers {
            ledgers.reported(report.sequence);
        }

        faults.reported(&changes.faults);
        if volumes {
            self.volumes = Some(digest);
        }

        if let Some(calls) = &changes.calls {
            self.sent = Some((calls.clone(), Instant::now()));
        }

        if let Some(shortage) = &changes.shortage {
            self.shortage = Some((shortage.clone(), Instant::now()));
        }

        acknowledge(&mut journal, &changes.observations, &reported)?;
        Ok(true)
    }
}

// What the sandboxes that mount the volumes here, or did, last said of them.
fn volume_usage(root: &StateRoot, volumes: &[Volume]) -> Result<BTreeMap<VolumeId, Usage>> {
    let mut found = BTreeMap::new();
    for volume in volumes.iter().filter(|volume| volume.state == State::Ready) {
        let usage = capsid_host::read_json_optional(&root.volume(volume.id).usage())?;
        found.extend(usage.map(|usage| (volume.id, usage)));
    }
    Ok(found)
}

fn reportable(root: &StateRoot, mut outbox: Vec<Observation>) -> Result<Vec<Observation>> {
    let mut withheld = BTreeSet::new();
    for observation in &outbox {
        let attempt = observation.instance.attempt;
        if observation.lease.is_some() && fault::blocked(root, "lease_unreported", attempt)? {
            withheld.insert(attempt);
        }
    }

    outbox.retain(|observation| !withheld.contains(&observation.instance.attempt));
    Ok(outbox)
}

// As many of the oldest as fit into one report.
pub(crate) fn batch(outbox: Vec<Observation>) -> Result<Vec<Observation>> {
    let (mut batch, mut bytes) = (Vec::new(), 0);
    for observation in outbox.into_iter().take(MAX_OBSERVATIONS) {
        bytes += len_u64(serde_json::to_vec(&observation)?.len());
        if bytes > MAX_OBSERVATION_BYTES && !batch.is_empty() {
            break;
        }

        batch.push(observation);
    }
    Ok(batch)
}

pub(crate) fn acknowledge(
    journal: &mut WorkerJournal,
    sent: &[Observation],
    reported: &Reported,
) -> Result<()> {
    for ack in &reported.acknowledged {
        if !sent.iter().any(|observation| {
            observation.instance.id == ack.instance
                && observation.instance.attempt == ack.attempt
                && observation.sequence == ack.sequence
        }) {
            return Err(Error::invalid(
                "controller acknowledged a different execution observation",
            ));
        }

        journal.acknowledge_execution(ack.instance, ack.attempt, ack.sequence)?;
    }

    for refusal in &reported.refused {
        journal.defer_observation(refusal.instance)?;
    }

    match reported.refused.first() {
        Some(refusal) => Err(Error::conflict(format!(
            "the controller refused an observation of instance {}: {}",
            refusal.instance,
            reason::truncate(&refusal.reason)
        ))),
        None => Ok(()),
    }
}

impl SessionWork<WorkerSession> for Reports {
    async fn poll(&mut self, session: WorkerSession) {
        let changed = self.handles.signals.watch_changes();
        let mut calls = self.handles.calls.watch();
        let mut held = self.handles.sleepers.watch();
        let mut shortage = self.handles.shortage.clone();
        shortage.mark_unchanged();
        let sent = self.send(session).await;
        self.status.update(Loop::Reports, sent.as_ref().err());
        match sent {
            Ok(true) => {}
            Ok(false) => {
                tokio::select! {
                    () = time::sleep(CHECK_INTERVAL) => {}
                    () = changed.wait() => {}
                    _ = calls.changed() => time::sleep(SETTLE_INTERVAL).await,
                    _ = held.changed() => {}
                    _ = shortage.changed() => {}
                    () = self.handles.ledgers.claimed() => self.claimed = true,
                }
            }
            Err(_) => time::sleep(RETRY_INTERVAL).await,
        }
    }

    async fn reset(&mut self) {
        self.volumes = None;
        self.sent = None;
        self.shortage = None;
    }
}

// The running sandboxes here that may sleep, with when each was last busy;
// None when there are none. One that stands still can't say that it is.
fn busy(
    root: &StateRoot,
    instances: &[Instance],
    shortage: &Shortage,
) -> Result<Option<BTreeMap<AttemptId, Option<UnixMillis>>>> {
    let mut busy = BTreeMap::new();
    for instance in instances {
        if !instance.spec.may_sleep() || !matches!(instance.observed, ObservedState::Running { .. })
        {
            continue;
        }

        let at = if shortage.stalled.contains_key(&instance.attempt) {
            Some(UnixMillis::now())
        } else {
            capsid_host::read_json(&root.attempt(instance.attempt).busy()).ignore_not_found()?
        };
        busy.insert(instance.attempt, at);
    }
    Ok((!busy.is_empty()).then_some(busy))
}
