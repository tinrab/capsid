use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use capsid_cluster_protocol::MAX_EXECUTION_BODY_BYTES;
use capsid_core::{IgnoreNotFound as _, len_u64};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_ledger_storage::Ledgers;
use capsid_membership::MemberLink;
use capsid_model::{
    AttemptId, Instance, ObservedState,
    cluster::WorkerSession,
    execution::Observation,
    load::{Calls, Wakes},
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, reason};
use capsid_worker::Sleepers;
use capsid_worker_journal::WorkerJournal;
use tokio::time;

use crate::{
    delivery::{Loop, RETRY_INTERVAL, Routed, Status, usage::UsageSampler},
    dispatch::{Reported, WorkerReport},
    edge::Shares,
    enrolled::Signals,
    polling::SessionWork,
    private_calls::CallCounter,
    private_services::RouteTable,
};

const MAX_OBSERVATIONS: usize = 64;

// Leaves room in a request for the volumes beside the observations.
const MAX_OBSERVATION_BYTES: u64 = MAX_EXECUTION_BODY_BYTES / 2;

// Changes that no signal announced are noticed this late.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

// Between reports of private calls: at least, while they change, and at most.
const CALLS_INTERVAL: Duration = Duration::from_millis(250);
const CALLS_HEARTBEAT: Duration = Duration::from_secs(2);

// Requests through routes are counted this late.
const TRAFFIC_INTERVAL: Duration = Duration::from_secs(10);

// Requests to durable sandboxes, and when sandboxes that may sleep were busy,
// are counted this late; a sandbox's idle time is far longer.
const ACTIVITY_INTERVAL: Duration = Duration::from_secs(2);

// The sizes of durable shards, the requests their sandboxes took, and their
// commits are counted this late; the leader adds stored sizes to the meter
// once a minute.
const SHARDS_INTERVAL: Duration = Duration::from_secs(30);

// Where the ledgers sequenced here stand, and their appends, are told this
// often. Routes show the holder of a ledger's claim from these reports, so
// another sandbox that waits for the holder to stop sees it within this.
const LEDGERS_INTERVAL: Duration = Duration::from_secs(2);

// Puts calls that come together into one report.
const SETTLE_INTERVAL: Duration = Duration::from_millis(20);

// Tells the leader what changed here as soon as it does.
pub(crate) struct Reports {
    root: StateRoot,
    link: MemberLink,
    signals: Signals,
    status: Status,
    calls: CallCounter,
    shares: Shares,
    shards: Shards,
    ledgers: Ledgers,
    sleepers: Sleepers,
    // The volume facts that this session's leader has.
    volumes: Option<ContentDigest>,
    usage: UsageSampler,
    // The private calls that it last heard of, and when.
    sent: Option<(Calls, Instant)>,
    metered: Instant,
    // When it last told the leader of the requests to durable sandboxes.
    counted: Instant,
    // When it last told the leader what its durable shards hold.
    measured: Instant,
    // When it last told the leader where its ledgers stand.
    ledgered: Instant,
}

impl Reports {
    pub(crate) fn new(
        root: StateRoot,
        link: MemberLink,
        signals: Signals,
        calls: CallCounter,
        shares: Shares,
        Routed {
            shards,
            ledgers,
            sleepers,
        }: Routed,
        status: Status,
    ) -> Self {
        Self {
            root,
            link,
            signals,
            status,
            calls,
            shares,
            shards,
            ledgers,
            sleepers,
            volumes: None,
            usage: UsageSampler::default(),
            sent: None,
            metered: Instant::now(),
            counted: Instant::now(),
            measured: Instant::now(),
            ledgered: Instant::now(),
        }
    }

    // The private calls, if the leader should hear of them now.
    fn calls(&self) -> Result<Option<Calls>> {
        let table = RouteTable::load(&self.root)?;
        let mut calls = self.calls.report(table.as_ref(), &self.shares.current());
        for (instance, waiting) in self.sleepers.waiting() {
            *calls.waiting.entry(Wakes::Instance(instance)).or_default() += waiting;
        }

        let due = self.sent.as_ref().is_none_or(|(sent, at)| {
            let age = at.elapsed();
            calls.waiting != sent.waiting
                || calls != *sent && age >= CALLS_INTERVAL
                || calls != Calls::default() && age >= CALLS_HEARTBEAT
        });
        Ok(due.then_some(calls))
    }

    // Sends what the leader doesn't know yet, and answers whether there was any.
    async fn send(&mut self, session: WorkerSession) -> Result<bool> {
        let mut journal = WorkerJournal::open(&self.root.worker_db())?;
        let observations = batch(reportable(
            &self.root,
            journal.list_execution_observations()?,
        )?)?;
        // A worker that never accepted a volume snapshot has no facts to report.
        let facts = journal.volume_report()?;
        let digest = ContentDigest::of(&serde_json::to_vec(&facts)?);
        let volumes = facts.digest.is_some() && self.volumes.as_ref() != Some(&digest);
        let calls = self.calls()?;
        let usage = if self.usage.due() {
            let instances = journal.list_execution_instances()?;
            Some(self.usage.sample(&self.root, &instances)?).filter(|usage| !usage.is_empty())
        } else {
            None
        };
        let traffic = if self.metered.elapsed() >= TRAFFIC_INTERVAL {
            self.shares.traffic.batch()
        } else {
            None
        };
        let shards_settled = self.shards.settled();
        let shards = if self.measured.elapsed() >= SHARDS_INTERVAL {
            self.shards.report().await?
        } else {
            None
        };
        let ledgers_settled = self.ledgers.settled();
        let ledgers = if self.ledgered.elapsed() >= LEDGERS_INTERVAL {
            self.ledgers.report()
        } else {
            None
        };
        let (durables, alarms, busy) = if self.counted.elapsed() >= ACTIVITY_INTERVAL {
            self.counted = Instant::now();
            let (durables, alarms) = self.shards.keys().report();
            let instances = journal.list_execution_instances()?;
            (durables, alarms, busy(&self.root, &instances)?)
        } else {
            (Vec::new(), Vec::new(), None)
        };
        if observations.is_empty()
            && !volumes
            && calls.is_none()
            && usage.is_none()
            && traffic.is_none()
            && shards_settled.is_empty()
            && durables.is_empty()
            && alarms.is_empty()
            && shards.is_none()
            && ledgers_settled.is_empty()
            && ledgers.is_none()
            && busy.is_none()
        {
            return Ok(false);
        }

        let request = WorkerReport {
            session,
            receipt: journal.get_execution_receipt()?,
            observations,
            volumes: volumes.then_some(facts),
            calls,
            usage,
            traffic,
            shards_settled,
            durables,
            alarms,
            shards,
            ledgers_settled,
            ledgers,
            busy,
        };
        let reported = match self.link.call(&request).await {
            Ok(reported) => reported,
            Err(error) => {
                self.shards
                    .keys()
                    .restore(&request.durables, &request.alarms);
                return Err(error);
            }
        };
        if reported.session != session {
            return Err(Error::invalid(
                "report reply belongs to another worker session",
            ));
        }

        if let Some(traffic) = &request.traffic {
            self.shares.traffic.counted(traffic.sequence);
            self.metered = Instant::now();
        }

        if let Some(shards) = &request.shards {
            self.shards.reported(shards.sequence);
            self.measured = Instant::now();
        }

        if let Some(ledgers) = &request.ledgers {
            self.ledgers.reported(ledgers.sequence);
            self.ledgered = Instant::now();
        }

        if volumes {
            self.volumes = Some(digest);
        }

        if let Some(calls) = &request.calls {
            self.sent = Some((calls.clone(), Instant::now()));
        }

        acknowledge(&mut journal, &request.observations, &reported)?;
        match reported.refused.first() {
            Some(refusal) => Err(Error::conflict(format!(
                "the controller refused an observation of instance {}: {}",
                refusal.instance,
                reason::truncate(&refusal.reason)
            ))),
            None => Ok(true),
        }
    }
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

fn batch(outbox: Vec<Observation>) -> Result<Vec<Observation>> {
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

fn acknowledge(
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
    Ok(())
}

impl SessionWork<WorkerSession> for Reports {
    async fn poll(&mut self, session: WorkerSession) {
        let changed = self.signals.watch_changes();
        let mut calls = self.calls.watch();
        let mut held = self.sleepers.watch();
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
                }
            }
            Err(_) => time::sleep(RETRY_INTERVAL).await,
        }
    }

    async fn reset(&mut self) {
        self.volumes = None;
        self.sent = None;
    }
}

// The running sandboxes here that may sleep, with when each was last busy;
// None when there are none.
fn busy(
    root: &StateRoot,
    instances: &[Instance],
) -> Result<Option<BTreeMap<AttemptId, Option<UnixMillis>>>> {
    let mut busy = BTreeMap::new();
    for instance in instances {
        if instance.spec.sleep_after_ms.is_none()
            || !matches!(instance.observed, ObservedState::Running { .. })
        {
            continue;
        }

        let at: Option<UnixMillis> =
            capsid_host::read_json(&root.attempt(instance.attempt).busy()).ignore_not_found()?;
        busy.insert(instance.attempt, at);
    }
    Ok((!busy.is_empty()).then_some(busy))
}
