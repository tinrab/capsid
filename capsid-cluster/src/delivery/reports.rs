use std::{collections::BTreeSet, time::Duration};

use capsid_cluster_protocol::EXECUTION_BODY_LIMIT;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_membership::MemberLink;
use capsid_model::{cluster::WorkerSession, execution::Observation};
use capsid_protocol::{ContentDigest, reason};
use capsid_worker_journal::WorkerJournal;
use tokio::time;

use crate::{
    delivery::{Loop, RETRY_INTERVAL, Status},
    dispatch::{Reported, WorkerReport},
    enrolled::Signals,
    polling::SessionWork,
};

const MAX_OBSERVATIONS: usize = 64;

// Leaves room in a request for the volumes beside the observations.
const MAX_OBSERVATION_BYTES: usize = EXECUTION_BODY_LIMIT / 2;

// Changes that no signal announced are noticed this late.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

// Tells the leader what changed here as soon as it does.
pub(crate) struct Reports {
    root: StateRoot,
    link: MemberLink,
    signals: Signals,
    status: Status,
    // The volume facts that this session's leader has.
    volumes: Option<ContentDigest>,
}

impl Reports {
    pub(crate) fn new(root: StateRoot, link: MemberLink, signals: Signals, status: Status) -> Self {
        Self {
            root,
            link,
            signals,
            status,
            volumes: None,
        }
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
        if observations.is_empty() && !volumes {
            return Ok(false);
        }

        let request = WorkerReport {
            session,
            receipt: journal.get_execution_receipt()?,
            observations,
            volumes: volumes.then_some(facts),
        };
        let reported = self.link.call(&request).await?;
        if reported.session != session {
            return Err(Error::invalid(
                "report reply belongs to another worker session",
            ));
        }

        if volumes {
            self.volumes = Some(digest);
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
        bytes += serde_json::to_vec(&observation)?.len();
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
        let sent = self.send(session).await;
        self.status.update(Loop::Reports, sent.as_ref().err());
        match sent {
            Ok(true) => {}
            Ok(false) => {
                let _ = time::timeout(CHECK_INTERVAL, changed.wait()).await;
            }
            Err(_) => time::sleep(RETRY_INTERVAL).await,
        }
    }

    async fn reset(&mut self) {
        self.volumes = None;
    }
}
