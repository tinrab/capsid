use std::{
    future,
    pin::pin,
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport as _, millis};
use capsid_history as history;
use capsid_model::{FaultId, InstanceId, fault::Fault};
use tokio::time;

use crate::{
    api::Api,
    clients::Database,
    error::{Error, Result},
    report::{Hit, Splitting, Taken},
    steps::{Action, Kind, Step, Target},
    subject::Subject,
};

// How long the database may take to serve again after a fault is over.
const RECOVERY_TIMEOUT: Duration = Duration::from_mins(1);

const RECOVERY_INTERVAL: Duration = Duration::from_millis(100);

// How much later than its time a fault may end before the check ends it.
const END_GRACE: Duration = Duration::from_secs(10);

const END_INTERVAL: Duration = Duration::from_millis(500);

const HOLDER_INTERVAL: Duration = Duration::from_millis(500);

// Workers report how often a fault took effect every few seconds.
const REPORT_DELAY: Duration = Duration::from_secs(5);

// Runs the steps one after another, each once the database recovered from the
// one before.
pub(crate) struct Nemesis<'r> {
    pub(crate) api: &'r Api<'r>,

    pub(crate) database: &'r Database<'r>,

    pub(crate) subject: &'r Subject,

    pub(crate) say: &'r dyn Fn(&str),
}

// What a step does while it lasts.
#[derive(Default)]
struct Running {
    hits: Vec<Hit>,

    // One for each replica that it hits.
    faults: Vec<Fault>,

    refused: Option<String>,

    // The shard that lost its holder, and which one that was.
    deposed: Option<(u32, InstanceId)>,
}

impl Nemesis<'_> {
    // Answers what each step did, and why the database is stuck, if it is.
    pub(crate) async fn run(&self, steps: &[Step]) -> Result<(Vec<Taken>, Option<String>)> {
        let mut taken = Vec::new();
        for (number, step) in (1..).zip(steps) {
            time::sleep(Duration::from_millis(step.quiet_ms)).await;
            let done = self.take(number, step).await?;
            taken.push(done);
            if let Some(stuck) = self.recover(&mut taken, number).await? {
                return Ok((taken, Some(stuck)));
            }
        }
        Ok((taken, None))
    }

    async fn take(&self, number: u32, step: &Step) -> Result<Taken> {
        // A split is in the middle of a fault, or shortly before one that is
        // over at once.
        let split_ms = step.split_ms.unwrap_or_default();
        let (lead_ms, wait_ms) = if step.action.momentary() {
            (split_ms, 0)
        } else {
            (0, split_ms)
        };
        let splitting = async {
            if step.split_ms.is_none() {
                return Ok(None);
            }

            time::sleep(Duration::from_millis(wait_ms)).await;
            let refused = self.database.split(number).await?;
            match &refused {
                Some(reason) => (self.say)(&format!("step {number}: no split: {reason}")),
                None => (self.say)(&format!("step {number}: a shard was split")),
            }
            Ok(Some(Splitting { refused }))
        };
        let injecting = async {
            time::sleep(Duration::from_millis(lead_ms)).await;
            self.inject(number, step).await
        };
        let (split, mut taken) = tokio::try_join!(splitting, injecting)?;
        taken.split = split;
        Ok(taken)
    }

    async fn inject(&self, number: u32, step: &Step) -> Result<Taken> {
        let running = self.start(number, step).await;
        let kind = step.action.kind();
        let target = step
            .action
            .target()
            .map_or_else(|| "ledger".to_owned(), |target| target.to_string());
        let hit = (!running.hits.is_empty()).then(|| {
            let hits: Vec<_> = running.hits.iter().map(ToString::to_string).collect();
            hits.join(", ")
        });
        let line = history::Step {
            step: number,
            kind: kind.to_string(),
            target: target.clone(),
            hit: hit.clone(),
        };
        let recorder = &self.database.recorder;
        let started = recorder.step(history::Function::Start, &line)?;
        let what = hit.map_or_default(|hit| format!(", {hit}"));
        match &running.refused {
            Some(reason) => (self.say)(&format!(
                "step {number}: no {kind} of {target}{what}: {reason}"
            )),
            None => (self.say)(&format!("step {number}: {kind} of {target}{what}")),
        }

        let mut claim_moved = false;
        if !running.faults.is_empty() {
            let mut lasting = pin!(async {
                time::sleep(Duration::from_millis(step.duration_ms)).await;
                for fault in &running.faults {
                    self.settle(fault.id).await?;
                }
                Ok::<_, Error>(())
            });
            tokio::select! {
                settled = &mut lasting => settled?,
                moved = self.claim_moves(running.deposed) => {
                    moved?;
                    claim_moved = true;
                    lasting.await?;
                }
            }
        }

        let ended = recorder.step(history::Function::Stop, &line)?;
        Ok(Taken {
            step: number,
            asked: step.clone(),
            hits: running.hits,
            faults: running.faults.iter().map(|fault| fault.id).collect(),
            refused: running.refused,
            started_ms: millis(started),
            ended_ms: millis(ended),
            recovered_ms: None,
            effects: None,
            claim_moved,
            split: None,
        })
    }

    // A step that Capsid refuses is one that hit nothing, and the check goes
    // on.
    async fn start(&self, number: u32, step: &Step) -> Running {
        let mut running = Running::default();
        if let Err(error) = self.try_start(number, step, &mut running).await {
            running.refused = Some(error.report().to_string());
        }
        running
    }

    async fn try_start(&self, number: u32, step: &Step, running: &mut Running) -> Result<()> {
        let (shard, holder) = match &self.subject.ledger {
            Some(ledger) => {
                let shard = self.api.shard(ledger, number).await?;
                (shard, self.api.holder(ledger, shard).await?)
            }
            None => (0, None),
        };
        let replicas = self.api.replicas(&self.subject.workload).await?;
        let hit = |ordinal: u16| Hit {
            replica: ordinal,
            holder: holder.is_some()
                && replicas
                    .iter()
                    .any(|(number, instance)| *number == ordinal && Some(instance.id) == holder),
        };
        running.hits = match step.action.target() {
            Some(Target::Holder) => replicas
                .iter()
                .map(|(ordinal, _)| hit(*ordinal))
                .filter(|hit| hit.holder)
                .collect(),
            Some(Target::Replica(ordinal)) => vec![hit(ordinal)],
            Some(Target::All) => (0..self.subject.replicas).map(hit).collect(),
            Some(Target::Follower) | None => Vec::new(),
        };
        if step.action.target() == Some(Target::Holder) && running.hits.is_empty() {
            running.refused = Some(format!("nobody holds the claim of shard {shard}"));
            return Ok(());
        }

        // The follower and a ledger have no number.
        let ordinals = if running.hits.is_empty() {
            vec![0]
        } else {
            running.hits.iter().map(|hit| hit.replica).collect()
        };
        for ordinal in ordinals {
            let fault = step.fault(self.subject, ordinal, shard)?;
            running.faults.push(self.api.inject(fault).await?);
        }

        if let (Action::TakeClaim, Some(ledger)) = (&step.action, &self.subject.ledger) {
            self.api.take_claim(ledger, shard).await?;
            running.deposed = holder.map(|holder| (shard, holder));
        }
        Ok(())
    }

    // Waits until another has the claim. One that comes back may get the shard
    // again soon, so the end of the step is too late to look.
    async fn claim_moves(&self, deposed: Option<(u32, InstanceId)>) -> Result<()> {
        let (Some((shard, deposed)), Some(ledger)) = (deposed, &self.subject.ledger) else {
            return future::pending().await;
        };
        loop {
            let holder = self.api.holder(ledger, shard).await?;
            if holder.is_some_and(|holder| holder != deposed) {
                return Ok(());
            }

            time::sleep(HOLDER_INTERVAL).await;
        }
    }

    // Waits for the fault's end, and ends it if it is late.
    async fn settle(&self, fault: FaultId) -> Result<Fault> {
        let late = Instant::now() + END_GRACE;
        loop {
            let current = self.api.fault(fault).await?;
            if !current.active() {
                return Ok(current);
            }

            if Instant::now() >= late {
                return self.api.end(fault).await;
            }

            time::sleep(END_INTERVAL).await;
        }
    }

    // Waits until every replica answers a read and one takes a write that
    // began after the last step, and otherwise says what is missing.
    async fn recover(&self, taken: &mut [Taken], number: u32) -> Result<Option<String>> {
        let database = self.database;
        let since = database.recorder.elapsed();
        let started = Instant::now();
        while let Some(missing) = database.unserved(since) {
            if started.elapsed() >= RECOVERY_TIMEOUT {
                return Ok(Some(format!(
                    "{missing} in {} s after step {number}",
                    RECOVERY_TIMEOUT.as_secs()
                )));
            }

            time::sleep(RECOVERY_INTERVAL).await;
            // A replica with a new volume is another instance.
            let replicas = self.api.replicas(&self.subject.workload).await?;
            for (ordinal, instance) in replicas {
                if let Some(replica) = database.replicas.get(usize::from(ordinal)) {
                    replica.address.lead_to(instance.id);
                }
            }
        }

        if let Some(last) = taken.last_mut() {
            last.recovered_ms = Some(millis(started.elapsed()));
        }
        Ok(None)
    }

    // How often the faults of calls took effect, once the workers said so.
    pub(crate) async fn count_effects(&self, taken: &mut [Taken]) -> Result<()> {
        time::sleep(REPORT_DELAY).await;
        for step in taken {
            let counted = matches!(
                step.asked.action.kind(),
                Kind::Partition
                    | Kind::Delay
                    | Kind::ApiPartition
                    | Kind::ApiDelay
                    | Kind::LostAnswers
                    | Kind::TakeClaim
            );
            // None of these hits several replicas.
            if let Some(fault) = step.faults.first().filter(|_| counted) {
                step.effects = Some(self.api.fault(*fault).await?.effects.values().sum());
            }
        }
        Ok(())
    }
}
