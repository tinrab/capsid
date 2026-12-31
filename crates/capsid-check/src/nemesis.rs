use std::time::{Duration, Instant};

use capsid_core::{ErrorReport as _, millis};
use capsid_history as history;
use capsid_model::{FaultId, InstanceId, fault::Fault};
use tokio::time;

use crate::{
    api::Api,
    clients::Database,
    error::Result,
    report::{Hit, Taken},
    steps::{Action, Kind, Step, Target},
    subject::Subject,
};

// How long the database may take to serve again after a fault is over.
const RECOVERY_TIMEOUT: Duration = Duration::from_mins(1);

const RECOVERY_INTERVAL: Duration = Duration::from_millis(100);

// How much later than its time a fault may end before the check ends it.
const END_GRACE: Duration = Duration::from_secs(5);

const END_INTERVAL: Duration = Duration::from_millis(500);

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
struct Running {
    hit: Option<Hit>,

    // Nothing if the step was refused.
    fault: Option<Fault>,

    refused: Option<String>,

    // The instance that lost the claim.
    deposed: Option<InstanceId>,
}

impl Nemesis<'_> {
    // Answers what each step did, and why the database is stuck, if it is.
    pub(crate) async fn run(&self, steps: &[Step]) -> Result<(Vec<Taken>, Option<String>)> {
        let mut taken = Vec::new();
        for (number, step) in (1..).zip(steps) {
            time::sleep(Duration::from_millis(step.quiet_ms)).await;
            let done = self.take(number, step).await?;
            taken.push(done);
            if let Some(stuck) = self.recover(&mut taken, number).await {
                return Ok((taken, Some(stuck)));
            }
        }
        Ok((taken, None))
    }

    async fn take(&self, number: u32, step: &Step) -> Result<Taken> {
        let running = self.start(step).await;
        let kind = step.action.kind();
        let target = step
            .action
            .target()
            .map_or_else(|| "ledger".to_owned(), |target| target.to_string());
        let line = history::Step {
            step: number,
            kind: kind.to_string(),
            target: target.clone(),
            hit: running.hit.as_ref().map(ToString::to_string),
        };
        let recorder = &self.database.recorder;
        let started = recorder.step(history::Function::Start, &line)?;
        let what = running
            .hit
            .as_ref()
            .map_or_default(|hit| format!(", {hit}"));
        match &running.refused {
            Some(reason) => (self.say)(&format!(
                "step {number}: no {kind} of {target}{what}: {reason}"
            )),
            None => (self.say)(&format!("step {number}: {kind} of {target}{what}")),
        }

        let fault = match &running.fault {
            Some(fault) => {
                time::sleep(Duration::from_millis(step.duration_ms)).await;
                Some(self.settle(fault.id).await?)
            }
            None => None,
        };
        let ended = recorder.step(history::Function::Stop, &line)?;
        let claim_moved = match (running.deposed, &self.subject.ledger) {
            (Some(deposed), Some(ledger)) => self
                .api
                .holder(ledger)
                .await?
                .is_some_and(|holder| holder != deposed),
            _ => false,
        };
        Ok(Taken {
            step: number,
            asked: step.clone(),
            hit: running.hit,
            fault: fault.map(|fault| fault.id),
            refused: running.refused,
            started_ms: millis(started),
            ended_ms: millis(ended),
            recovered_ms: None,
            effects: None,
            claim_moved,
        })
    }

    // A step that Capsid refuses is one that hit nothing, and the check goes
    // on.
    async fn start(&self, step: &Step) -> Running {
        let mut running = Running {
            hit: None,
            fault: None,
            refused: None,
            deposed: None,
        };
        if let Err(error) = self.try_start(step, &mut running).await {
            running.refused = Some(error.report().to_string());
        }
        running
    }

    async fn try_start(&self, step: &Step, running: &mut Running) -> Result<()> {
        let holder = match &self.subject.ledger {
            Some(ledger) => self.api.holder(ledger).await?,
            None => None,
        };
        let replicas = self.api.replicas(&self.subject.workload).await?;
        let found = match step.action.target() {
            Some(Target::Holder) => replicas
                .iter()
                .find(|(_, instance)| Some(instance.id) == holder)
                .map(|(ordinal, _)| *ordinal),
            Some(Target::Replica(ordinal)) => Some(ordinal),
            // What a move hits is the ledger, wherever it is.
            None => Some(0),
        };
        let Some(ordinal) = found else {
            running.refused = Some("nobody holds the ledger's claim".to_owned());
            return Ok(());
        };
        let instance = replicas
            .iter()
            .find(|(number, _)| *number == ordinal)
            .map(|(_, instance)| instance.id);
        if step.action.target().is_some() {
            running.hit = Some(Hit {
                replica: ordinal,
                holder: instance.is_some() && instance == holder,
            });
        }

        running.fault = Some(self.api.inject(step.fault(self.subject, ordinal)?).await?);
        if let (Action::TakeClaim, Some(ledger)) = (&step.action, &self.subject.ledger) {
            self.api.take_claim(ledger).await?;
            running.deposed = instance;
        }
        Ok(())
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
    async fn recover(&self, taken: &mut [Taken], number: u32) -> Option<String> {
        let database = self.database;
        let since = database.recorder.elapsed();
        let started = Instant::now();
        while let Some(missing) = database.unserved(since) {
            if started.elapsed() >= RECOVERY_TIMEOUT {
                return Some(format!(
                    "{missing} in {} s after step {number}",
                    RECOVERY_TIMEOUT.as_secs()
                ));
            }

            time::sleep(RECOVERY_INTERVAL).await;
        }

        if let Some(last) = taken.last_mut() {
            last.recovered_ms = Some(millis(started.elapsed()));
        }
        None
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
            if let Some(fault) = step.fault.filter(|_| counted) {
                step.effects = Some(self.api.fault(fault).await?.effects.values().sum());
            }
        }
        Ok(())
    }
}
