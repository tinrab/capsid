use std::{
    collections::HashMap,
    fmt::{self, Display, Formatter},
};

use capsid_core::{is_default, named_enum, units::SECOND_MS};
use capsid_history::{self as history, Answer, Call, History, Outcome};
use capsid_model::FaultId;
use serde::{Deserialize, Serialize};

use crate::{
    contract::Extra,
    steps::{Step, Target},
};

// Fewer reads or writes that succeeded than this say little.
const ENOUGH: usize = 100;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Verdict {
        Pass = "pass",
        // Answers that no correct database gives.
        Violation = "violation",
        // The database didn't serve again after a fault.
        Stuck = "stuck",
        // Too little happened to say anything.
        Inconclusive = "inconclusive",
    }
}

// One run of a check.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub verdict: Verdict,

    // Why it isn't a pass, beside the violations.
    pub reasons: Vec<String>,

    pub seed: u64,

    pub duration_ms: u64,

    pub clients: u16,

    pub history: history::Report,

    pub replicas: Vec<Coverage>,

    pub steps: Vec<Taken>,

    // What the database doesn't offer, so nothing about it was tested.
    pub untested: Vec<Extra>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followed: Option<Followed>,
}

// What clients got from one replica.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    pub replica: String,

    pub reads: usize,

    pub writes: usize,

    // Reads that returned what was written at another replica.
    pub others: usize,
}

// What a service that follows the database had of it at the end.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Followed {
    pub keys: usize,

    // How long it took after the last write to have all of them, or how long the
    // check waited.
    pub after_ms: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub differs: Option<String>,
}

// The replica that a step hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hit {
    pub replica: u16,

    // It held the claim of the shard that the step was about.
    pub holder: bool,
}

// What came of a split that a step asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Splitting {
    // Why no shard was split.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
}

// A step, and what came of it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Taken {
    pub step: u32,

    pub asked: Step,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hits: Vec<Hit>,

    // One for each replica that it hit.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub faults: Vec<FaultId>,

    // Why nothing happened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,

    pub started_ms: u64,

    pub ended_ms: u64,

    // How long after its end the database served again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovered_ms: Option<u64>,

    // How many calls a fault of calls changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effects: Option<u64>,

    // Another replica held the claim while the holder was cut off.
    #[serde(default, skip_serializing_if = "is_default")]
    pub claim_moved: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split: Option<Splitting>,
}

// What a run knows when it is over.
pub(crate) struct Finished<'h> {
    pub(crate) seed: u64,

    pub(crate) duration_ms: u64,

    pub(crate) clients: u16,

    pub(crate) replicas: Vec<String>,

    // Somebody holds the claims of the database's ledger.
    pub(crate) claimed: bool,

    pub(crate) history: &'h History,

    // Somebody chose the steps, and knows what they hit.
    pub(crate) chosen: bool,

    pub(crate) steps: Vec<Taken>,

    pub(crate) untested: Vec<Extra>,

    pub(crate) broken: Option<String>,

    pub(crate) stuck: Option<String>,

    pub(crate) followed: Option<Followed>,
}

impl Taken {
    // Whether something was different because of it.
    fn effective(&self) -> bool {
        !self.faults.is_empty() && self.refused.is_none() && self.effects != Some(0)
    }
}

impl Finished<'_> {
    pub(crate) fn report(self) -> Report {
        let history = history::check(self.history, history::Model::Kv);
        let replicas = self.coverage();
        let stuck = self.stuck.clone();
        let mut reasons: Vec<_> = stuck.iter().cloned().collect();
        let differs = self
            .followed
            .as_ref()
            .and_then(|followed| followed.differs.clone());
        let followed_wrong = differs.is_some();
        reasons.extend(differs);
        reasons.extend(self.gaps(&history, &replicas));
        let verdict = if followed_wrong || history.verdict == history::Verdict::Violation {
            Verdict::Violation
        } else if stuck.is_some() {
            Verdict::Stuck
        } else if reasons.is_empty() {
            Verdict::Pass
        } else {
            Verdict::Inconclusive
        };
        Report {
            verdict,
            reasons,
            seed: self.seed,
            duration_ms: self.duration_ms,
            clients: self.clients,
            history,
            replicas,
            steps: self.steps,
            untested: self.untested,
            followed: self.followed,
        }
    }

    // What a run needs, beside answers without a contradiction, before it
    // says anything about the database.
    fn gaps(&self, history: &history::Report, replicas: &[Coverage]) -> Vec<String> {
        let mut gaps: Vec<String> = self.broken.iter().cloned().collect();
        let mut need = |met: bool, gap: &str| {
            if !met {
                gaps.push(gap.to_owned());
            }
        };
        let (reads, writes) = replicas.iter().fold((0, 0), |(reads, writes), replica| {
            (reads + replica.reads, writes + replica.writes)
        });
        need(
            reads >= ENOUGH && writes >= ENOUGH,
            &format!("only {reads} reads and {writes} writes succeeded"),
        );
        need(
            history.undecided.is_empty(),
            "some keys have too many operations at once to check them",
        );
        need(self.clients > 1, "one client never competes with another");
        need(
            replicas.len() > 1,
            "one replica never disagrees with another",
        );
        if replicas.len() > 1 {
            for replica in replicas {
                need(
                    replica.others > 0,
                    &format!(
                        "no read at replica {} returned what was written at another one",
                        replica.replica
                    ),
                );
            }
        }

        if self.chosen {
            return gaps;
        }

        if !self.untested.contains(&Extra::Split) {
            let done = |step: &Taken| {
                step.split
                    .as_ref()
                    .is_some_and(|split| split.refused.is_none())
            };
            need(self.steps.iter().any(done), "no shard was split");
        }

        let effective: Vec<_> = self.steps.iter().filter(|step| step.effective()).collect();
        if self.claimed {
            let held = |step: &&&Taken| step.hits.iter().any(|hit| hit.holder);
            need(
                effective.iter().any(|step| held(&step)),
                "no fault hit the replica that held the claim",
            );
            need(
                effective.iter().any(|step| step.claim_moved),
                "the claim never passed on while its holder was alive",
            );
        } else {
            for (number, replica) in (0..).zip(replicas) {
                need(
                    effective
                        .iter()
                        .any(|step| step.hits.iter().any(|hit| hit.replica == number)),
                    &format!("no fault hit replica {}", replica.replica),
                );
            }
        }
        gaps
    }

    fn coverage(&self) -> Vec<Coverage> {
        let mut replicas: Vec<_> = self
            .replicas
            .iter()
            .map(|replica| Coverage {
                replica: replica.clone(),
                reads: 0,
                writes: 0,
                others: 0,
            })
            .collect();
        let writers: HashMap<_, _> = self
            .history
            .operations
            .iter()
            .filter_map(|operation| {
                let (key, value) = match &operation.call {
                    Call::Write { key, value }
                    | Call::Swap {
                        key,
                        to: Some(value),
                        ..
                    }
                    | Call::Add {
                        key,
                        element: value,
                    } => (key.as_str(), value.as_str()),
                    _ => return None,
                };
                Some(((key, value), operation.node.as_deref()))
            })
            .collect();
        for operation in &self.history.operations {
            let node = operation.node.as_deref();
            let Some(replica) = replicas
                .iter_mut()
                .find(|replica| Some(replica.replica.as_str()) == node)
            else {
                continue;
            };
            let Outcome::Ok { answer } = &operation.outcome else {
                continue;
            };
            let Some(answer) = answer else {
                replica.writes += 1;
                continue;
            };
            replica.reads += 1;
            let elsewhere = |key: &str, value: &str| {
                writers
                    .get(&(key, value))
                    .is_some_and(|writer| *writer != node)
            };
            let other = match (answer, operation.call.key()) {
                (Answer::Value(Some(value)), Some(key)) => elsewhere(key, value),
                (Answer::Elements(elements), Some(key)) => {
                    elements.iter().any(|element| elsewhere(key, element))
                }
                _ => false,
            };
            if other {
                replica.others += 1;
            }
        }
        replicas
    }
}

fn seconds(ms: u64) -> String {
    format!("{}.{}", ms / SECOND_MS, ms % SECOND_MS / 100)
}

impl Display for Hit {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "replica {}", self.replica)
    }
}

// Never says that a database is correct, only what was tried.
impl Display for Report {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let history::Counts {
            ok,
            refused,
            unknown,
        } = self.history.operations;
        let faults = self.steps.iter().filter(|step| step.effective()).count();
        let found = match self.history.violations.len() {
            0 if self.verdict == Verdict::Violation => "a follower that is wrong".to_owned(),
            0 => "no violation".to_owned(),
            1 => "a violation".to_owned(),
            kinds => format!("violations of {kinds} kinds"),
        };
        writeln!(
            formatter,
            "{}: {found} in {} operations with {faults} faults",
            self.verdict,
            ok + refused + unknown,
        )?;
        writeln!(
            formatter,
            "seed {}, {} s, {} clients, {} keys, {ok} ok, {refused} refused, {unknown} unknown",
            self.seed,
            self.duration_ms / SECOND_MS,
            self.clients,
            self.history.keys,
        )?;
        if let Some(Followed {
            keys,
            after_ms,
            differs: None,
        }) = &self.followed
        {
            writeln!(
                formatter,
                "the follower had all {keys} keys {} s after the last write",
                seconds(*after_ms)
            )?;
        }

        for reason in &self.reasons {
            writeln!(formatter, "- {reason}")?;
        }

        for violation in &self.history.violations {
            write!(formatter, "\n{violation}")?;
        }

        if !self.untested.is_empty() {
            let untested: Vec<_> = self.untested.iter().map(ToString::to_string).collect();
            writeln!(
                formatter,
                "\nThe database doesn't offer {}, so that wasn't tested.",
                untested.join(", ")
            )?;
        }

        if self.steps.is_empty() {
            return Ok(());
        }

        writeln!(formatter)?;
        self.steps
            .iter()
            .try_for_each(|step| writeln!(formatter, "{step}"))
    }
}

impl Display for Taken {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "step {} at {} s: {}",
            self.step,
            seconds(self.started_ms),
            self.asked.action.kind()
        )?;
        if self.asked.action.target() == Some(Target::Follower) {
            write!(formatter, " of the follower")?;
        }

        match self.hits[..] {
            [] => {}
            [hit] => {
                write!(formatter, " of {hit}")?;
                if hit.holder {
                    write!(formatter, ", the holder")?;
                }
            }
            _ => write!(formatter, " of all replicas")?,
        }

        match &self.split {
            Some(Splitting { refused: None }) => write!(formatter, ", with a split")?,
            Some(Splitting {
                refused: Some(reason),
            }) => write!(formatter, ", without the split: {reason}")?,
            None => {}
        }

        if let Some(reason) = &self.refused {
            return write!(formatter, ": nothing happened, {reason}");
        }

        let lasted = self.ended_ms.saturating_sub(self.started_ms);
        if !self.asked.action.momentary() {
            write!(formatter, ", for {} s", seconds(lasted))?;
        }

        if let Some(effects) = self.effects {
            write!(formatter, ", {effects} calls")?;
        }

        match self.recovered_ms {
            Some(recovered) => write!(formatter, ", served again after {} s", seconds(recovered)),
            None => write!(formatter, ", didn't serve again"),
        }
    }
}
