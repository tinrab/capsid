use std::{
    fs::File,
    io::{BufReader, Write as _},
    path::Path,
    time::{Duration, Instant},
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_history::{Answer, Call, History, Stage};
use http::StatusCode;
use tokio::time;

use crate::{
    api::Api,
    clients::{Database, Replica},
    contract::{Asked, Extra, Outcome, Split, split},
    error::{Error, Result},
    follower::Follower,
    http::Address,
    keys::{Keys, prefix},
    nemesis::Nemesis,
    plan::Plan,
    recorder::Recorder,
    report::{Finished, Report, Verdict},
    steps::seeded,
    subject::Subject,
};

// How long every replica may take to answer before the check gives up on it.
const START_TIMEOUT: Duration = Duration::from_mins(2);

const START_INTERVAL: Duration = Duration::from_millis(500);

// The end of a run, during which nothing happens to the database.
const LAST_QUIET_DELAY: Duration = Duration::from_secs(5);

const LAST_READS_TIMEOUT: Duration = Duration::from_mins(1);

// Tests the database once for each seed, until a run finds something.
// `directory` gets the history of each run and its steps.
pub async fn check(
    plan: &Plan,
    client: &Client,
    directory: &Path,
    say: &dyn Fn(&str),
) -> Result<Vec<Report>> {
    plan.check()?;
    let (mut subject, replicas) = Subject::find(plan, client).await?;
    let api = &Api(client);
    let follower = match &plan.follower {
        Some(service) => Some(Follower::find(api, service).await?),
        None => None,
    };
    if let Some(steps) = &plan.steps {
        steps.iter().try_for_each(|step| step.check(&subject))?;
    }

    answering(
        replicas
            .iter()
            .chain(follower.as_ref().map(Follower::replica)),
    )
    .await?;
    let extras = offered(&replicas).await?;
    if let Some(ledger) = &subject.ledger {
        subject.claimed = api.claimed(ledger).await?;
    }

    let run = Run {
        plan,
        api,
        subject: &subject,
        extras,
        replicas: &replicas,
        follower,
        directory,
        say,
    };
    let mut reports = Vec::new();
    for seed in &plan.seeds {
        say(&format!("seed {seed}"));
        let report = run.report(*seed).await?;
        say(&format!("seed {seed}: {}", report.verdict));
        let found = matches!(report.verdict, Verdict::Violation | Verdict::Stuck);
        reports.push(report);
        if found {
            break;
        }
    }
    Ok(reports)
}

struct Run<'c> {
    plan: &'c Plan,

    api: &'c Api<'c>,

    subject: &'c Subject,

    replicas: &'c [Replica],

    follower: Option<Follower>,

    extras: Vec<Extra>,

    directory: &'c Path,

    say: &'c dyn Fn(&str),
}

impl Run<'_> {
    async fn report(&self, seed: u64) -> Result<Report> {
        let steps = match &self.plan.steps {
            Some(steps) => steps.clone(),
            None => seeded(
                seed,
                self.subject,
                self.extras.contains(&Extra::Split),
                self.plan.duration_ms,
            ),
        };
        let mut file = File::create(self.directory.join(format!("steps-{seed}.jsonl")))?;
        for step in &steps {
            writeln!(file, "{}", serde_json::json!(step))?;
        }

        let path = self.directory.join(format!("history-{seed}.jsonl"));
        let database = Database::new(
            self.replicas,
            Recorder::create(&path)?,
            Keys::new(seed, self.extras.clone()),
        );
        let nemesis = Nemesis {
            api: self.api,
            database: &database,
            subject: self.subject,
            say: self.say,
        };
        let testing = async {
            let tested = nemesis.run(&steps).await;
            if let Ok((_, None)) = &tested {
                time::sleep(LAST_QUIET_DELAY).await;
            }

            database.stop();
            tested
        };
        let ((), (mut taken, mut stuck)) =
            tokio::try_join!(database.work(seed, self.plan.clients), testing)?;
        if stuck.is_none() {
            (self.say)("reading every key from every replica");
            stuck = database.read_all(LAST_READS_TIMEOUT).await?;
        }

        let followed = match &self.follower {
            Some(follower) if stuck.is_none() => {
                (self.say)("comparing the follower with the database");
                Some(follower.compare(&database).await?)
            }
            _ => None,
        };
        nemesis.count_effects(&mut taken).await?;
        database.recorder.finish()?;
        let history = History::read(BufReader::new(File::open(&path)?))?;
        let finished = Finished {
            seed,
            duration_ms: millis(database.recorder.elapsed()),
            clients: self.plan.clients,
            replicas: self
                .replicas
                .iter()
                .map(|replica| replica.name.clone())
                .collect(),
            claimed: self.subject.claimed,
            history: &history,
            chosen: self.plan.steps.is_some(),
            steps: taken,
            untested: Extra::ALL
                .iter()
                .copied()
                .filter(|extra| !self.extras.contains(extra))
                .collect(),
            broken: database.broken(),
            stuck,
            followed,
        };
        Ok(finished.report())
    }
}

// Asks for a key that nobody wrote until every replica says so.
async fn answering(replicas: impl Iterator<Item = &Replica>) -> Result<()> {
    let end = Instant::now() + START_TIMEOUT;
    let asked = Asked::read(format!("{}-0", prefix()), false);
    for replica in replicas {
        loop {
            let outcome = asked.ask(&replica.address).await;
            if outcome.stage == Stage::Ok {
                break;
            }

            if Instant::now() >= end {
                return Err(Error::timed_out(format!(
                    "{} doesn't answer `GET /kv/KEY` of a key that is absent with 404: {}",
                    replica.name,
                    outcome.error.unwrap_or_default()
                )));
            }

            time::sleep(START_INTERVAL).await;
        }
    }
    Ok(())
}

// What the database offers beside gets and puts, which it says by how it
// answers.
async fn offered(replicas: &[Replica]) -> Result<Vec<Extra>> {
    let address = &replicas
        .first()
        .ok_or_else(|| Error::invalid("a check has a replica to ask"))?
        .address;
    let prefix = prefix();
    let key = format!("{prefix}-1");
    let ask = async |call: Call| answered(address, call.into()).await;
    let written = ask(Call::Write {
        key: key.clone(),
        value: "1".to_owned(),
    })
    .await?;
    let read = ask(Call::Read { key: key.clone() }).await?;
    if written.stage != Stage::Ok || read.stage != Stage::Ok {
        let refused = written.error.or(read.error).unwrap_or_default();
        return Err(Error::invalid(format!(
            "the database refuses to put and get a key: {refused}"
        )));
    }

    let mut offered = Vec::new();
    if written.version.is_some() && read.version.is_some() {
        offered.push(Extra::Swap);
    }

    let calls = [
        (Extra::Delete, Call::Delete { key }),
        (
            Extra::Add,
            Call::Add {
                key: format!("{prefix}-2"),
                element: "1".to_owned(),
            },
        ),
        (
            Extra::Range,
            Call::Range {
                from: format!("{prefix}-0"),
                to: format!("{prefix}-9"),
                limit: 10,
            },
        ),
    ];
    for (extra, call) in calls {
        let outcome = ask(call).await?;
        if outcome.broken {
            return Err(Error::invalid(format!(
                "the database answers a {extra} with something else than the contract says: {}",
                outcome.error.unwrap_or_default()
            )));
        }

        if outcome.stage == Stage::Ok {
            offered.push(extra);
        }
    }

    if offered.contains(&Extra::Swap)
        && offered.contains(&Extra::Delete)
        && heeded(address, &format!("{prefix}-4")).await?
    {
        offered.push(Extra::DeleteIf);
    }

    if split(address, &format!("{prefix}-1")).await? != Split::Unsupported {
        offered.push(Extra::Split);
    }

    if once(address, format!("{prefix}-3")).await? {
        offered.push(Extra::Retry);
    }
    Ok(offered)
}

// Whether a delete heeds the version that it names.
async fn heeded(address: &Address, key: &str) -> Result<bool> {
    let write = async |value: &str| {
        let call = Call::Write {
            key: key.to_owned(),
            value: value.to_owned(),
        };
        Ok::<_, Error>(answered(address, call.into()).await?.version)
    };
    let delete = async |from: &str, version| {
        let asked = Asked {
            version,
            ..Asked::from(Call::Swap {
                key: key.to_owned(),
                from: Some(from.to_owned()),
                to: None,
            })
        };
        Ok::<_, Error>(answered(address, asked).await?.stage)
    };
    let (old, new) = (write("1").await?, write("2").await?);
    Ok(delete("1", old).await? == Stage::Fail && delete("2", new).await? == Stage::Ok)
}

// Whether a write that is sent again with its ID is still done once.
async fn once(address: &Address, key: String) -> Result<bool> {
    let write = |value: &str, id: &str| Asked {
        id: Some(format!("{key}-{id}")),
        ..Asked::from(Call::Write {
            key: key.clone(),
            value: value.to_owned(),
        })
    };
    for asked in [write("1", "a"), write("2", "b"), write("1", "a")] {
        if answered(address, asked).await?.stage != Stage::Ok {
            return Ok(false);
        }
    }

    let read = answered(address, Asked::read(key.clone(), false)).await?;
    Ok(read.answer == Some(Answer::Value(Some("2".to_owned()))))
}

// Asks until the database takes the operation or refuses it, and not only
// for the moment.
async fn answered(address: &Address, asked: Asked) -> Result<Outcome> {
    let end = Instant::now() + START_TIMEOUT;
    loop {
        let outcome = asked.ask(address).await;
        let refused = outcome.status.is_some_and(|status| {
            status.is_client_error() || status == StatusCode::NOT_IMPLEMENTED
        });
        if outcome.stage == Stage::Ok || outcome.broken || refused {
            return Ok(outcome);
        }

        if Instant::now() >= end {
            return Err(Error::timed_out(format!(
                "the database doesn't take a {}: {}",
                asked.call.function(),
                outcome.error.unwrap_or_default()
            )));
        }

        time::sleep(START_INTERVAL).await;
    }
}
