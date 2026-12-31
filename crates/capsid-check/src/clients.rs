use std::{
    cell::Cell,
    collections::BTreeMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use capsid_core::{random::Rng, sync::lock};
use capsid_history::{Answer, Call, Stage};
use futures_util::future::try_join_all;
use tokio::time;

use crate::{
    contract::{Asked, Outcome, Split, split},
    error::{Error, Result},
    http::Address,
    keys::{Keys, Seen},
    recorder::Recorder,
};

// The most that a client waits between two operations.
const MAX_IDLE_MS: u64 = 100;

// How many clients read every key at the end.
const READERS: usize = 8;

const RETRY_INTERVAL: Duration = Duration::from_millis(500);

const LAST_ANSWERS_TIMEOUT: Duration = Duration::from_mins(1);

// How often a client sends a write again of which nobody knows whether it was
// done.
const RETRIES: usize = 3;

// How many writes that were done are sent again, in percent, and how long after.
const REPEATED: u64 = 20;

const MAX_REPEAT_MS: u64 = 20_000;

// How long the database may refuse to split a shard, such as while one moves.
const SPLIT_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct Replica {
    // Its number, as the history names it.
    pub(crate) name: String,

    pub(crate) address: Address,
}

// The database as its clients see it, with everything they did.
pub(crate) struct Database<'d> {
    pub(crate) replicas: &'d [Replica],

    pub(crate) recorder: Recorder,

    keys: Mutex<Keys>,

    served: Served,

    // The first answer that broke the contract.
    broken: Mutex<Option<String>>,

    stopped: Cell<bool>,
}

// When the newest operations began that succeeded.
struct Served {
    reads: Vec<Cell<Option<Duration>>>,

    write: Cell<Option<Duration>>,
}

impl<'d> Database<'d> {
    pub(crate) fn new(replicas: &'d [Replica], recorder: Recorder, keys: Keys) -> Self {
        Self {
            served: Served {
                reads: replicas.iter().map(|_| Cell::new(None)).collect(),
                write: Cell::new(None),
            },
            replicas,
            recorder,
            keys: Mutex::new(keys),
            broken: Mutex::new(None),
            stopped: Cell::new(false),
        }
    }

    pub(crate) fn stop(&self) {
        self.stopped.set(true);
    }

    pub(crate) fn broken(&self) -> Option<String> {
        lock(&self.broken).clone()
    }

    // Has it split the shard of a key in use, which `turn` chooses with the
    // replica that is told, and answers why it didn't.
    pub(crate) async fn split(&self, turn: u32) -> Result<Option<String>> {
        let mut random = Rng::new(turn.into());
        let end = Instant::now() + SPLIT_TIMEOUT;
        loop {
            let key = lock(&self.keys).used(&mut random);
            let replica = &self.replicas[random.index(self.replicas.len())];
            let reason = match split(&replica.address, &key).await? {
                Split::Done => return Ok(None),
                Split::Unsupported => return Ok(Some("it doesn't split shards".to_owned())),
                Split::Unknown(reason) => return Ok(Some(reason)),
                Split::Refused(reason) => reason,
            };
            if Instant::now() >= end {
                return Ok(Some(reason));
            }

            time::sleep(RETRY_INTERVAL).await;
        }
    }

    // Whether every replica answered a read, and one of them a write, that
    // began after `moment`; or the first replica that didn't.
    pub(crate) fn unserved(&self, moment: Duration) -> Option<String> {
        let since = |served: &Cell<Option<Duration>>| served.get() > Some(moment);
        self.served
            .reads
            .iter()
            .zip(self.replicas)
            .find(|(served, _)| !since(served))
            .map(|(_, replica)| format!("replica {} answered no read", replica.name))
            .or_else(|| (!since(&self.served.write)).then(|| "no replica took a write".to_owned()))
    }

    // Runs `count` clients until `stop`.
    pub(crate) async fn work(&self, seed: u64, count: u16) -> Result<()> {
        let clients = (0..count).map(|number| self.client(client_random(seed, number)));
        try_join_all(clients).await?;
        Ok(())
    }

    async fn client(&self, mut random: Rng) -> Result<()> {
        let mut seen = Seen::default();
        let mut process = self.recorder.process();
        let mut repeats: BTreeMap<Instant, Asked> = BTreeMap::new();
        while !self.stopped.get() {
            time::sleep(random.millis(0, MAX_IDLE_MS)).await;
            let replica = random.index(self.replicas.len());
            if let Some(due) = repeats.first_entry()
                && *due.key() <= Instant::now()
            {
                // It was done, so this changes nothing, and the history has
                // nothing of it.
                due.remove().ask(&self.replicas[replica].address).await;
                continue;
            }

            let asked = lock(&self.keys).next(&seen, &mut random);
            let outcome = self
                .perform(&mut process, replica, &asked, &mut seen)
                .await?;
            if asked.id.is_some() && outcome.stage == Stage::Ok && random.chance(REPEATED) {
                repeats.insert(Instant::now() + random.millis(0, MAX_REPEAT_MS), asked);
            }
        }
        Ok(())
    }

    // Asks the replica, and other ones after it while nobody knows whether a
    // write that can be sent again was done.
    async fn ask(&self, index: usize, asked: &Asked) -> Outcome {
        let mut replicas = self.replicas.iter().cycle().skip(index + 1);
        let mut outcome = asked.ask(&self.replicas[index].address).await;
        for _ in 0..RETRIES {
            if asked.id.is_none() || outcome.stage != Stage::Info {
                break;
            }

            time::sleep(RETRY_INTERVAL).await;
            let Some(replica) = replicas.next() else {
                break;
            };
            let again = asked.ask(&replica.address).await;
            // The first one can still be done after a refusal.
            if again.stage == Stage::Ok {
                outcome = again;
            }
        }
        outcome
    }

    async fn perform(
        &self,
        process: &mut u64,
        index: usize,
        asked: &Asked,
        seen: &mut Seen,
    ) -> Result<Outcome> {
        let replica = &self.replicas[index];
        let began = self.recorder.ask(*process, &replica.name, &asked.call)?;
        let outcome = self.ask(index, asked).await;
        let current = lock(&self.keys).learn(seen, asked, &outcome);
        self.recorder.answer(
            *process,
            &replica.name,
            &asked.call,
            &outcome,
            current.as_deref(),
        )?;
        if outcome.broken {
            lock(&self.broken).get_or_insert_with(|| {
                format!(
                    "a {} got an answer that isn't in the contract: {}",
                    asked.call.function(),
                    outcome.error.as_deref().unwrap_or_default()
                )
            });
        }

        match (&asked.call, outcome.stage) {
            (Call::Read { .. } | Call::Range { .. }, Stage::Ok) => {
                self.served.reads[index].set(Some(began));
            }
            (_, Stage::Ok) => self.served.write.set(Some(began)),
            // Nobody hears from this operation again, so its client is
            // another one from here on.
            (_, Stage::Info) => *process = self.recorder.process(),
            _ => {}
        }
        Ok(outcome)
    }

    // What the database has of every key, once nobody writes any more.
    pub(crate) async fn last_answers(&self) -> Result<Vec<(Asked, Option<Answer>)>> {
        let known: Vec<_> = lock(&self.keys)
            .known()
            .map(|(key, list)| Asked::read(key.clone(), *list))
            .collect();
        let end = Instant::now() + LAST_ANSWERS_TIMEOUT;
        let mut answers = Vec::new();
        let mut replicas = self.replicas.iter().cycle();
        for asked in known {
            loop {
                let replica = replicas
                    .next()
                    .ok_or_else(|| Error::invalid("a check has a replica to ask"))?;
                let outcome = asked.ask(&replica.address).await;
                if outcome.stage == Stage::Ok {
                    answers.push((asked, outcome.answer));
                    break;
                }

                if Instant::now() >= end {
                    return Err(Error::timed_out(format!(
                        "replica {} didn't say what it has to compare: {}",
                        replica.name,
                        outcome.error.unwrap_or_default()
                    )));
                }

                time::sleep(RETRY_INTERVAL).await;
            }
        }
        Ok(answers)
    }

    // Reads every key from every replica, and returns what one of them didn't
    // answer until `timeout`.
    pub(crate) async fn read_all(&self, timeout: Duration) -> Result<Option<String>> {
        let known: Vec<_> = lock(&self.keys)
            .known()
            .map(|(key, list)| (key.clone(), *list))
            .collect();
        let reads: Vec<_> = (0..self.replicas.len())
            .flat_map(|replica| known.iter().map(move |key| (replica, key)))
            .collect();
        let end = Instant::now() + timeout;
        let readers = (0..READERS).map(|reader| {
            let reads = reads.iter().skip(reader).step_by(READERS);
            async move {
                let mut process = self.recorder.process();
                let mut seen = Seen::default();
                for (replica, (key, list)) in reads {
                    let asked = Asked::read(key.clone(), *list);
                    loop {
                        let outcome = self
                            .perform(&mut process, *replica, &asked, &mut seen)
                            .await?;
                        if outcome.stage == Stage::Ok {
                            break;
                        }

                        if Instant::now() >= end {
                            return Ok::<_, Error>(Some(format!(
                                "replica {} didn't answer the last reads: {}",
                                self.replicas[*replica].name,
                                outcome.error.unwrap_or_default()
                            )));
                        }

                        time::sleep(RETRY_INTERVAL).await;
                    }
                }
                Ok(None)
            }
        });
        Ok(try_join_all(readers).await?.into_iter().flatten().next())
    }
}

// What a client does follows from the seed and its number, as far as it
// doesn't depend on answers. The clients of two seeds have nothing in common.
fn client_random(seed: u64, number: u16) -> Rng {
    let first = Rng::new(seed).below(u64::MAX);
    Rng::new(first.wrapping_add(number.into()))
}
