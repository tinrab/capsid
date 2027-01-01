// The way from the sandboxes of this worker, and from its own sequencers, to the
// shards of ledgers: to the sequencers here, or to those on other workers. A
// request for many shards goes once to each worker that sequences one of them.

use std::{collections::BTreeMap, time::Duration};

use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    LedgerId, NodeId, ShardId,
    ledger::{
        Answer, Call, End, MAX_PAGE_ENTRIES, MAX_WAIT_MS, ReadOutcome, ReadRequest, ShardRead,
        ShardTail, TailOutcome,
    },
};
use futures_util::{StreamExt as _, future, stream::FuturesUnordered};
use tokio::time::{self, Instant};

use crate::{
    ledgers::{
        Ledgers,
        answers::{FAILURE_DELAY, shard_failure},
    },
    protocol::{Ask, Bodies, Told, Wanted},
};

// How long the workers have to say what is there already, and how long the rest
// of them have once one had news.
const LOOK_TIMEOUT: Duration = Duration::from_secs(2);

const LAGGARD_TIMEOUT: Duration = Duration::from_millis(200);

fn unexpected() -> Error {
    Error::unexpected_reply("a sequencer")
}

// The shards of one worker that a request names.
#[derive(Default)]
struct Group {
    wanted: Vec<Wanted>,

    numbers: BTreeMap<ShardId, u32>,
}

impl Group {
    fn failure(&self, error: &Error) -> Vec<ShardRead> {
        let failure = shard_failure(error);
        self.numbers
            .values()
            .map(|shard| ShardRead {
                shard: *shard,
                outcome: ReadOutcome::Failure(failure.clone()),
            })
            .collect()
    }
}

// What a read has so far.
#[derive(Default)]
struct Reading {
    shards: Vec<ShardRead>,

    bodies: Bodies,

    news: bool,
}

impl Reading {
    // Takes what one worker told, or why it didn't, and drops the shards that
    // failed from the group, since they aren't asked again.
    fn take(&mut self, group: &mut Group, told: Result<(Vec<(ShardId, ReadOutcome)>, Bodies)>) {
        let (outcomes, bodies) = match told {
            Ok(told) => told,
            Err(error) => {
                self.shards.extend(group.failure(&error));
                group.wanted.clear();
                return;
            }
        };
        for (id, outcome) in outcomes {
            let Some(shard) = group.numbers.get(&id).copied() else {
                continue;
            };
            if matches!(outcome, ReadOutcome::Page(_)) {
                self.news = true;
            } else {
                group.wanted.retain(|wanted| wanted.shard != id);
            }

            self.shards.push(ShardRead { shard, outcome });
        }

        self.bodies.extend(bodies);
    }

    fn failed(&self) -> bool {
        !self.shards.is_empty() && !self.news
    }
}

impl Ledgers {
    async fn ask(&self, node: NodeId, ask: Ask, bodies: Bodies) -> Result<(Told, Bodies)> {
        let here = self
            .node()
            .ok_or_else(|| Error::busy("this worker has no routes yet"))?;
        if node == here {
            self.answer(here, ask, bodies).await
        } else {
            self.0.sequencers.ask(node, ask, bodies).await
        }
    }

    // Sends a call of a sandbox here to a shard of a ledger that it binds.
    pub async fn send(
        &self,
        ledger: LedgerId,
        number: u32,
        call: Call,
        bodies: Bodies,
    ) -> Result<(Answer, Bodies)> {
        let (shard, node) = self.0.followed.sequencer(ledger, number).await?;
        match self.ask(node, Ask::Call { shard, call }, bodies).await? {
            (Told::Answer { answer }, bodies) => Ok((*answer, bodies)),
            _ => Err(unexpected()),
        }
    }

    // How a shard ended, once a majority of its replicas hold that.
    pub(crate) async fn end_of(&self, ledger: LedgerId, number: u32) -> Result<Option<End>> {
        let (shard, node) = self.0.followed.sequencer(ledger, number).await?;
        // Boxed, since a call may ask this for a shard that follows another one.
        match Box::pin(self.ask(node, Ask::End { shard }, Vec::new())).await? {
            (Told::End { end }, _) => Ok(end),
            _ => Err(unexpected()),
        }
    }

    // The workers that sequence `wanted`, each with its shards, and what is known
    // of the others.
    async fn groups(
        &self,
        ledger: LedgerId,
        wanted: impl Iterator<Item = (u32, u64)>,
    ) -> Result<(BTreeMap<NodeId, Group>, Vec<(u32, Error)>)> {
        let known = self.0.followed.known(ledger).await?;
        let mut groups: BTreeMap<NodeId, Group> = BTreeMap::new();
        let mut failures = Vec::new();
        for (number, from) in wanted {
            match known.sequencer(number) {
                Ok((shard, node)) => {
                    let group = groups.entry(node).or_default();
                    group.wanted.push(Wanted { shard, from });
                    group.numbers.insert(shard, number);
                }
                Err(error) => failures.push((number, error)),
            }
        }
        Ok((groups, failures))
    }

    async fn look(
        &self,
        node: NodeId,
        shards: Vec<Wanted>,
        limit: usize,
        wait: Duration,
    ) -> Result<(Vec<(ShardId, ReadOutcome)>, Bodies)> {
        let ask = Ask::Read {
            shards,
            limit,
            wait_ms: millis(wait),
        };
        match self.ask(node, ask, Vec::new()).await? {
            (Told::Read { shards }, bodies) => Ok((shards, bodies)),
            _ => Err(unexpected()),
        }
    }

    // Reads many shards: a page for each that has news, which the request waits
    // for if there is none yet, and why others don't answer. The entries' bytes
    // follow page by page. The end of a shard is its last entry, so a shard that
    // was read past it has no news.
    //
    // Every worker says first what is there, so that one which always has news
    // doesn't keep the shards of the others from the reader. Only if nothing is
    // there does the request wait, for the first worker with news.
    pub async fn read(
        &self,
        ledger: LedgerId,
        request: &ReadRequest,
    ) -> Result<(Vec<ShardRead>, Bodies)> {
        let started = Instant::now();
        let limit = request
            .limit
            .unwrap_or(MAX_PAGE_ENTRIES)
            .clamp(1, MAX_PAGE_ENTRIES);
        let wanted = request
            .shards
            .iter()
            .map(|wanted| (wanted.shard, wanted.from));
        let (mut groups, unknown) = self.groups(ledger, wanted).await?;
        let mut reading = Reading::default();
        reading
            .shards
            .extend(unknown.iter().map(|(shard, error)| ShardRead {
                shard: *shard,
                outcome: ReadOutcome::Failure(shard_failure(error)),
            }));

        let mut looks: FuturesUnordered<_> = groups
            .iter()
            .map(|(node, group)| {
                let (node, wanted) = (*node, group.wanted.clone());
                async move {
                    let look = self.look(node, wanted, limit, Duration::ZERO);
                    let told = time::timeout(LOOK_TIMEOUT, look)
                        .await
                        .unwrap_or_else(|elapsed| {
                            Err(Error::timed_out("the shard's worker didn't answer in time")
                                .with_source(elapsed))
                        });
                    (node, told)
                }
            })
            .collect();
        let mut deadline = started + 2 * LOOK_TIMEOUT;
        while let Ok(Some((node, told))) = time::timeout_at(deadline, looks.next()).await {
            let before = reading.news;
            if let Some(group) = groups.get_mut(&node) {
                reading.take(group, told);
            }

            if reading.news && !before {
                deadline = Instant::now() + LAGGARD_TIMEOUT;
            }
        }

        drop(looks);

        let wait = Duration::from_millis(request.wait_ms.min(MAX_WAIT_MS));
        if reading.news || wait.is_zero() {
            return Ok((reading.shards, reading.bodies));
        }

        let mut deadline = started + wait;
        let mut waits: FuturesUnordered<_> = groups
            .iter()
            .filter(|(_, group)| !group.wanted.is_empty())
            .map(|(node, group)| {
                let (node, wanted) = (*node, group.wanted.clone());
                async move { (node, self.look(node, wanted, limit, wait).await) }
            })
            .collect();
        while !reading.news {
            if reading.failed() {
                deadline = deadline.min(started + FAILURE_DELAY);
            }

            let next = async {
                match waits.next().await {
                    Some(told) => told,
                    // No worker is left to ask, and the caller shouldn't ask again
                    // at once.
                    None => future::pending().await,
                }
            };
            let Ok((node, told)) = time::timeout_at(deadline, next).await else {
                break;
            };
            if let Some(group) = groups.get_mut(&node) {
                reading.take(group, told);
            }
        }
        Ok((reading.shards, reading.bodies))
    }

    // Where many shards stand, each confirmed by a majority of its replicas.
    pub async fn tails(&self, ledger: LedgerId, numbers: &[u32]) -> Result<Vec<ShardTail>> {
        let wanted = numbers.iter().map(|number| (*number, 0));
        let (groups, unknown) = self.groups(ledger, wanted).await?;
        let failed = |shard: u32, error: &Error| ShardTail {
            shard,
            outcome: TailOutcome::Failure(shard_failure(error)),
        };
        let mut tails: Vec<ShardTail> = unknown
            .iter()
            .map(|(shard, error)| failed(*shard, error))
            .collect();
        let told = future::join_all(groups.iter().map(|(node, group)| async move {
            let shards = group.numbers.keys().copied().collect();
            let told = self.ask(*node, Ask::Tails { shards }, Vec::new()).await;
            (group, told)
        }));
        for (group, told) in told.await {
            let outcomes = match told {
                Ok((Told::Tails { shards }, _)) => Ok(shards),
                Ok(_) => Err(unexpected()),
                Err(error) => Err(error),
            };
            match outcomes {
                Ok(outcomes) => tails.extend(outcomes.into_iter().filter_map(|(id, outcome)| {
                    let shard = *group.numbers.get(&id)?;
                    Some(ShardTail { shard, outcome })
                })),
                Err(error) => {
                    tails.extend(group.numbers.values().map(|shard| failed(*shard, &error)));
                }
            }
        }

        tails.sort_by_key(|tail| tail.shard);
        Ok(tails)
    }
}
