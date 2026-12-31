// What the sequencers of this worker answer: to its own sandboxes, to other
// workers, and to the operator.

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use capsid_core::{Category, ErrorReport as _, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    NodeId, ShardId,
    ledger::{
        Answer, AppendOutcome, Call, Cause, MAX_PAGE_BYTES, MAX_PAGE_ENTRIES, MAX_WAIT_MS, Parent,
        ReadOutcome, ShardFailure, TailOutcome, WriteFailure, Writer,
    },
};
use capsid_quorum::offload;
use futures_util::{StreamExt as _, stream, stream::FuturesUnordered};
use tokio::time::Instant;

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    clock,
    ledgers::{Kept, Ledgers},
    protocol::{Ask, Bodies, Told, Wanted},
    sequencing::{Sequencing, appended},
};

// How long a request for many shards waits at least when one of them fails, so
// that its caller doesn't ask again and again.
pub(crate) const FAILURE_DELAY: Duration = Duration::from_secs(1);

// Shards that are confirmed at once for one request.
const TAILS_AT_ONCE: usize = 64;

pub(crate) fn shard_failure(error: &Error) -> ShardFailure {
    ShardFailure {
        failure: error.category(),
        reason: error.report().to_string(),
    }
}

fn writer(call: &Call) -> Option<Writer> {
    match call {
        Call::Append { writer, .. }
        | Call::Claim { writer, .. }
        | Call::Release { writer, .. }
        | Call::End { writer, .. }
        | Call::PutSnapshot { writer, .. }
        | Call::Trim { writer, .. } => Some(*writer),
        Call::ImportSnapshot { .. } | Call::ImportEntries { .. } | Call::FinishImport { .. } => {
            Some(Writer::Operator)
        }
        Call::Read { .. } | Call::Tail | Call::GetSnapshot { .. } | Call::Snapshots => None,
    }
}

fn refuse(call: &Call, failure: WriteFailure) -> Answer {
    let failure = Box::new(failure);
    match call {
        Call::Append { appends, .. } => {
            appended(vec![AppendOutcome::Failed(failure)], appends.len())
        }
        _ => Answer::Failed(failure),
    }
}

fn refusal(cause: Cause, reason: String) -> WriteFailure {
    WriteFailure {
        cause: Some(cause),
        ..WriteFailure::new(Category::Conflict, reason)
    }
}

impl Ledgers {
    // Answers what another worker asks, or this one.
    pub async fn answer(&self, from: NodeId, ask: Ask, bodies: Bodies) -> Result<(Told, Bodies)> {
        let no_bodies = Vec::new();
        Ok(match ask {
            Ask::Call { shard, call } => {
                let (answer, bodies) = self.call(from, shard, call, bodies).await?;
                let answer = Box::new(answer);
                (Told::Answer { answer }, bodies)
            }
            Ask::Read {
                shards,
                limit,
                wait_ms,
            } => {
                let (shards, bodies) = self.read_many(from, &shards, limit, wait_ms).await?;
                (Told::Read { shards }, bodies)
            }
            Ask::Tails { shards } => {
                let shards = self.tail_many(from, shards).await;
                (Told::Tails { shards }, no_bodies)
            }
            Ask::End { shard } => {
                let (kept, sequencing) = self.serving(shard)?;
                self.check_sequencer(from, &kept)?;
                let end = sequencing.confirmed_end().await?;
                (Told::End { end }, no_bodies)
            }
        })
    }

    // The sequencer here of a shard, if it takes calls.
    fn serving(&self, shard: ShardId) -> Result<(Kept, Arc<Sequencing>)> {
        let node = self
            .node()
            .ok_or_else(|| Error::busy("the worker has no routes yet"))?;
        let Some(kept) = self.kept(shard).filter(|kept| kept.is_sequenced_by(node)) else {
            return Err(Error::busy(format!(
                "worker {node} does not sequence ledger shard {shard}"
            )));
        };
        let route = &kept.route;
        if let Some(reason) = &route.stopped {
            return Err(Error::busy(format!(
                "{} is stopped until its missing entries are back, or `capsid ledger reopen` continues without them: {reason}",
                kept.label()
            )));
        }

        let sequencing = lock(&self.0.state)
            .sequencing
            .get(&shard)
            .filter(|sequencing| sequencing.generation() == route.generation)
            .cloned();
        match sequencing.filter(|_| route.settled) {
            Some(sequencing) => Ok((kept, sequencing)),
            None => Err(Error::busy(format!(
                "the sequencer of {} at generation {} is starting",
                kept.label(),
                route.generation
            ))),
        }
    }

    // Lets in the calls of this worker, for its own sandboxes and the operator, and
    // of those whose sandboxes bind the ledger.
    fn check_client(&self, from: NodeId, kept: &Kept) -> Result<()> {
        if self.node() == Some(from) || kept.terms.clients.contains(&from) {
            return Ok(());
        }

        Err(Error::denied(format!(
            "no sandbox on worker {from} binds ledger {}",
            kept.terms.ledger
        )))
    }

    // Lets in the questions of workers that sequence a shard of the same ledger.
    fn check_sequencer(&self, from: NodeId, kept: &Kept) -> Result<()> {
        let sequences = self
            .0
            .followed
            .get(kept.terms.ledger)
            .is_some_and(|ledger| {
                ledger
                    .shards
                    .values()
                    .any(|shard| shard.sequencer == Some(from))
            });
        if self.node() == Some(from) || sequences {
            return Ok(());
        }

        // The one who asks may have heard first that it does.
        Err(Error::busy(format!(
            "worker {from} is not known to sequence a shard of ledger {}",
            kept.terms.ledger
        )))
    }

    // Answers a call to a shard this worker sequences, from worker `from`: this
    // one for its own sandboxes and the operator, or one whose sandboxes bind
    // the ledger.
    pub async fn call(
        &self,
        from: NodeId,
        shard: ShardId,
        call: Call,
        bodies: Bodies,
    ) -> Result<(Answer, Bodies)> {
        let (kept, sequencing) = self.serving(shard)?;
        self.check_client(from, &kept)?;
        if self.node() != Some(from) && writer(&call) == Some(Writer::Operator) {
            return Err(Error::denied(
                "another worker may not write as the operator",
            ));
        }

        let refused = match &call {
            Call::Append { .. } | Call::PutSnapshot { .. } if !sequencing.is_open() => {
                self.unopened(&kept, &sequencing).await?
            }
            Call::End {
                epoch, successors, ..
            } => self.strangers(&kept, *epoch, successors).await?,
            _ => None,
        };
        if let Some(failure) = refused {
            return Ok((refuse(&call, failure), Vec::new()));
        }
        sequencing.call(call, bodies, clock::now()).await
    }

    // Why a shard that follows another one takes no entries yet. Two shards could
    // take writes of one key if it did before its parent ended and named it. Its
    // sequencer asks the parent's until then.
    async fn unopened(&self, kept: &Kept, sequencing: &Sequencing) -> Result<Option<WriteFailure>> {
        let Some(parent) = kept.route.parent else {
            return Ok(None);
        };
        let number = kept.route.number;
        let reason = match self.end_of(kept.terms.ledger, parent.shard).await {
            Ok(Some(end)) if end.successors.contains(&number) => {
                sequencing.open_for_entries();
                return Ok(None);
            }
            Ok(Some(_)) => format!(
                "shard {number} takes no entries, since shard {} ended without it as a successor",
                parent.shard
            ),
            Ok(None) => format!(
                "shard {number} takes entries once shard {} ended with it as a successor",
                parent.shard
            ),
            // The leader noted the end before it removed the parent, and this
            // worker's routes will say so.
            Err(error) if error.category() == Category::NotFound => {
                return Err(Error::busy(format!(
                    "this worker doesn't know yet how shard {} ended",
                    parent.shard
                ))
                .with_source(error));
            }
            Err(error) => return Err(error),
        };
        Ok(Some(refusal(Cause::Parent, reason)))
    }

    // Why an end can't name its successors: one of them wasn't made to follow this
    // shard at the epoch at which it ends, so it may be gone or go soon.
    async fn strangers(
        &self,
        kept: &Kept,
        epoch: u64,
        successors: &[u32],
    ) -> Result<Option<WriteFailure>> {
        #[cfg(test)]
        if mutated(Mutation::NameAny) {
            return Ok(None);
        }

        let own = Parent {
            shard: kept.route.number,
            epoch,
        };
        for successor in successors {
            let shard = self.0.followed.find(kept.terms.ledger, *successor).await?;
            if shard.listed.parent != Some(own) {
                return Ok(Some(refusal(
                    Cause::Successor,
                    format!(
                        "shard {successor} wasn't created to follow shard {} at epoch {epoch}",
                        own.shard
                    ),
                )));
            }
        }
        Ok(None)
    }

    // The pages of the shards that have news, within `wait_ms`, and why others
    // didn't answer.
    async fn read_many(
        &self,
        from: NodeId,
        wanted: &[Wanted],
        limit: usize,
        wait_ms: u64,
    ) -> Result<(Vec<(ShardId, ReadOutcome)>, Bodies)> {
        let mut outcomes = Vec::new();
        let mut serving = Vec::new();
        for wanted in wanted {
            let found = self.serving(wanted.shard).and_then(|(kept, sequencing)| {
                self.check_client(from, &kept)?;
                kept.check_filled()?;
                Ok(sequencing)
            });
            match found {
                Ok(sequencing) => serving.push((*wanted, sequencing)),
                Err(error) => {
                    outcomes.push((wanted.shard, ReadOutcome::Failure(shard_failure(&error))));
                }
            }
        }

        let mut wait = Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
        if !outcomes.is_empty() {
            wait = wait.min(FAILURE_DELAY);
        }

        let deadline = Instant::now() + wait;
        let mut news: FuturesUnordered<_> = serving
            .iter()
            .map(|(wanted, sequencing)| sequencing.has_news(wanted.from, deadline))
            .collect();
        while matches!(news.next().await, Some(Ok(false))) {}
        drop(news);

        // The first that are read fill the answer first, so another begins each
        // time.
        if !serving.is_empty() {
            let turn = self.0.turn.fetch_add(1, Ordering::Relaxed) % serving.len();
            serving.rotate_left(turn);
        }

        let limit = limit.clamp(1, MAX_PAGE_ENTRIES);
        let (pages, bodies) = offload(move || pages(&serving, limit)).await?;
        outcomes.extend(pages);
        Ok((outcomes, bodies))
    }

    async fn tail_many(&self, from: NodeId, shards: Vec<ShardId>) -> Vec<(ShardId, TailOutcome)> {
        stream::iter(shards)
            .map(|shard| async move {
                let tail = async {
                    let (kept, sequencing) = self.serving(shard)?;
                    self.check_client(from, &kept)?;
                    sequencing.tail().await
                };
                let outcome = match tail.await {
                    Ok(tail) => TailOutcome::Tail(Box::new(tail)),
                    Err(error) => TailOutcome::Failure(shard_failure(&error)),
                };
                (shard, outcome)
            })
            .buffer_unordered(TAILS_AT_ONCE)
            .collect()
            .await
    }
}

// A page for each shard that has news, with an equal share of the answer for each
// but at least one entry, until the answer is full.
fn pages(
    serving: &[(Wanted, Arc<Sequencing>)],
    limit: usize,
) -> (Vec<(ShardId, ReadOutcome)>, Bodies) {
    let ready = serving
        .iter()
        .filter(|(wanted, sequencing)| wanted.from <= sequencing.sequencer.committed())
        .count()
        .max(1);
    let entries = (limit / ready).max(1);
    let share = MAX_PAGE_BYTES / u64::try_from(ready).unwrap_or(1);
    let mut left = MAX_PAGE_BYTES;
    let mut outcomes = Vec::new();
    let mut bodies = Vec::new();
    for (wanted, sequencing) in serving {
        if bodies.len() >= limit || left == 0 {
            break;
        }

        match sequencing.page(wanted.from, entries, share) {
            Ok((page, read)) => {
                if page.entries.is_empty() && page.trimmed.is_none() {
                    continue;
                }

                let size = page.entries.iter().map(|entry| entry.size_bytes).sum();
                left = left.saturating_sub(size);
                bodies.extend(read);
                outcomes.push((wanted.shard, ReadOutcome::Page(page)));
            }
            Err(error) => {
                outcomes.push((wanted.shard, ReadOutcome::Failure(shard_failure(&error))));
            }
        }
    }
    (outcomes, bodies)
}
