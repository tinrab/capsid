// A fork of a ledger: a new ledger with the same shards but those that ended,
// each with what the source's held through an index, at the same indexes, copied
// by the API from the source's sequencer into the fork's. The copy of a shard
// starts again from the fork's tail when it is interrupted, and ends with a
// release by the operator if the source was claimed, so the fork starts
// unclaimed. A fork that can't be finished is removed.

use std::{collections::BTreeMap, time::Duration};

use capsid_core::{Category, ErrorReport as _, diagnostic, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{
    LedgerId, RequestId,
    ledger::{
        Answer, Call, ForkRequest, Ledger, MAX_PAGE_ENTRIES, Shard, SnapshotObject, SnapshotRef,
        Tail,
    },
};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use tokio::time::{self, Instant};

use crate::{ApiState, control::ledgers as control, ledgers::Operator};

// How many shards are copied at a time.
const CONCURRENT_SHARDS: usize = 8;

// How long the copy of a shard waits while the fork's sequencer starts or moves.
const COPY_TIMEOUT: Duration = Duration::from_mins(2);

const COPY_RETRY_INTERVAL: Duration = Duration::from_millis(500);

// Who an unexpected reply comes from.
const SEQUENCER: &str = "the ledger's sequencer";

pub(crate) async fn fork(state: &ApiState, source: Ledger, request: ForkRequest) -> Result<Ledger> {
    let operator = Operator {
        state: state.clone(),
    };
    let found = state
        .call(control::FindFork {
            source: source.id,
            request: request.clone(),
        })
        .await?;
    let fork = match found {
        Some(fork) => fork,
        None => start(&operator, &source, request).await?,
    };
    if fork.source.is_none() {
        return Ok(fork);
    }

    match copy(&operator, &source, &fork).await {
        Ok(()) => state.call(control::FinishFork { ledger: fork.id }).await,
        Err(error) => {
            let gone = matches!(
                error.category(),
                Category::Conflict | Category::NotFound | Category::InvalidInput
            );
            if gone {
                let cancelled = state.call(control::CancelFork { ledger: fork.id }).await;
                if let Err(error) = cancelled {
                    diagnostic::warning!(
                        "could not remove ledger {}, whose copy failed: {}",
                        fork.name,
                        error.report()
                    );
                }
            }
            Err(error)
        }
    }
}

async fn copy(operator: &Operator, source: &Ledger, fork: &Ledger) -> Result<()> {
    let mut copies = Vec::new();
    for shard in shards(operator, fork.id).await? {
        if let Some(at) = shard.copied_through {
            let copy = Copy {
                operator,
                source: Numbered {
                    ledger: source.id,
                    shard: shard.number,
                },
                fork: Numbered {
                    ledger: fork.id,
                    shard: shard.number,
                },
                request: RequestId::from_uuid(shard.id.as_uuid()),
                at,
            };
            copies.push(async move { retried(Instant::now() + COPY_TIMEOUT, || copy.run()).await });
        }
    }

    stream::iter(copies)
        .buffer_unordered(CONCURRENT_SHARDS)
        .try_collect()
        .await
}

// Makes the ledger that takes the copy, through the tail of each of the
// source's shards unless the request names an index.
async fn start(operator: &Operator, source: &Ledger, request: ForkRequest) -> Result<Ledger> {
    let mut shards = shards(operator, source.id).await?;
    shards.retain(Shard::is_current);
    if request.at.is_some() && shards.len() != 1 {
        return Err(Error::invalid(format!(
            "an index is of one shard, and ledger {} has {}",
            source.name,
            shards.len()
        )));
    }

    let mut ends = Vec::new();
    for shard in shards {
        let shard = Numbered {
            ledger: source.id,
            shard: shard.number,
        };
        ends.push(async move {
            end(operator, shard, request.at)
                .await
                .map(|through| (shard.shard, through))
        });
    }

    let ends = stream::iter(ends).buffer_unordered(CONCURRENT_SHARDS);
    let through: BTreeMap<u32, u64> = ends.try_collect().await?;
    operator
        .state
        .call(control::Fork {
            source: source.id,
            request,
            through,
        })
        .await
}

// The index through which a copy of a shard goes: `at`, if it still can.
async fn end(operator: &Operator, shard: Numbered, at: Option<u64>) -> Result<u64> {
    let deadline = Instant::now() + COPY_TIMEOUT;
    let tail = retried(deadline, || tail(operator, shard)).await?;
    if tail.ended.is_some() {
        return Err(Error::busy(format!(
            "shard {} has just ended, and its successors aren't known yet; ask again",
            shard.shard
        )));
    }

    let newest = tail.next - 1;
    let through = at.unwrap_or(newest);
    if through > newest {
        return Err(Error::invalid(format!(
            "index {through} is past the last of shard {}, {newest}",
            shard.shard
        )));
    }

    // Says so before there is a ledger if the source no longer has the index.
    retried(deadline, || base(operator, shard, through)).await?;
    Ok(through)
}

// The snapshot that a copy through `at` starts from, unless the source has
// every entry from the first.
async fn base(operator: &Operator, source: Numbered, at: u64) -> Result<Option<SnapshotRef>> {
    let first = tail(operator, source).await?.first;
    let base = snapshots(operator, source)
        .await?
        .into_iter()
        .rev()
        .find(|snapshot| snapshot.index <= at);
    let reaches = base.as_ref().map_or(1, |snapshot| snapshot.index + 1);
    if reaches < first {
        return Err(Error::invalid(format!(
            "index {at} is below the oldest snapshot that shard {} keeps",
            source.shard
        )));
    }
    Ok(base)
}

// Runs `attempt` again while the shard it calls is busy or its outcome is
// unknown, until `deadline`.
async fn retried<T, F>(deadline: Instant, attempt: impl Fn() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    loop {
        match attempt().await {
            Err(error)
                if matches!(error.category(), Category::Busy | Category::TimedOut)
                    && Instant::now() < deadline =>
            {
                time::sleep(COPY_RETRY_INTERVAL).await;
            }
            result => return result,
        }
    }
}

// A shard as the operator's calls name it.
#[derive(Clone, Copy)]
struct Numbered {
    ledger: LedgerId,

    shard: u32,
}

impl Numbered {
    async fn send(
        self,
        operator: &Operator,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        operator.send(self.ledger, self.shard, call, bodies).await
    }
}

async fn shards(operator: &Operator, ledger: LedgerId) -> Result<Vec<Shard>> {
    let mut shards: Vec<Shard> = Vec::new();
    loop {
        let after = shards.last().map(|shard| shard.number);
        let page = operator
            .state
            .call(control::ListShards { ledger, after })
            .await?;
        if page.is_empty() {
            return Ok(shards);
        }

        shards.extend(page.into_iter().map(|status| status.shard));
    }
}

async fn tail(operator: &Operator, shard: Numbered) -> Result<Tail> {
    match shard.send(operator, Call::Tail, Vec::new()).await? {
        (Answer::Tail(tail), _) => Ok(tail),
        _ => Err(Error::unexpected_reply(SEQUENCER)),
    }
}

async fn snapshots(operator: &Operator, shard: Numbered) -> Result<Vec<SnapshotRef>> {
    match shard.send(operator, Call::Snapshots, Vec::new()).await? {
        (Answer::Snapshots { snapshots }, _) => Ok(snapshots),
        _ => Err(Error::unexpected_reply(SEQUENCER)),
    }
}

struct Copy<'a> {
    operator: &'a Operator,

    source: Numbered,

    fork: Numbered,

    // Of the release that ends the copy.
    request: RequestId,

    at: u64,
}

impl Copy<'_> {
    // Copies what the fork lacks, from its tail on.
    async fn run(&self) -> Result<()> {
        let mut next = tail(self.operator, self.fork).await?.next;
        // The release that ends the copy is in.
        if next > self.at + 1 {
            return Ok(());
        }

        if next == 1
            && let Some(base) = base(self.operator, self.source, self.at).await?
        {
            self.snapshot(&base).await?;
            next = base.index + 1;
        }

        while next <= self.at {
            let read = Call::Read {
                from: next,
                limit: MAX_PAGE_ENTRIES,
                wait_ms: 0,
            };
            let (Answer::Page(page), mut bodies) =
                self.source.send(self.operator, read, Vec::new()).await?
            else {
                return Err(Error::unexpected_reply(SEQUENCER));
            };
            if page.trimmed.is_some() {
                return Err(Error::conflict(format!(
                    "the source was trimmed past index {next} during the copy"
                )));
            }

            let mut entries = page.entries;
            let kept = entries
                .iter()
                .take_while(|entry| entry.index <= self.at)
                .count();
            entries.truncate(kept);
            bodies.truncate(kept);
            if entries.is_empty() {
                return Err(Error::busy(format!(
                    "the source sent no entries from index {next}"
                )));
            }

            let import = Call::ImportEntries { entries };
            match self.fork.send(self.operator, import, bodies).await? {
                (Answer::Imported { next: after }, _) => next = after,
                _ => return Err(Error::unexpected_reply(SEQUENCER)),
            }
        }

        let finish = Call::FinishImport {
            request_id: self.request,
        };
        self.fork.send(self.operator, finish, Vec::new()).await?;
        Ok(())
    }

    // Copies the source's snapshot at `base` in parts as the start of the
    // fork's log; a snapshot of objects keeps its objects for the fork too.
    async fn snapshot(&self, base: &SnapshotRef) -> Result<()> {
        let mut offset = 0;
        let mut list = Vec::new();
        loop {
            let read = Call::GetSnapshot {
                index: Some(base.index),
                offset,
            };
            let part = self.source.send(self.operator, read, Vec::new()).await;
            // The next try starts from another one.
            let part = part.map_err(|error| match error.category() {
                Category::NotFound => {
                    Error::busy("the source dropped the snapshot during the copy")
                        .with_source(error)
                }
                _ => error,
            });
            let (Answer::SnapshotPart { .. }, bodies) = part? else {
                return Err(Error::unexpected_reply(SEQUENCER));
            };
            // no-slop-allow: no-discarded-error -- the error is the bodies themselves, and the message says what was wrong
            let [data] = <[Vec<u8>; 1]>::try_from(bodies)
                .map_err(|_| Error::internal("a snapshot part carries one body"))?;
            let size = len_u64(data.len());
            let last = offset + size >= base.size_bytes;
            if base.objects {
                list.extend_from_slice(&data);
                if last {
                    self.keep(base.index, &list).await?;
                }
            }

            let import = Call::ImportSnapshot {
                index: base.index,
                offset,
                last,
                epoch: base.epoch,
                holder: base.holder.clone(),
                objects: base.objects,
            };
            match self.fork.send(self.operator, import, vec![data]).await? {
                (Answer::Snapshot(_), _) => return Ok(()),
                (Answer::Part { offset: taken }, _) if !last && taken == offset + size => {
                    offset = taken;
                }
                _ => return Err(Error::unexpected_reply(SEQUENCER)),
            }
        }
    }

    async fn keep(&self, index: u64, list: &[u8]) -> Result<()> {
        let objects = SnapshotObject::parse_list(list)?;
        self.operator
            .state
            .call(control::KeepObjects {
                ledger: self.fork.ledger,
                shard: self.fork.shard,
                index,
                objects,
            })
            .await
    }
}
