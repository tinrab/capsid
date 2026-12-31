// A fork of a ledger: a new ledger with what the source held through an
// index, at the same indexes, copied by the API from the source's sequencer
// into the fork's. The copy starts again from the fork's tail when it is
// interrupted, and ends with a release by the operator, so the fork starts
// unclaimed. A fork that can't be finished is removed.

use std::time::Duration;

use capsid_core::{Category, ErrorReport as _, diagnostic, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{
    LedgerId, RequestId,
    ledger::{
        Answer, Call, Fork, ForkRequest, Ledger, MAX_PAGE_ENTRIES, SnapshotObject, SnapshotRef,
        Tail,
    },
};
use tokio::time::{self, Instant};

use crate::{ApiState, control::ledgers as control, ledgers::Operator};

// How long a copy waits while the fork's sequencer starts or moves.
const COPY_TIMEOUT: Duration = Duration::from_mins(2);

const COPY_RETRY_INTERVAL: Duration = Duration::from_millis(500);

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
    let Some(Fork { at, .. }) = fork.fork else {
        return Ok(fork);
    };
    let copy = Copy {
        state,
        operator: &operator,
        source: &source,
        fork: fork.id,
        at,
    };
    let deadline = Instant::now() + COPY_TIMEOUT;
    match retried(deadline, || copy.run()).await {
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

// Makes the ledger that takes the copy, through the source's tail unless the
// request names an index.
async fn start(operator: &Operator, source: &Ledger, request: ForkRequest) -> Result<Ledger> {
    let deadline = Instant::now() + COPY_TIMEOUT;
    let newest = retried(deadline, || tail(operator, source.id)).await?.next - 1;
    let through = request.at.unwrap_or(newest);
    if through > newest {
        return Err(Error::invalid(format!(
            "index {through} is past ledger {}'s last, {newest}",
            source.name
        )));
    }

    // Says so before there is a ledger if the source no longer has the index.
    retried(deadline, || base(operator, source, through)).await?;
    operator
        .state
        .call(control::Fork {
            source: source.id,
            request,
            through,
        })
        .await
}

// The snapshot that a copy through `at` starts from, unless the source has
// every entry from the first.
async fn base(operator: &Operator, source: &Ledger, at: u64) -> Result<Option<SnapshotRef>> {
    let first = tail(operator, source.id).await?.first;
    let base = snapshots(operator, source.id)
        .await?
        .into_iter()
        .rev()
        .find(|snapshot| snapshot.index <= at);
    let reaches = base.as_ref().map_or(1, |snapshot| snapshot.index + 1);
    if reaches < first {
        return Err(Error::invalid(format!(
            "index {at} is below the oldest snapshot ledger {} keeps",
            source.name
        )));
    }
    Ok(base)
}

// Runs `attempt` again while the ledger it calls is busy or its outcome is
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

async fn tail(operator: &Operator, ledger: LedgerId) -> Result<Tail> {
    match operator.send(ledger, Call::Tail, Vec::new()).await? {
        (Answer::Tail(tail), _) => Ok(tail),
        _ => Err(Error::unexpected_reply("the ledger's sequencer")),
    }
}

async fn snapshots(operator: &Operator, ledger: LedgerId) -> Result<Vec<SnapshotRef>> {
    match operator.send(ledger, Call::Snapshots, Vec::new()).await? {
        (Answer::Snapshots { snapshots }, _) => Ok(snapshots),
        _ => Err(Error::unexpected_reply("the ledger's sequencer")),
    }
}

struct Copy<'a> {
    state: &'a ApiState,

    operator: &'a Operator,

    source: &'a Ledger,

    fork: LedgerId,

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
                self.operator.send(self.source.id, read, Vec::new()).await?
            else {
                return Err(Error::unexpected_reply("the ledger's sequencer"));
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
            match self.operator.send(self.fork, import, bodies).await? {
                (Answer::Imported { next: after }, _) => next = after,
                _ => return Err(Error::unexpected_reply("the ledger's sequencer")),
            }
        }

        let finish = Call::FinishImport {
            request_id: RequestId::from_uuid(self.fork.as_uuid()),
        };
        self.operator.send(self.fork, finish, Vec::new()).await?;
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
            let part = self.operator.send(self.source.id, read, Vec::new()).await;
            // The next try starts from another one.
            let part = part.map_err(|error| match error.category() {
                Category::NotFound => {
                    Error::busy("the source dropped the snapshot during the copy")
                        .with_source(error)
                }
                _ => error,
            });
            let (Answer::SnapshotPart { .. }, bodies) = part? else {
                return Err(Error::unexpected_reply("the ledger's sequencer"));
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
                holder: base.holder,
                objects: base.objects,
            };
            match self.operator.send(self.fork, import, vec![data]).await? {
                (Answer::Snapshot(_), _) => return Ok(()),
                (Answer::Part { offset: taken }, _) if !last && taken == offset + size => {
                    offset = taken;
                }
                _ => return Err(Error::unexpected_reply("the ledger's sequencer")),
            }
        }
    }

    async fn keep(&self, index: u64, list: &[u8]) -> Result<()> {
        let objects = SnapshotObject::parse_list(list)?;
        self.state
            .call(control::KeepObjects {
                ledger: self.fork,
                index,
                objects,
            })
            .await
    }
}
