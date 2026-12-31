// The entries of a shard on their way in: whether the shard takes them, which of
// them an earlier try wrote, and what their writers hear.

use std::sync::{Arc, atomic::Ordering};

use capsid_core::{Category, len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    ledger::{
        Answer, Append, AppendOutcome, Appended, Cause, Claimed, EntryKind, WriteFailure, Writer,
    },
    private_network::LedgerTerms,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use tokio::time::Instant;

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    entry::{self, Stamp},
    ledgers::Kept,
    sequencing::{
        MAJORITY_TIMEOUT, RATE_INTERVAL, Sequencing, WriteKey,
        head::{Failure, Head, Refused, write_failure},
        unknown,
        window::{Window, Written, digest},
    },
};

// An entry on its way in, with what its writer expects of the shard.
#[derive(Debug, Clone)]
pub(crate) struct Write {
    pub writer: Writer,

    pub request_id: RequestId,

    pub kind: EntryKind,

    pub data: Vec<u8>,

    pub successors: Vec<u32>,

    pub epoch: Option<u64>,

    pub expect_next: Option<u64>,
}

impl Write {
    fn key(&self) -> WriteKey {
        (self.writer.retrying(), self.request_id)
    }
}

// What came of one write.
type Outcome = Result<Written, Box<WriteFailure>>;

// The entries that go in with one sync, and what they leave.
struct Batch {
    head: Head,

    // The index that the next of them gets.
    next: u64,

    bytes: u64,

    entries: Vec<Vec<u8>>,
}

impl Sequencing {
    // Writes entries in their order with one sync, up to the first that isn't
    // taken, whose outcome is then the last.
    async fn write(self: &Arc<Self>, writes: Vec<Write>, now: UnixMillis) -> Result<Vec<Outcome>> {
        let turns = writes.iter().any(|write| write.kind != EntryKind::Data);
        let mut outcomes = self
            .blocking(move |sequencing| sequencing.place(&writes, now))
            .await?;
        let last = outcomes.iter().flatten().map(|written| written.index).max();
        if let Some(last) = last
            && let Err(error) = self.confirmed(last).await
        {
            let failure = write_failure(&unknown(error));
            let committed = self.sequencer.committed();
            for outcome in &mut outcomes {
                if outcome
                    .as_ref()
                    .is_ok_and(|written| written.index > committed)
                {
                    *outcome = Err(failure.clone());
                }
            }
        }

        // The successors take over only once a majority of the replicas hold the
        // end.
        if let Some(Err(refused)) = outcomes.last_mut()
            && let Some(end) = &refused.ended
            && self.confirmed(end.index).await.is_err()
        {
            **refused = WriteFailure::new(
                Category::Busy,
                "the shard is ending, and no majority of its replicas confirmed it yet".to_owned(),
            );
        }

        if turns {
            self.claims.notify_one();
        }
        Ok(outcomes)
    }

    async fn confirmed(&self, index: u64) -> Result<()> {
        self.sequencer
            .wait(index, Instant::now() + MAJORITY_TIMEOUT)
            .await
    }

    pub(crate) async fn append(
        self: &Arc<Self>,
        writer: Writer,
        appends: Vec<Append>,
        bodies: Vec<Vec<u8>>,
        now: UnixMillis,
    ) -> Result<Answer> {
        if appends.is_empty() || appends.len() != bodies.len() {
            return Err(Error::invalid(
                "an append has at least one entry, each with one body",
            ));
        }

        let count = appends.len();
        let writes = appends
            .into_iter()
            .zip(bodies)
            .map(|(append, data)| Write {
                writer,
                request_id: append.request_id,
                kind: EntryKind::Data,
                data,
                successors: Vec::new(),
                epoch: append.epoch,
                expect_next: append.expect_next,
            })
            .collect();
        let generation = self.generation();
        let outcomes = self
            .write(writes, now)
            .await?
            .into_iter()
            .map(|outcome| match outcome {
                Ok(written) => AppendOutcome::Appended(Appended {
                    index: written.index,
                    epoch: written.epoch,
                    generation,
                }),
                Err(failure) => AppendOutcome::Failed(failure),
            })
            .collect();
        Ok(appended(outcomes, count))
    }

    // Writes a claim, a release, or an end.
    pub(crate) async fn turn(self: &Arc<Self>, write: Write, now: UnixMillis) -> Result<Answer> {
        let outcome = self.write(vec![write], now).await?.pop();
        Ok(
            match outcome.ok_or_else(|| Error::internal("a write has no outcome"))? {
                Ok(written) => Answer::Claimed(Claimed {
                    epoch: written.epoch,
                    index: written.index,
                    generation: self.generation(),
                }),
                Err(failure) => Answer::Failed(failure),
            },
        )
    }

    fn place(&self, writes: &[Write], now: UnixMillis) -> Result<Vec<Outcome>> {
        let kept = self.kept();
        // A retry that arrived beside the first try waits for this lock, which
        // every append to the log holds.
        let mut window = lock(&self.window);
        window.expire(now);
        let size = writes.iter().map(|write| len_u64(write.data.len())).sum();
        if self.is_full(&kept.terms, size) {
            self.trim_expired(&window)?;
        }

        let mut batch = Batch {
            head: self.head(),
            next: self.sequencer.next(),
            bytes: 0,
            entries: Vec::new(),
        };
        let mut outcomes: Vec<Outcome> = Vec::new();
        let mut placed = Vec::new();
        for write in writes {
            let next = batch.next;
            let outcome = self.take(&kept, &window, &mut batch, write, now);
            let ended = outcome.is_err();
            if batch.next > next {
                placed.push(outcomes.len());
            }

            outcomes.push(outcome.map_err(Failure::told));
            if ended {
                break;
            }
        }

        if batch.entries.is_empty() {
            return Ok(outcomes);
        }

        let mut tried = false;
        let appended = self.sequencer.append(|_| {
            tried = true;
            Ok::<_, Error>(((), batch.entries))
        });
        if let Err(error) = appended {
            let failure = write_failure(&if tried { unknown(error) } else { error });
            for position in placed {
                outcomes[position] = Err(failure.clone());
            }
            return Ok(outcomes);
        }

        for position in placed {
            if let Ok(written) = &outcomes[position] {
                window.insert(writes[position].key(), written.clone());
                if written.kind == EntryKind::Data {
                    self.appends.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        *lock(&self.head) = batch.head;
        self.append_bytes.fetch_add(batch.bytes, Ordering::Relaxed);
        Ok(outcomes)
    }

    // Finds the entry that an earlier try of a write made, or adds one to the
    // batch if the shard takes it.
    fn take(
        &self,
        kept: &Kept,
        window: &Window,
        batch: &mut Batch,
        write: &Write,
        now: UnixMillis,
    ) -> Result<Written, Failure> {
        let Kept { terms, route } = kept;
        let size = len_u64(write.data.len());
        if size > terms.entry_bytes {
            return Err(Error::invalid(format!(
                "an entry holds at most {} bytes",
                terms.entry_bytes
            ))
            .into());
        }

        let index = batch.next;
        let refused = |head: &Head, refused: Refused| refused.at(head, index, route.holder.clone());
        let digest = digest(write.kind, &write.successors, &write.data);
        if let Some(earlier) = self.earlier(window, write, &digest)? {
            return earlier.map_err(|error| refused(&batch.head, error));
        }

        let after = batch
            .head
            .next(write, index, now)
            .and_then(|after| self.check_place(kept, write, index).map(|()| after))
            .map_err(|error| refused(&batch.head, error))?;
        match write.kind {
            EntryKind::Data => {
                self.admit_data(terms, batch.bytes + size)?;
                self.admit_rate(terms, batch)?;
            }
            // Whoever makes room needs the claim first.
            EntryKind::Claim => self.admit_rate(terms, batch)?,
            EntryKind::Release | EntryKind::End => {}
        }

        let stamp = Stamp {
            epoch: after.epoch,
            claim: after
                .holder
                .as_ref()
                .filter(|_| write.kind == EntryKind::Data)
                .map(|holder| holder.index),
            kind: write.kind,
            writer: write.writer,
            request_id: write.request_id,
            committed_at: after.at,
            successors: write.successors.clone(),
        };
        batch.entries.push(entry::encode(&stamp, &write.data)?);
        if write.kind == EntryKind::Data {
            batch.bytes += size;
        }

        batch.next += 1;
        let written = Written {
            digest,
            index,
            epoch: after.epoch,
            kind: write.kind,
            at: after.at,
        };
        batch.head = after;
        Ok(written)
    }

    // What the log says against a write at `index`.
    fn check_place(&self, kept: &Kept, write: &Write, index: u64) -> Result<(), Refused> {
        if let Some(expected) = write.expect_next.filter(|expected| *expected != index) {
            return Err(Refused::new(
                Cause::ExpectNext,
                format!("the shard's next index is {index}, not {expected}"),
            ));
        }

        let unsaved = write.kind == EntryKind::End
            && kept.route.parent.is_some()
            && self.sequencer.kept_snapshots().is_empty();
        #[cfg(test)]
        let unsaved = unsaved && !mutated(Mutation::EndUnsaved);
        if unsaved {
            return Err(Refused::new(
                Cause::Snapshot,
                "the shard needs a snapshot of its own before it ends, since its parent stays until then"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    // The entry that an earlier try of this write made, or why there can't be
    // one that anybody would find.
    fn earlier(
        &self,
        window: &Window,
        write: &Write,
        digest: &ContentDigest,
    ) -> Result<Option<Result<Written, Refused>>> {
        let found = window.find(&write.key());
        #[cfg(test)]
        let found = found.filter(|_| !mutated(Mutation::SkipWindow));
        if let Some(written) = found {
            let answer = written.answers(write.kind, digest);
            return Ok(Some(answer.map(|()| written.clone())));
        }

        let expected = write
            .expect_next
            .filter(|expected| (1..self.sequencer.next()).contains(expected));
        #[cfg(test)]
        let expected = expected.filter(|_| !mutated(Mutation::SkipPlace));
        let Some(expected) = expected else {
            return Ok(None);
        };
        let store = lock(self.sequencer.store());
        if expected < store.first() {
            return Ok(Some(Err(Refused::new(
                Cause::Trimmed,
                format!("index {expected} was trimmed, so nobody can tell what was there"),
            ))));
        }

        let read = store.read(expected, expected, 1, u64::MAX)?;
        let Some(entry) = read.first() else {
            return Ok(None);
        };
        let (key, written) = Written::read(entry)?;
        if key != write.key() {
            return Ok(None);
        }

        let answer = written.answers(write.kind, digest);
        Ok(Some(answer.map(|()| written)))
    }

    fn is_full(&self, terms: &LedgerTerms, size: u64) -> bool {
        lock(self.sequencer.store()).stored_bytes() + size > terms.max_bytes
    }

    // The rate counts syncs, so the entries of a batch count once.
    fn admit_rate(&self, terms: &LedgerTerms, batch: &Batch) -> Result<(), Failure> {
        if !batch.entries.is_empty() {
            return Ok(());
        }

        let mut rate = lock(&self.rate);
        let passed = rate.started.elapsed();
        if passed >= RATE_INTERVAL {
            rate.started = Instant::now();
            rate.count = 0;
        }

        if rate.count >= terms.append_rate {
            let reason = format!(
                "the shard takes at most {} appends a second",
                terms.append_rate
            );
            let wait = RATE_INTERVAL.saturating_sub(passed);
            return Err(Failure::Refused(Box::new(WriteFailure {
                retry_after_ms: Some(u64::try_from(wait.as_millis()).map_err(Error::from)? + 1),
                ..WriteFailure::new(Category::QuotaExceeded, reason)
            })));
        }

        rate.count += 1;
        Ok(())
    }

    pub(crate) fn admit_data(&self, terms: &LedgerTerms, size: u64) -> Result<()> {
        if let Some(reason) = &terms.spent {
            return Err(Error::quota_exceeded(reason.clone()));
        }

        if terms.storage_full {
            return Err(Error::storage_full(
                "the project's ledgers hold their ledger_mib quota; snapshot and trim to make room",
            ));
        }

        if self.is_full(terms, size) {
            return Err(Error::storage_full(format!(
                "the shard holds {} of its {} bytes; snapshot and trim to make room",
                lock(self.sequencer.store()).stored_bytes(),
                terms.max_bytes
            )));
        }
        Ok(())
    }
}

// The answer to an append of `count` entries, of which those after the first
// that wasn't taken weren't tried.
pub(crate) fn appended(mut outcomes: Vec<AppendOutcome>, count: usize) -> Answer {
    let after = outcomes.len().saturating_sub(1);
    outcomes.resize(count, AppendOutcome::Skipped { after });
    Answer::Appended { outcomes }
}
