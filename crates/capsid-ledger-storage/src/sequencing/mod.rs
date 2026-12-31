// The sequencer of one shard at one generation, as the ledger sees it: what its
// last entry left, the window of recent writes that a retry is answered
// from, the append rate, and a snapshot on its way in.
//
// Fencing. Until the first claim, any writer with append access appends. A
// claim appends an entry with the next epoch and its writer as the holder;
// from then on a data entry, a snapshot, or a trim must come from the
// holder's attempt and name the current epoch, and a release must too. After
// a release only a claim is taken. The epoch and the holder after any entry
// follow from that entry and the claim it names (`Head::after`), so a new
// sequencer reads them from the last entry, or from the snapshot when the log
// is trimmed to it.
//
// Retries. A write is recognized by its writer's instance (or the operator)
// and its request ID, for `DEDUPE_WINDOW_MS` after it was written, and for as
// long as its entry exists if it names the index that it expects. A retry
// with the same content gets the first answer, before the claim or anything
// else is checked, and one with other content is refused. A new sequencer
// reads the window back from the entries of that time, so a trim keeps them.
//
// Answers. A write that fails before its entry was written says that it
// wasn't done. After that, nobody knows until a majority has the entry or a
// later sequencer went without it, so any failure is a timeout.
//
// Locks. The window's orders the writes; the log's progress comes after it,
// and the log's store last. Whoever needs progress and store takes them in
// this order, or one at a time.

mod head;
mod snapshots;
mod window;

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_core::{Category, len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, ShardId,
    ledger::{
        Answer, Appended, Call, Cause, Claimed, EntryHeader, EntryKind, MAX_PAGE_BYTES,
        MAX_PAGE_ENTRIES, MAX_WAIT_MS, PageHeader, ShardUse, Tail, Trimmed, WriteFailure, Writer,
        check_claim_data,
    },
    private_network::LedgerTerms,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_quorum::offload;
use capsid_segment_log::Sequencer;
use tokio::{
    sync::{Mutex as AsyncMutex, Notify},
    time::Instant,
};

pub(crate) use self::window::WriteKey;
#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    entry::{self, Stamp},
    ledgers::Kept,
    sequencing::{
        head::{Failure, Head, Refused},
        snapshots::{Part, Upload, reference},
        window::{Window, Written, digest, rebuild},
    },
};

// How long an append waits for a majority of the replicas.
const MAJORITY_TIMEOUT: Duration = Duration::from_secs(30);

// How long an append rate is counted before it starts over.
const RATE_INTERVAL: Duration = Duration::from_secs(1);

// An entry on its way in, with what its writer expects of the shard.
pub(crate) struct Write {
    writer: Writer,

    request_id: RequestId,

    kind: EntryKind,

    data: Vec<u8>,

    epoch: Option<u64>,

    expect_next: Option<u64>,
}

impl Write {
    fn key(&self) -> WriteKey {
        (self.writer.retrying(), self.request_id)
    }
}

struct Rate {
    started: Instant,

    count: u32,
}

pub(crate) struct Sequencing {
    pub shard: ShardId,

    pub sequencer: Sequencer,

    kept: Mutex<Kept>,

    window: Mutex<Window>,

    head: Mutex<Head>,

    rate: Mutex<Rate>,

    upload: AsyncMutex<Option<Upload>>,

    // How far the last trim may go once the entries before that are older
    // than the window.
    trimmable: AtomicU64,

    appends: AtomicU64,

    append_bytes: AtomicU64,

    // What the leader was last told.
    reported: Mutex<Option<ShardUse>>,

    // Told of each claim and release, which the leader hears of at once.
    claims: Arc<Notify>,
}

// The error of a write that failed after this worker's replica had it.
fn unknown(error: Error) -> Error {
    #[cfg(test)]
    if mutated(Mutation::FailAsNotDone) {
        return error;
    }
    Error::timed_out("it was written, but no majority of the replicas confirmed it")
        .with_source(error)
}

// The one body that a call comes with.
fn one_body(bodies: Vec<Vec<u8>>, what: &str) -> Result<Vec<u8>> {
    // no-slop-allow: no-discarded-error -- the error is the bodies themselves, and the message says what was wrong
    let [data] = <[Vec<u8>; 1]>::try_from(bodies)
        .map_err(|_| Error::invalid(format!("{what} carries one body")))?;
    Ok(data)
}

// The answer to a write, or the failure that its caller gets in its place.
fn answered(result: Result<Answer, Failure>) -> Result<Answer> {
    match result {
        Ok(answer) => Ok(answer),
        Err(Failure::Refused(failure)) => Ok(Answer::Failed(failure)),
        Err(Failure::Failed(error)) => Err(error),
    }
}

impl Sequencing {
    // The shard's state after a new sequencer started: the head from the last
    // entry, and the window from the entries of its time.
    pub(crate) async fn open(
        sequencer: Sequencer,
        kept: Kept,
        claims: Arc<Notify>,
        now: UnixMillis,
    ) -> Result<Self> {
        let store = Arc::clone(sequencer.store());
        let (head, window) = offload(move || rebuild(&lock(&store), now)).await??;
        Ok(Self {
            shard: kept.route.id,
            sequencer,
            kept: Mutex::new(kept),
            window: Mutex::new(window),
            head: Mutex::new(head),
            rate: Mutex::new(Rate {
                started: Instant::now(),
                count: 0,
            }),
            upload: AsyncMutex::new(None),
            trimmable: AtomicU64::new(0),
            appends: AtomicU64::new(0),
            append_bytes: AtomicU64::new(0),
            reported: Mutex::new(None),
            claims,
        })
    }

    pub(crate) fn generation(&self) -> u64 {
        self.sequencer.route().generation
    }

    pub(crate) fn update(&self, kept: &Kept) {
        self.sequencer.keep_snapshots(kept.terms.keep_snapshots);
        *lock(&self.kept) = kept.clone();
    }

    fn kept(&self) -> Kept {
        lock(&self.kept).clone()
    }

    fn head(&self) -> Head {
        lock(&self.head).clone()
    }

    // Runs work that reads, writes, or syncs files off the async threads.
    async fn blocking<T: Send + 'static, E: From<Error> + Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce(&Self) -> Result<T, E> + Send + 'static,
    ) -> Result<T, E> {
        let sequencing = Arc::clone(self);
        offload(move || work(&sequencing)).await?
    }

    pub(crate) async fn call(
        self: &Arc<Self>,
        call: Call,
        bodies: Vec<Vec<u8>>,
        now: UnixMillis,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let importing = matches!(
            call,
            Call::ImportSnapshot { .. } | Call::ImportEntries { .. } | Call::FinishImport { .. }
        );
        let kept = self.kept();
        match (kept.route.copying, importing) {
            (true, false) if call != Call::Tail => {
                return Err(Error::busy(format!(
                    "{} is still being filled with its entries",
                    kept.label()
                )));
            }
            (false, true) => {
                return Err(Error::conflict(format!(
                    "{} is not being filled",
                    kept.label()
                )));
            }
            _ => {}
        }

        let answer = match call {
            Call::Append {
                writer,
                request_id,
                epoch,
                expect_next,
            } => {
                let write = Write {
                    writer,
                    request_id,
                    kind: EntryKind::Data,
                    data: one_body(bodies, "an append")?,
                    epoch,
                    expect_next,
                };
                self.write(write, now).await?
            }
            Call::Claim {
                writer,
                request_id,
                expect_next,
            } => {
                let data = one_body(bodies, "a claim")?;
                let text = str::from_utf8(&data).map_err(|error| {
                    Error::invalid("what a claim says of its holder is text").with_source(error)
                })?;
                check_claim_data(text)?;
                let write = Write {
                    writer,
                    request_id,
                    kind: EntryKind::Claim,
                    data,
                    epoch: None,
                    expect_next,
                };
                self.write(write, now).await?
            }
            Call::Release {
                writer,
                request_id,
                epoch,
            } => {
                let write = Write {
                    writer,
                    request_id,
                    kind: EntryKind::Release,
                    data: Vec::new(),
                    epoch: Some(epoch),
                    expect_next: None,
                };
                self.write(write, now).await?
            }
            Call::Tail => Answer::Tail(self.tail().await?),
            Call::PutSnapshot {
                writer,
                request_id,
                epoch,
                index,
                offset,
                last,
                objects,
            } => {
                let part = Part {
                    index,
                    offset,
                    last,
                    objects,
                };
                let data = one_body(bodies, "a part of a snapshot")?;
                answered(
                    self.put_snapshot(writer, request_id, epoch, part, data)
                        .await,
                )?
            }
            Call::Snapshots => Answer::Snapshots {
                snapshots: lock(self.sequencer.store())
                    .snapshots()
                    .iter()
                    .map(reference)
                    .collect(),
            },
            Call::ImportSnapshot {
                index,
                offset,
                last,
                epoch,
                holder,
                objects,
            } => {
                let part = Part {
                    index,
                    offset,
                    last,
                    objects,
                };
                let head = Head {
                    epoch,
                    holder,
                    ..Head::default()
                };
                let data = one_body(bodies, "a part of a snapshot")?;
                self.import_snapshot(part, head, data).await?
            }
            Call::ImportEntries { entries } => self.import_entries(entries, bodies).await?,
            Call::FinishImport { request_id } => self.finish_import(request_id, now).await?,
            Call::Trim {
                writer,
                epoch,
                through,
            } => answered(self.trim(writer, epoch, through, now).await)?,
            // The two calls that answer with bodies.
            Call::Read {
                from,
                limit,
                wait_ms,
            } => return self.read(from, limit, wait_ms).await,
            Call::GetSnapshot { index, offset } => return self.get_snapshot(index, offset).await,
        };
        Ok((answer, Vec::new()))
    }

    // Writes an entry, or finds the one of an earlier try, and answers once a
    // majority of the replicas hold it.
    async fn write(self: &Arc<Self>, write: Write, now: UnixMillis) -> Result<Answer> {
        let written = match self
            .blocking(move |sequencing| sequencing.place(write, now))
            .await
        {
            Ok(written) => written,
            Err(failure) => return answered(Err(failure)),
        };
        self.sequencer
            .wait(written.index, Instant::now() + MAJORITY_TIMEOUT)
            .await
            .map_err(unknown)?;
        if written.kind != EntryKind::Data {
            self.claims.notify_one();
        }

        let Written { index, epoch, .. } = written;
        let generation = self.generation();
        Ok(match written.kind {
            EntryKind::Data => Answer::Appended(Appended {
                index,
                epoch,
                generation,
            }),
            EntryKind::Claim | EntryKind::Release => Answer::Claimed(Claimed {
                epoch,
                index,
                generation,
            }),
        })
    }

    fn place(&self, write: Write, now: UnixMillis) -> Result<Written, Failure> {
        let Kept { terms, route } = self.kept();
        let size = len_u64(write.data.len());
        if size > terms.entry_bytes {
            return Err(Error::invalid(format!(
                "an entry holds at most {} bytes",
                terms.entry_bytes
            ))
            .into());
        }

        let digest = digest(write.kind, &write.data);
        // A retry that arrived beside the first try waits for this lock.
        let mut window = lock(&self.window);
        window.expire(now);
        let earlier = self.earlier(&window, &write, &digest)?.map(|earlier| {
            earlier.map_err(|refused| {
                refused.at(&self.head(), self.sequencer.next(), route.holder.clone())
            })
        });
        if let Some(earlier) = earlier {
            return earlier;
        }

        if write.kind == EntryKind::Data && self.is_full(&terms, size) {
            self.trim_expired(&window)?;
        }

        let head = self.head();
        let mut tried = false;
        let placed = self.sequencer.append(|index| {
            let refused = |refused: Refused| refused.at(&head, index, route.holder.clone());
            let after = head.next(&write, index, now).map_err(refused)?;
            if let Some(expected) = write.expect_next.filter(|expected| *expected != index) {
                return Err(refused(Refused::new(
                    Cause::ExpectNext,
                    format!("the shard's next index is {index}, not {expected}"),
                )));
            }

            self.admit(&terms, write.kind, size)?;
            let holder = after.holder.as_ref();
            let stamp = Stamp {
                epoch: after.epoch,
                claim: holder
                    .filter(|_| write.kind == EntryKind::Data)
                    .map(|holder| holder.index),
                kind: write.kind,
                writer: write.writer,
                request_id: write.request_id,
                committed_at: after.at,
            };
            let entry = entry::encode(&stamp, &write.data)?;
            tried = true;
            Ok((after, vec![entry]))
        });
        let placed = match placed {
            Err(Failure::Failed(error)) if tried => return Err(unknown(error).into()),
            placed => placed?,
        };
        let written = Written {
            digest,
            index: placed.first,
            epoch: placed.value.epoch,
            kind: write.kind,
            at: placed.value.at,
        };
        window.insert(write.key(), written.clone());
        *lock(&self.head) = placed.value;
        if write.kind == EntryKind::Data {
            self.appends.fetch_add(1, Ordering::Relaxed);
            self.append_bytes.fetch_add(size, Ordering::Relaxed);
        }
        Ok(written)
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

    // The limits on what is written: room in the shard and the project, the
    // budget, and the rate. A claim passes all but the rate, since whoever
    // makes room needs it first.
    fn admit(&self, terms: &LedgerTerms, kind: EntryKind, size: u64) -> Result<(), Failure> {
        if kind == EntryKind::Release {
            return Ok(());
        }

        if kind == EntryKind::Data {
            self.admit_data(terms, size)?;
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

    fn admit_data(&self, terms: &LedgerTerms, size: u64) -> Result<()> {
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

    async fn trim(
        self: &Arc<Self>,
        writer: Writer,
        epoch: Option<u64>,
        through: u64,
        now: UnixMillis,
    ) -> Result<Answer, Failure> {
        let head = self.head();
        head.admit(writer, epoch).map_err(|refused| {
            refused.at(&head, self.sequencer.next(), self.kept().route.holder)
        })?;
        let newest = lock(self.sequencer.store())
            .snapshot()
            .map_or(0, |snapshot| snapshot.index);
        if through > newest {
            return Err(Error::invalid(format!(
                "a trim goes no further than the latest snapshot, at index {newest}"
            ))
            .into());
        }

        self.trimmable.fetch_max(through, Ordering::Relaxed);
        let first = self
            .blocking(move |sequencing| {
                let mut window = lock(&sequencing.window);
                window.expire(now);
                sequencing.trim_expired(&window)
            })
            .await?;
        Ok(Answer::Trimmed(Trimmed {
            first,
            generation: self.generation(),
        }))
    }

    // Drops what the last trim asked for, but for the entries that a retry may
    // still ask for, and answers the first index kept.
    fn trim_expired(&self, window: &Window) -> Result<u64> {
        let asked = self.trimmable.load(Ordering::Relaxed);
        let retried = window.first();
        #[cfg(test)]
        let retried = retried.filter(|_| !mutated(Mutation::TrimWindow));
        let through = retried.map_or(asked, |first| asked.min(first - 1));
        self.sequencer.trim(through)
    }

    async fn read(
        self: &Arc<Self>,
        from: u64,
        limit: usize,
        wait_ms: u64,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let from = from.max(1);
        let deadline = Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
        self.sequencer.reaches(from, deadline).await?;
        let limit = limit.clamp(1, MAX_PAGE_ENTRIES);
        let (header, bodies) = self
            .blocking(move |sequencing| sequencing.page(from, limit))
            .await?;
        Ok((Answer::Page(header), bodies))
    }

    fn page(&self, from: u64, limit: usize) -> Result<(PageHeader, Vec<Vec<u8>>)> {
        let committed = self.sequencer.committed();
        let mut page = PageHeader {
            next: from,
            tail: committed + 1,
            generation: self.generation(),
            trimmed: None,
            entries: Vec::new(),
        };
        let store = lock(self.sequencer.store());
        if from < store.first() {
            let snapshot = store
                .snapshot()
                .ok_or_else(|| Error::corrupt("a trimmed shard has no snapshot"))?;
            page.trimmed = Some(reference(snapshot));
            return Ok((page, Vec::new()));
        }

        if from > committed {
            return Ok((page, Vec::new()));
        }

        let entries = store.read(from, committed, limit, MAX_PAGE_BYTES)?;
        drop(store);
        let mut bodies = Vec::with_capacity(entries.len());
        for read in &entries {
            let (header, data) = entry::decode(read)?;
            page.next = header.index + 1;
            page.entries.push(header);
            bodies.push(data);
        }
        Ok((page, bodies))
    }

    // The shard after the last entry written by now, once that entry is
    // committed: so after every write that was answered, and with the claim
    // that `next` follows.
    async fn tail(self: &Arc<Self>) -> Result<Tail> {
        let (head, next) = self
            .blocking(|sequencing| {
                let _window = lock(&sequencing.window);
                Ok::<_, Error>((sequencing.head(), sequencing.sequencer.next()))
            })
            .await?;
        self.sequencer.confirm().await?;
        self.sequencer
            .wait(next - 1, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        let Kept { terms, route } = self.kept();
        let store = lock(self.sequencer.store());
        Ok(Tail {
            first: store.first(),
            next,
            epoch: head.epoch,
            generation: self.generation(),
            holder: head.holder(route.holder),
            snapshot: store.snapshot().map(reference),
            stored_bytes: store.stored_bytes(),
            max_bytes: terms.max_bytes,
        })
    }

    // Appends the source's entries, with their stamps, at the fork's next
    // indexes.
    async fn import_entries(
        self: &Arc<Self>,
        headers: Vec<EntryHeader>,
        bodies: Vec<Vec<u8>>,
    ) -> Result<Answer> {
        let (Some(first), Some(newest)) = (headers.first(), headers.last()) else {
            return Err(Error::invalid("an import holds at least one entry"));
        };
        if headers.len() != bodies.len() || headers.len() > MAX_PAGE_ENTRIES {
            return Err(Error::invalid(format!(
                "an import holds 1 to {MAX_PAGE_ENTRIES} entries, each with its bytes"
            )));
        }

        if (first.index..)
            .zip(&headers)
            .any(|(index, header)| header.index != index)
        {
            return Err(Error::invalid(
                "an import's entries are at consecutive indexes",
            ));
        }

        let size = bodies.iter().map(|body| len_u64(body.len())).sum();
        self.admit_data(&self.kept().terms, size)?;
        let (first, newest) = (first.index, newest.index);
        let last = self
            .blocking(move |sequencing| {
                let _window = lock(&sequencing.window);
                let placed = sequencing.sequencer.append(|next| {
                    if next != first {
                        return Err(Error::busy(format!(
                            "another copy is at index {next}, not at {first}"
                        )));
                    }

                    let entries = headers
                        .iter()
                        .zip(&bodies)
                        .map(|(header, data)| entry::encode(&Stamp::of(header), data))
                        .collect::<Result<Vec<_>>>()?;
                    Ok(((), entries))
                })?;
                let store = lock(sequencing.sequencer.store());
                let entries = store.read(newest, newest, 1, u64::MAX)?;
                if let Some(entry) = entries.first() {
                    *lock(&sequencing.head) = Head::after(&store, entry)?;
                }
                Ok::<_, Error>(placed.last)
            })
            .await?;
        self.sequencer
            .wait(last, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        Ok(Answer::Imported { next: last + 1 })
    }

    // Ends a fork's copy with a release by the operator, so the fork starts
    // unclaimed.
    async fn finish_import(
        self: &Arc<Self>,
        request_id: RequestId,
        now: UnixMillis,
    ) -> Result<Answer> {
        let (index, epoch) = self
            .blocking(move |sequencing| {
                let _window = lock(&sequencing.window);
                let mut head = lock(&sequencing.head);
                let released = Head {
                    epoch: head.epoch + 1,
                    holder: None,
                    at: head.at.max(now),
                };
                let stamp = Stamp {
                    epoch: released.epoch,
                    claim: None,
                    kind: EntryKind::Release,
                    writer: Writer::Operator,
                    request_id,
                    committed_at: released.at,
                };
                let placed = sequencing
                    .sequencer
                    .append(|_| Ok::<_, Error>(((), vec![entry::encode(&stamp, &[])?])))?;
                *head = released;
                Ok::<_, Error>((placed.last, stamp.epoch))
            })
            .await?;
        self.sequencer
            .wait(index, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        Ok(Answer::Claimed(Claimed {
            epoch,
            index,
            generation: self.generation(),
        }))
    }

    // Where the shard stands for the leader, with the appends since the last
    // report, unless the leader knows it already.
    pub(crate) fn report(&self) -> Option<ShardUse> {
        // Not under the store's lock: an append holds the log's progress while
        // it writes to the store.
        let next = self.sequencer.committed() + 1;
        let damaged = self.sequencer.take_damaged().into_iter().collect();
        let head = self.head();
        let store = lock(self.sequencer.store());
        let stands = ShardUse {
            shard: self.shard,
            generation: self.generation(),
            first: store.first(),
            next,
            epoch: head.epoch,
            holder: head.holder,
            stored_bytes: store.stored_bytes(),
            snapshots: store.snapshots().iter().map(reference).collect(),
            damaged: Vec::new(),
            appends: 0,
            append_bytes: 0,
        };
        drop(store);
        let used = ShardUse {
            damaged,
            appends: self.appends.swap(0, Ordering::Relaxed),
            append_bytes: self.append_bytes.swap(0, Ordering::Relaxed),
            ..stands.clone()
        };
        let mut reported = lock(&self.reported);
        if reported.as_ref() == Some(&used) {
            return None;
        }

        *reported = Some(stands);
        Some(used)
    }
}
