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
// Readers. A trim also keeps what a named reader hasn't read, by the word of
// the leader at the time of the trim, but no more than the ledger holds for its
// readers. The rest waits for the next trim.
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
mod writes;

use std::{
    mem,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_core::{len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, ShardId,
    ledger::{
        Answer, Call, Claimed, End, EntryHeader, EntryKind, MAX_PAGE_BYTES, MAX_PAGE_ENTRIES,
        MAX_WAIT_MS, PageHeader, ShardUse, Tail, Trimmed, Writer, check_claim_data,
    },
    time::UnixMillis,
};
use capsid_quorum::offload;
use capsid_segment_log::Sequencer;
use tokio::{
    sync::{Mutex as AsyncMutex, Notify},
    time::Instant,
};

pub use self::head::write_failure;
pub(crate) use self::{
    window::WriteKey,
    writes::{Write, appended},
};
#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    authority::LedgerAuthority,
    entry::{self, Stamp},
    ledgers::Kept,
    sequencing::{
        head::{Failure, Head},
        snapshots::{Part, Upload, reference},
        window::{Window, rebuild},
    },
};

// How long an append waits for a majority of the replicas.
const MAJORITY_TIMEOUT: Duration = Duration::from_secs(30);

// How long an append rate is counted before it starts over.
const RATE_INTERVAL: Duration = Duration::from_secs(1);

struct Rate {
    started: Instant,

    count: u32,
}

pub(crate) struct Sequencing {
    pub shard: ShardId,

    pub sequencer: Sequencer,

    authority: Arc<dyn LedgerAuthority>,

    kept: Mutex<Kept>,

    window: Mutex<Window>,

    head: Mutex<Head>,

    rate: Mutex<Rate>,

    upload: AsyncMutex<Option<Upload>>,

    // How far the last trim may go once the entries before that are older
    // than the window.
    trimmable: AtomicU64,

    // The parent of the shard ended and named it.
    opened: AtomicBool,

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
        authority: Arc<dyn LedgerAuthority>,
        claims: Arc<Notify>,
        now: UnixMillis,
    ) -> Result<Self> {
        let store = Arc::clone(sequencer.store());
        // What follows from its own snapshot needs no word of the parent, which may
        // be gone.
        let opened = lock(&store).snapshot().is_some();
        let (head, window) = offload(move || rebuild(&lock(&store), now)).await??;
        let head = head.at_least(&kept.route, sequencer.next() - 1);
        #[cfg(test)]
        let head = Head {
            ended: head.ended.clone().filter(|_| !mutated(Mutation::ForgetEnd)),
            ..head
        };
        Ok(Self {
            shard: kept.route.id,
            sequencer,
            authority,
            kept: Mutex::new(kept),
            window: Mutex::new(window),
            head: Mutex::new(head),
            rate: Mutex::new(Rate {
                started: Instant::now(),
                count: 0,
            }),
            upload: AsyncMutex::new(None),
            trimmable: AtomicU64::new(0),
            opened: AtomicBool::new(opened),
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

    pub(crate) fn kept(&self) -> Kept {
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
        if importing && !kept.route.copying {
            return Err(Error::conflict(format!(
                "{} is not being filled",
                kept.label()
            )));
        }

        if !importing && call != Call::Tail {
            kept.check_filled()?;
        }

        let answer = match call {
            Call::Append { writer, appends } => self.append(writer, appends, bodies, now).await?,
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
                    successors: Vec::new(),
                    epoch: None,
                    expect_next,
                };
                self.turn(write, now).await?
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
                    successors: Vec::new(),
                    epoch: Some(epoch),
                    expect_next: None,
                };
                self.turn(write, now).await?
            }
            Call::End {
                writer,
                request_id,
                epoch,
                expect_next,
                successors,
            } => {
                let write = Write {
                    writer,
                    request_id,
                    kind: EntryKind::End,
                    data: Vec::new(),
                    successors,
                    epoch: Some(epoch),
                    expect_next,
                };
                self.turn(write, now).await?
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
                    since: index,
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

        let through = self.unheld(through).await?;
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

    // How far a trim through `through` goes: named readers keep what they haven't
    // read, up to what the ledger holds for them.
    async fn unheld(&self, through: u64) -> Result<u64> {
        let Some(hold) = self.kept().terms.hold_bytes else {
            return Ok(through);
        };
        #[cfg(test)]
        if mutated(Mutation::TrimUnread) {
            return Ok(through);
        }

        let read = self.authority.floor(self.shard).await?.unwrap_or(through);
        if read >= through {
            return Ok(through);
        }

        let store = lock(self.sequencer.store());
        Ok(read.max(store.before_newest(through, hold)))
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
        let deadline = Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
        // Nothing comes after an end.
        if self.ended().is_none_or(|end| from <= end.index) {
            self.has_news(from, deadline).await?;
        }

        let limit = limit.clamp(1, MAX_PAGE_ENTRIES);
        let (header, bodies) = self
            .blocking(move |sequencing| sequencing.page(from, limit, MAX_PAGE_BYTES))
            .await?;
        Ok((Answer::Page(header), bodies))
    }

    // Whether there is an entry at `from`, or one was, by the deadline.
    pub(crate) async fn has_news(&self, from: u64, deadline: Instant) -> Result<bool> {
        self.sequencer.reaches(from.max(1), deadline).await
    }

    // How the shard ended, once a majority of the replicas hold that.
    pub(crate) fn ended(&self) -> Option<End> {
        let ended = self.head().ended;
        ended.filter(|end| end.index <= self.sequencer.committed())
    }

    // The same, after waiting for the majority.
    pub(crate) async fn confirmed_end(&self) -> Result<Option<End>> {
        let Some(end) = self.head().ended else {
            return Ok(None);
        };
        self.sequencer
            .wait(end.index, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        Ok(Some(end))
    }

    // Whether this shard takes entries as far as its parent goes: it has none, or
    // that one ended and named this shard.
    pub(crate) fn is_open(&self) -> bool {
        let kept = lock(&self.kept);
        #[cfg(test)]
        if mutated(Mutation::OpenEarly) {
            return true;
        }
        kept.route.parent.is_none() || kept.route.opened || self.opened.load(Ordering::Relaxed)
    }

    pub(crate) fn open_for_entries(&self) {
        self.opened.store(true, Ordering::Relaxed);
    }

    pub(crate) fn page(
        &self,
        from: u64,
        limit: usize,
        max_bytes: u64,
    ) -> Result<(PageHeader, Vec<Vec<u8>>)> {
        let from = from.max(1);
        let ended = self.ended();
        let committed = self.sequencer.committed();
        let mut page = PageHeader {
            next: from,
            tail: committed + 1,
            generation: self.generation(),
            trimmed: None,
            ended,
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

        let entries = store.read(from, committed, limit, max_bytes)?;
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
    pub(crate) async fn tail(self: &Arc<Self>) -> Result<Tail> {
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
            ended: head.ended,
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

    // Ends a copy with a release by the operator if it has a claim, since its
    // holder knows nothing of the copy.
    async fn finish_import(
        self: &Arc<Self>,
        request_id: RequestId,
        now: UnixMillis,
    ) -> Result<Answer> {
        let (index, epoch) = self
            .blocking(move |sequencing| -> Result<_> {
                let _window = lock(&sequencing.window);
                let index = sequencing.sequencer.next();
                let route = sequencing.kept().route;
                let mut head = lock(&sequencing.head);
                *head = mem::take(&mut *head).at_least(&route, index - 1);
                if head.holder.is_none() {
                    return Ok((index - 1, head.epoch));
                }

                let released = Head {
                    epoch: head.epoch + 1,
                    since: index,
                    holder: None,
                    ended: None,
                    at: head.at.max(now),
                };
                let stamp = Stamp {
                    epoch: released.epoch,
                    claim: None,
                    kind: EntryKind::Release,
                    writer: Writer::Operator,
                    request_id,
                    committed_at: released.at,
                    successors: Vec::new(),
                };
                let placed = sequencing
                    .sequencer
                    .append(|_| Ok::<_, Error>(((), vec![entry::encode(&stamp, &[])?])))?;
                *head = released;
                Ok((placed.last, stamp.epoch))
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
        let committed = self.sequencer.committed();
        let head = self.head();
        // A claim or an end that no majority holds yet may still be lost, so the
        // leader hears of it later.
        let known = lock(&self.reported).clone();
        let (epoch, holder, ended) = match known.filter(|_| head.since > committed) {
            Some(known) => (known.epoch, known.holder, known.ended),
            None if head.since > committed => return None,
            // An end that only the leader remembers is no news to it.
            None => (
                head.epoch,
                head.holder,
                head.ended.filter(|_| head.since > 0),
            ),
        };
        let damaged = self.sequencer.take_damaged().into_iter().collect();
        let snapshots = self.sequencer.kept_snapshots();
        let store = lock(self.sequencer.store());
        let stands = ShardUse {
            shard: self.shard,
            generation: self.generation(),
            first: store.first(),
            next: committed + 1,
            epoch,
            holder,
            ended,
            stored_bytes: store.stored_bytes(),
            snapshots: snapshots.iter().map(reference).collect(),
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
