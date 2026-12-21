// The sequencer of one ledger at one generation, as the ledger sees it: the
// claim's epoch and holder, the window of recent writes that a retry is
// answered from, the append rate, and a snapshot on its way in.
//
// Fencing. Until the first claim, any writer with append access appends. A
// claim appends an entry with the next epoch and its writer as the holder;
// from then on a data entry, a snapshot, or a trim must come from the
// holder's attempt and name the current epoch, and a release must too. After
// a release only a claim is taken. The epoch and the holder after any entry
// follow from that entry alone (`Stamp::holder`), so a new sequencer reads
// them from the last entry, or from the snapshot when the log is trimmed to
// it.
//
// Retries. A write is recognized by its writer's instance (or the operator)
// and its request ID for `DEDUPE_WINDOW_MS` after it was written: a retry
// with the same content gets the first answer, one with other content is
// refused. A new sequencer rebuilds the window from the entries written in
// that time.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_core::{len_u64, sync::lock, units::SECOND_MS};
use capsid_error::{Error, Result};
use capsid_model::{
    InstanceId, LedgerId, RequestId,
    ledger::{
        Answer, Appended, Call, Claimed, DEDUPE_WINDOW_MS, EntryHeader, EntryKind, Holder,
        HolderState, LedgerUse, MAX_BATCH_ENTRIES, MAX_PAGE_BYTES, MAX_PAGE_ENTRIES, MAX_WAIT_MS,
        PageHeader, SnapshotRef, Tail, Trimmed, Writer,
    },
    private_network::LedgerRoute,
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, Hasher};
use capsid_segment_log::{SegmentStore, Sequencer, SnapshotMeta, read_part};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::Mutex as AsyncMutex,
    task,
    time::{self, Instant},
};

use crate::entry::{self, Stamp};

// How long an append waits for a majority of the replicas.
const MAJORITY_TIMEOUT: Duration = Duration::from_secs(30);

// The window an append rate is counted over.
const RATE_WINDOW: Duration = Duration::from_secs(1);

// Entries read at once while the window of recent writes is rebuilt.
const REBUILD_PAGE: u64 = 1000;

// The claim as of the last entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Claim {
    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Writer>,
}

impl Claim {
    fn after(stamp: &Stamp) -> Self {
        Self {
            epoch: stamp.epoch,
            holder: stamp.holder(),
        }
    }

    fn at_snapshot(snapshot: &SnapshotMeta) -> Self {
        let note = Note::of(snapshot);
        Self {
            epoch: note.epoch,
            holder: note.holder,
        }
    }

    // Checks that `writer` may write at `epoch` under this claim.
    fn admit(&self, writer: Writer, epoch: Option<u64>) -> Result<()> {
        if self.epoch == 0 {
            return match epoch {
                None | Some(0) => Ok(()),
                Some(epoch) => Err(Error::conflict(format!(
                    "the ledger was never claimed, so epoch {epoch} is not current"
                ))),
            };
        }

        let Some(holder) = self.holder else {
            return Err(Error::conflict(format!(
                "the ledger was released at epoch {}; claim it first",
                self.epoch
            )));
        };
        if holder != writer {
            return Err(Error::conflict(format!(
                "the ledger's claim at epoch {} is held by another writer",
                self.epoch
            )));
        }

        match epoch {
            Some(epoch) if epoch == self.epoch => Ok(()),
            Some(epoch) => Err(Error::conflict(format!(
                "epoch {epoch} is stale; the ledger's epoch is {}",
                self.epoch
            ))),
            None => Err(Error::conflict(format!(
                "the ledger is claimed; a write names its epoch {}",
                self.epoch
            ))),
        }
    }
}

// What the sequencer records with a snapshot: the claim at its index, and
// whether it is a list of bucket objects.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Note {
    epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    holder: Option<Writer>,

    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    objects: bool,
}

impl Note {
    // The sequencer writes the note itself, so one it can't read holds no
    // claim.
    fn of(snapshot: &SnapshotMeta) -> Self {
        serde_json::from_value(snapshot.meta.clone()).unwrap_or_default()
    }
}

// A write the window remembers: what it held, and its answer.
#[derive(Debug, Clone)]
struct Written {
    digest: ContentDigest,

    first: u64,

    last: u64,

    epoch: u64,

    kind: EntryKind,

    at: UnixMillis,
}

type WriteKey = (Option<InstanceId>, RequestId);

// A part of a snapshot on its way in.
#[derive(Debug, Clone, Copy)]
struct Part {
    index: u64,

    offset: u64,

    last: bool,

    objects: bool,
}

#[derive(Default)]
struct Window {
    writes: BTreeMap<WriteKey, Written>,
}

impl Window {
    fn expire(&mut self, now: UnixMillis) {
        self.writes
            .retain(|_, written| now.as_ms().saturating_sub(written.at.as_ms()) < DEDUPE_WINDOW_MS);
    }

    // The first answer to a retry of a write, or none for a new write.
    fn retried(
        &self,
        key: &WriteKey,
        kind: EntryKind,
        digest: &ContentDigest,
    ) -> Result<Option<Written>> {
        match self.writes.get(key) {
            Some(written) if written.digest == *digest && written.kind == kind => {
                Ok(Some(written.clone()))
            }
            Some(_) => Err(Error::conflict(format!(
                "the request ID was used for another write in the last {} s",
                DEDUPE_WINDOW_MS / SECOND_MS
            ))),
            None => Ok(None),
        }
    }
}

struct Rate {
    started: Instant,

    count: u32,
}

// A snapshot whose parts are arriving.
struct Upload {
    request: RequestId,

    index: u64,

    objects: bool,

    received: u64,

    hasher: Hasher,
}

impl Upload {
    fn meta(self, index: u64, generation: u64, note: Note) -> Result<SnapshotMeta> {
        Ok(SnapshotMeta {
            index,
            generation,
            size_bytes: self.received,
            digest: self.hasher.digest(),
            meta: serde_json::to_value(note)?,
        })
    }
}

pub(crate) struct Sequencing {
    pub ledger: LedgerId,

    pub sequencer: Sequencer,

    pub end: u64,

    route: Mutex<LedgerRoute>,

    claim: Arc<Mutex<Claim>>,

    window: Arc<Mutex<Window>>,

    rate: Mutex<Rate>,

    upload: AsyncMutex<Option<Upload>>,

    appends: AtomicU64,

    append_bytes: AtomicU64,
}

fn digest(kind: EntryKind, entries: &[Vec<u8>]) -> ContentDigest {
    let mut hasher = Hasher::default();
    hasher.update(kind.as_str().as_bytes());
    for entry in entries {
        hasher.update(&len_u64(entry.len()).to_be_bytes());
        hasher.update(entry);
    }
    hasher.digest()
}

impl Sequencing {
    // The ledger's state after a new sequencer started at `end`: the claim
    // from the last entry, and the window from the entries of the last
    // `DEDUPE_WINDOW_MS`.
    pub(crate) async fn open(
        ledger: LedgerId,
        sequencer: Sequencer,
        end: u64,
        route: LedgerRoute,
        now: UnixMillis,
    ) -> Result<Self> {
        let store = Arc::clone(sequencer.store());
        let (claim, window) = task::spawn_blocking(move || rebuild(&lock(&store), now)).await??;
        Ok(Self {
            ledger,
            sequencer,
            end,
            route: Mutex::new(route),
            claim: Arc::new(Mutex::new(claim)),
            window: Arc::new(Mutex::new(window)),
            rate: Mutex::new(Rate {
                started: Instant::now(),
                count: 0,
            }),
            upload: AsyncMutex::new(None),
            appends: AtomicU64::new(0),
            append_bytes: AtomicU64::new(0),
        })
    }

    pub(crate) fn generation(&self) -> u64 {
        self.sequencer.route().generation
    }

    pub(crate) fn update(&self, route: &LedgerRoute) {
        *lock(&self.route) = route.clone();
    }

    fn route(&self) -> LedgerRoute {
        lock(&self.route).clone()
    }

    fn claim(&self) -> Claim {
        *lock(&self.claim)
    }

    pub(crate) async fn call(
        &self,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let now = UnixMillis::now();
        let importing = matches!(
            call,
            Call::ImportSnapshot { .. } | Call::ImportEntries { .. } | Call::FinishImport { .. }
        );
        match (self.route().copying, importing) {
            (true, false) if !matches!(call, Call::Tail { .. }) => {
                return Err(Error::busy(format!(
                    "ledger {} is a fork that is still being copied",
                    self.ledger
                )));
            }
            (false, true) => {
                return Err(Error::conflict(format!(
                    "ledger {} is no fork being copied",
                    self.ledger
                )));
            }
            _ => {}
        }

        match call {
            Call::ImportSnapshot {
                index,
                offset,
                last,
                epoch,
                holder,
                objects,
            } => {
                // no-slop-allow: no-discarded-error -- the error is the bodies themselves, and the message says what was wrong
                let [data] = <[Vec<u8>; 1]>::try_from(bodies)
                    .map_err(|_| Error::invalid("a snapshot part carries one body"))?;
                let part = Part {
                    index,
                    offset,
                    last,
                    objects,
                };
                let claim = Claim { epoch, holder };
                // One copy at a time imports a fork's snapshot, so the
                // ledger's ID names its upload.
                let request = RequestId::from_uuid(self.ledger.as_uuid());
                self.import_snapshot(request, part, claim, data)
                    .await
                    .map(|answer| (answer, Vec::new()))
            }
            Call::ImportEntries { entries } => self
                .import_entries(entries, bodies)
                .await
                .map(|answer| (answer, Vec::new())),
            Call::FinishImport { request } => self
                .finish_import(request, now)
                .await
                .map(|answer| (answer, Vec::new())),
            Call::Append {
                writer,
                request,
                epoch,
                expect_next,
            } => {
                let written = self
                    .write(
                        writer,
                        request,
                        EntryKind::Data,
                        bodies,
                        epoch,
                        expect_next,
                        now,
                    )
                    .await?;
                Ok((
                    Answer::Appended(Appended {
                        start: written.first,
                        end: written.last,
                        tail: self.sequencer.committed() + 1,
                        epoch: written.epoch,
                    }),
                    Vec::new(),
                ))
            }
            Call::Claim {
                writer,
                request,
                expect_next,
            } => {
                let written = self
                    .write(
                        writer,
                        request,
                        EntryKind::Claim,
                        vec![Vec::new()],
                        None,
                        expect_next,
                        now,
                    )
                    .await?;
                Ok((
                    Answer::Claimed(Claimed {
                        epoch: written.epoch,
                        index: written.last,
                    }),
                    Vec::new(),
                ))
            }
            Call::Release {
                writer,
                request,
                epoch,
            } => {
                let written = self
                    .write(
                        writer,
                        request,
                        EntryKind::Release,
                        vec![Vec::new()],
                        Some(epoch),
                        None,
                        now,
                    )
                    .await?;
                Ok((
                    Answer::Claimed(Claimed {
                        epoch: written.epoch,
                        index: written.last,
                    }),
                    Vec::new(),
                ))
            }
            Call::Read {
                from,
                limit,
                wait_ms,
            } => self.read(from, limit, wait_ms).await,
            Call::Tail { linearizable } => {
                Ok((Answer::Tail(self.tail(linearizable).await?), Vec::new()))
            }
            Call::PutSnapshot {
                writer,
                request,
                epoch,
                index,
                offset,
                last,
                objects,
            } => {
                // no-slop-allow: no-discarded-error -- the error is the bodies themselves, and the message says what was wrong
                let [data] = <[Vec<u8>; 1]>::try_from(bodies)
                    .map_err(|_| Error::invalid("a snapshot part carries one body"))?;
                let part = Part {
                    index,
                    offset,
                    last,
                    objects,
                };
                self.put_snapshot(writer, request, epoch, part, data)
                    .await
                    .map(|answer| (answer, Vec::new()))
            }
            Call::GetSnapshot { index, offset } => self.get_snapshot(index, offset).await,
            Call::Snapshots => {
                let snapshots = lock(self.sequencer.store())
                    .snapshots()
                    .iter()
                    .map(reference)
                    .collect();
                Ok((Answer::Snapshots { snapshots }, Vec::new()))
            }
            Call::Trim {
                writer,
                epoch,
                through,
                ..
            } => {
                self.claim().admit(writer, epoch)?;
                if through > self.snapshot_index() {
                    return Err(Error::conflict(format!(
                        "a trim goes no further than the latest snapshot, at index {}",
                        self.snapshot_index()
                    )));
                }

                let first = self.sequencer.trim(through).await?;
                Ok((Answer::Trimmed(Trimmed { first }), Vec::new()))
            }
        }
    }

    // Appends entries of one kind as one batch, or answers a retry from the
    // window; answers once a majority of the replicas hold the batch.
    #[expect(
        clippy::too_many_arguments,
        reason = "every write names its writer, request, kind, entries, and checks"
    )]
    async fn write(
        &self,
        writer: Writer,
        request: RequestId,
        kind: EntryKind,
        entries: Vec<Vec<u8>>,
        epoch: Option<u64>,
        expect_next: Option<u64>,
        now: UnixMillis,
    ) -> Result<Written> {
        let route = self.route();
        if entries.is_empty() || entries.len() > MAX_BATCH_ENTRIES {
            return Err(Error::invalid(format!(
                "an append holds 1 to {MAX_BATCH_ENTRIES} entries"
            )));
        }

        let bytes: u64 = entries.iter().map(|entry| len_u64(entry.len())).sum();
        if bytes > route.batch_bytes {
            return Err(Error::invalid(format!(
                "an append holds at most {} bytes of entries",
                route.batch_bytes
            )));
        }

        let digest = digest(kind, &entries);
        let retried = {
            let mut window = lock(&self.window);
            window.expire(now);
            window.retried(&(writer.retrying(), request), kind, &digest)?
        };
        let written = if let Some(written) = retried {
            written
        } else {
            self.admit(&route, kind, bytes)?;
            self.append(
                writer,
                request,
                kind,
                entries,
                epoch,
                expect_next,
                now,
                digest,
            )
            .await?
        };
        self.sequencer
            .wait(written.last, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        Ok(written)
    }

    // The limits on appends and claims: room in the ledger and the project,
    // and the rate.
    fn admit(&self, route: &LedgerRoute, kind: EntryKind, bytes: u64) -> Result<()> {
        if kind == EntryKind::Release {
            return Ok(());
        }

        if let Some(reason) = &route.spent {
            return Err(Error::quota_exceeded(reason.clone()));
        }

        if route.storage_full {
            return Err(Error::storage_full(
                "the project's ledgers hold their ledger_mib quota; snapshot and trim to make room",
            ));
        }

        let stored = lock(self.sequencer.store()).stored_bytes();
        if stored + bytes > route.max_bytes {
            return Err(Error::storage_full(format!(
                "the ledger holds {stored} of its {} bytes; snapshot and trim to make room",
                route.max_bytes
            )));
        }

        let mut rate = lock(&self.rate);
        if rate.started.elapsed() >= RATE_WINDOW {
            rate.started = Instant::now();
            rate.count = 0;
        }

        if rate.count >= route.append_rate {
            return Err(Error::quota_exceeded(format!(
                "the ledger takes at most {} appends a second",
                route.append_rate
            )));
        }

        rate.count += 1;
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the batch, its writer, and the checks that run with its index"
    )]
    async fn append(
        &self,
        writer: Writer,
        request: RequestId,
        kind: EntryKind,
        entries: Vec<Vec<u8>>,
        epoch: Option<u64>,
        expect_next: Option<u64>,
        now: UnixMillis,
        digest: ContentDigest,
    ) -> Result<Written> {
        let bytes: u64 = entries.iter().map(|entry| len_u64(entry.len())).sum();
        let sequencer = self.sequencer.clone();
        let (window, current) = (Arc::clone(&self.window), Arc::clone(&self.claim));
        // The append writes and fsyncs this worker's replica, so it runs off
        // the async workers; the window's lock orders it with retries.
        let (written, appended) = task::spawn_blocking(move || {
            let mut window = lock(&window);
            let key = (writer.retrying(), request);
            // A retry that arrived beside the first try waited for this lock.
            if let Some(written) = window.retried(&key, kind, &digest)? {
                return Ok((written, false));
            }

            let claim = *lock(&current);
            let mut after = claim;
            let (written, first, last) = sequencer.append(|first| {
                if let Some(expected) = expect_next
                    && expected != first
                {
                    return Err(Error::conflict(format!(
                        "the ledger's next index is {first}, not {expected}"
                    )));
                }

                after = match kind {
                    EntryKind::Data => {
                        claim.admit(writer, epoch)?;
                        claim
                    }
                    EntryKind::Claim => Claim {
                        epoch: claim.epoch + 1,
                        holder: Some(writer),
                    },
                    EntryKind::Release => {
                        claim.admit(writer, epoch)?;
                        Claim {
                            epoch: claim.epoch + 1,
                            holder: None,
                        }
                    }
                };
                let stamp = Stamp {
                    epoch: after.epoch,
                    kind,
                    writer,
                    request,
                    committed_ms: now.as_ms(),
                };
                let batch = entries
                    .iter()
                    .map(|data| entry::encode(&stamp, data))
                    .collect::<Result<Vec<_>>>()?;
                Ok((after.epoch, batch))
            })?;
            let written = Written {
                digest,
                first,
                last,
                epoch: written,
                kind,
                at: now,
            };
            window.writes.insert(key, written.clone());
            *lock(&current) = after;
            Ok::<_, Error>((written, true))
        })
        .await??;
        if appended && kind == EntryKind::Data {
            self.appends.fetch_add(1, Ordering::Relaxed);
            self.append_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        Ok(written)
    }

    async fn read(&self, from: u64, limit: usize, wait_ms: u64) -> Result<(Answer, Vec<Vec<u8>>)> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
        let from = from.max(1);
        let mut committed = self.sequencer.subscribe();
        loop {
            let tail = self.sequencer.committed() + 1;
            if from < tail || Instant::now() >= deadline {
                break;
            }

            if time::timeout_at(deadline, committed.changed())
                .await
                .is_err()
            {
                break;
            }
        }

        let store = Arc::clone(self.sequencer.store());
        let committed = self.sequencer.committed();
        let limit = limit.clamp(1, MAX_PAGE_ENTRIES);
        let (header, bodies) = task::spawn_blocking(move || {
            let store = lock(&store);
            let first = store.first();
            let snapshot = (from < first)
                .then(|| store.snapshot().map(reference))
                .flatten();
            let start = from.max(first);
            let entries = if start <= committed {
                store.read(start, committed, limit, MAX_PAGE_BYTES)?
            } else {
                Vec::new()
            };
            let mut headers = Vec::with_capacity(entries.len());
            let mut bodies = Vec::with_capacity(entries.len());
            for read in &entries {
                let (header, data) = entry::decode(read)?;
                headers.push(header);
                bodies.push(data);
            }

            let next = entries
                .last()
                .map_or_else(|| start.min(committed + 1), |last| last.index + 1);
            Ok::<_, Error>((
                PageHeader {
                    next,
                    tail: committed + 1,
                    snapshot,
                    entries: headers,
                },
                bodies,
            ))
        })
        .await??;
        Ok((Answer::Page(header), bodies))
    }

    async fn tail(&self, linearizable: bool) -> Result<Tail> {
        let committed = if linearizable {
            self.sequencer.confirm().await?
        } else {
            self.sequencer.committed()
        };
        let claim = self.claim();
        let route = self.route();
        let store = lock(self.sequencer.store());
        Ok(Tail {
            first: store.first(),
            next: committed + 1,
            epoch: claim.epoch,
            holder: claim.holder.map(|writer| Holder {
                writer,
                state: route
                    .holder
                    .filter(|known| known.writer == writer)
                    .map_or(HolderState::Unknown, |known| known.state),
            }),
            snapshot: store.snapshot().map(reference),
        })
    }

    fn snapshot_index(&self) -> u64 {
        lock(self.sequencer.store())
            .snapshot()
            .map_or(0, |snapshot| snapshot.index)
    }

    fn snapshot(&self) -> Option<SnapshotRef> {
        lock(self.sequencer.store()).snapshot().map(reference)
    }

    async fn put_snapshot(
        &self,
        writer: Writer,
        request: RequestId,
        epoch: Option<u64>,
        part: Part,
        data: Vec<u8>,
    ) -> Result<Answer> {
        let index = part.index;
        if let Some(latest) = self.snapshot()
            && latest.index == index
        {
            return Ok(Answer::Snapshot(latest));
        }

        self.claim().admit(writer, epoch)?;
        let committed = self.sequencer.committed();
        if index == 0 || index > committed {
            return Err(Error::invalid(format!(
                "a snapshot's index is a committed one, from 1 to {committed}"
            )));
        }

        if index <= self.snapshot_index() {
            return Err(Error::invalid(format!(
                "a snapshot's index is above the latest snapshot's, {}",
                self.snapshot_index()
            )));
        }

        let part_bytes = len_u64(data.len());
        let Some(done) = self.receive(request, part, data).await? else {
            return Ok(Answer::Part {
                offset: part.offset + part_bytes,
            });
        };
        let store = Arc::clone(self.sequencer.store());
        let (generation, claim) = task::spawn_blocking(move || {
            let store = lock(&store);
            let generation = store
                .generation_at(index)
                .ok_or_else(|| Error::invalid(format!("index {index} is no longer in the log")))?;
            let read = store.read(index, index, 1, u64::MAX)?;
            let claim = match read.first() {
                Some(at) => Claim::after(&entry::stamp(at)?),
                None => Claim::default(),
            };
            Ok::<_, Error>((generation, claim))
        })
        .await??;
        let note = Note {
            epoch: claim.epoch,
            holder: claim.holder,
            objects: done.objects,
        };
        let meta = done.meta(index, generation, note)?;
        self.sequencer.commit_snapshot(&meta).await?;
        Ok(Answer::Snapshot(reference(&meta)))
    }

    // Writes a part of a snapshot on its way in; answers the upload once its
    // last part is in.
    async fn receive(
        &self,
        request: RequestId,
        part: Part,
        data: Vec<u8>,
    ) -> Result<Option<Upload>> {
        let Part {
            index,
            offset,
            last,
            objects,
        } = part;
        let route = self.route();
        let mut upload = self.upload.lock().await;
        if offset == 0 {
            *upload = Some(Upload {
                request,
                index,
                objects,
                received: 0,
                hasher: Hasher::default(),
            });
        }

        let Some(current) = upload.as_mut() else {
            return Err(Error::conflict(
                "no snapshot upload is on its way; start at offset 0",
            ));
        };
        if current.request != request
            || current.index != index
            || current.objects != objects
            || current.received != offset
        {
            return Err(Error::conflict(format!(
                "the snapshot upload at index {} has {} bytes; a part at offset {offset} doesn't follow",
                current.index, current.received
            )));
        }

        let size = offset + len_u64(data.len());
        if size > route.snapshot_bytes {
            *upload = None;
            return Err(Error::invalid(format!(
                "a snapshot holds at most {} bytes",
                route.snapshot_bytes
            )));
        }

        let store = Arc::clone(self.sequencer.store());
        let data = task::spawn_blocking(move || {
            lock(&store).write_snapshot_part(offset, &data)?;
            Ok::<_, Error>(data)
        })
        .await??;
        // Hashed only once written, so a retry of a failed part isn't hashed twice.
        current.hasher.update(&data);
        current.received = size;
        if !last {
            return Ok(None);
        }

        upload
            .take()
            .map(Some)
            .ok_or_else(|| Error::internal("a snapshot upload vanished"))
    }

    // A part of the snapshot that starts a fork's empty log; the last part
    // seeds the log with it.
    async fn import_snapshot(
        &self,
        request: RequestId,
        part: Part,
        claim: Claim,
        data: Vec<u8>,
    ) -> Result<Answer> {
        if let Some(latest) = self.snapshot()
            && latest.index == part.index
        {
            return Ok(Answer::Snapshot(latest));
        }

        if lock(self.sequencer.store()).last_index() > 0 {
            return Err(Error::conflict(
                "the fork already holds entries, so no snapshot starts it",
            ));
        }

        let part_bytes = len_u64(data.len());
        let Some(done) = self.receive(request, part, data).await? else {
            return Ok(Answer::Part {
                offset: part.offset + part_bytes,
            });
        };
        let note = Note {
            epoch: claim.epoch,
            holder: claim.holder,
            objects: done.objects,
        };
        let meta = done.meta(part.index, self.generation(), note)?;
        self.sequencer.seed(&meta).await?;
        *lock(&self.claim) = claim;
        Ok(Answer::Snapshot(reference(&meta)))
    }

    // Appends the source's entries, with their stamps, at the fork's next
    // indexes.
    async fn import_entries(
        &self,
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

        let bytes: u64 = bodies.iter().map(|data| len_u64(data.len())).sum();
        self.admit(&self.route(), EntryKind::Data, bytes)?;
        let after = Claim::after(&Stamp::of(newest));
        let first = first.index;
        let stamps: Vec<Stamp> = headers.iter().map(Stamp::of).collect();
        let sequencer = self.sequencer.clone();
        let (window, current) = (Arc::clone(&self.window), Arc::clone(&self.claim));
        let ((), start, end) = task::spawn_blocking(move || {
            // The window's lock orders appends.
            let _window = lock(&window);
            let appended = sequencer.append(|next| {
                if next != first {
                    return Err(Error::conflict(format!(
                        "the fork's next index is {next}, not {first}"
                    )));
                }

                let batch = stamps
                    .iter()
                    .zip(&bodies)
                    .map(|(stamp, data)| entry::encode(stamp, data))
                    .collect::<Result<Vec<_>>>()?;
                Ok(((), batch))
            })?;
            *lock(&current) = after;
            Ok::<_, Error>(appended)
        })
        .await??;
        self.sequencer
            .wait(end, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        Ok(Answer::Appended(Appended {
            start,
            end,
            tail: self.sequencer.committed() + 1,
            epoch: after.epoch,
        }))
    }

    // Ends a fork's copy with a release by the operator, so the fork starts
    // unclaimed.
    async fn finish_import(&self, request: RequestId, now: UnixMillis) -> Result<Answer> {
        let sequencer = self.sequencer.clone();
        let (window, current) = (Arc::clone(&self.window), Arc::clone(&self.claim));
        let (epoch, index, _) = task::spawn_blocking(move || {
            let _window = lock(&window);
            let mut claim = lock(&current);
            let released = Claim {
                epoch: claim.epoch + 1,
                holder: None,
            };
            let stamp = Stamp {
                epoch: released.epoch,
                kind: EntryKind::Release,
                writer: Writer::Operator,
                request,
                committed_ms: now.as_ms(),
            };
            let appended =
                sequencer.append(|_| Ok((released.epoch, vec![entry::encode(&stamp, &[])?])))?;
            *claim = released;
            Ok::<_, Error>(appended)
        })
        .await??;
        self.sequencer
            .wait(index, Instant::now() + MAJORITY_TIMEOUT)
            .await?;
        Ok(Answer::Claimed(Claimed { epoch, index }))
    }

    async fn get_snapshot(
        &self,
        index: Option<u64>,
        offset: u64,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let store = Arc::clone(self.sequencer.store());
        task::spawn_blocking(move || {
            let store = lock(&store);
            let snapshot = match index {
                Some(index) => store.find_snapshot(index),
                None => store.snapshot(),
            }
            .ok_or_else(|| Error::not_found("the ledger holds no such snapshot"))?;
            let data = read_part(&store.snapshot_path(snapshot.index), offset)?;
            Ok((
                Answer::SnapshotPart {
                    snapshot: reference(snapshot),
                    offset,
                },
                vec![data],
            ))
        })
        .await?
    }

    // Where the ledger stands for the leader, with the appends since the
    // last report.
    pub(crate) fn report(&self) -> LedgerUse {
        let claim = self.claim();
        let store = lock(self.sequencer.store());
        LedgerUse {
            ledger: self.ledger,
            generation: self.generation(),
            first: store.first(),
            next: self.sequencer.committed() + 1,
            epoch: claim.epoch,
            holder: claim.holder,
            stored_bytes: store.stored_bytes(),
            snapshots: store.snapshots().iter().map(reference).collect(),
            appends: self.appends.swap(0, Ordering::Relaxed),
            append_bytes: self.append_bytes.swap(0, Ordering::Relaxed),
        }
    }
}

fn reference(meta: &SnapshotMeta) -> SnapshotRef {
    let note = Note::of(meta);
    SnapshotRef {
        index: meta.index,
        size_bytes: meta.size_bytes,
        digest: meta.digest.to_string(),
        epoch: note.epoch,
        holder: note.holder,
        objects: note.objects,
    }
}

// The claim after the last entry, and the writes of the last
// `DEDUPE_WINDOW_MS`, read back from the end of the log.
fn rebuild(store: &SegmentStore, now: UnixMillis) -> Result<(Claim, Window)> {
    let last = store.last_index();
    let first = store.first();
    let mut claim = store
        .snapshot()
        .map_or_else(Claim::default, Claim::at_snapshot);
    let mut window = Window::default();
    let mut through = last;
    let mut newest = true;
    while through >= first && through > 0 {
        let from = through.saturating_sub(REBUILD_PAGE - 1).max(first);
        let entries = store.read(from, through, usize::MAX, u64::MAX)?;
        let mut older = false;
        for read in entries.iter().rev() {
            let stamp = entry::stamp(read)?;
            if newest {
                claim = Claim::after(&stamp);
                newest = false;
            }

            if now.as_ms().saturating_sub(stamp.committed_ms) >= DEDUPE_WINDOW_MS {
                older = true;
                break;
            }

            let key = (stamp.writer.retrying(), stamp.request);
            let written = window.writes.entry(key).or_insert_with(|| Written {
                digest: ContentDigest::of(&[]),
                first: read.index,
                last: read.index,
                epoch: stamp.epoch,
                kind: stamp.kind,
                at: UnixMillis::from_ms(stamp.committed_ms),
            });
            written.first = written.first.min(read.index);
        }

        if older || from == first {
            break;
        }

        through = from - 1;
    }

    // The digests come from the entries of each write, now that its range
    // is known.
    for written in window.writes.values_mut() {
        let entries = store.read(written.first, written.last, usize::MAX, u64::MAX)?;
        let mut datas = Vec::with_capacity(entries.len());
        for read in &entries {
            datas.push(entry::decode(read)?.1);
        }

        written.digest = digest(written.kind, &datas);
    }
    Ok((claim, window))
}
