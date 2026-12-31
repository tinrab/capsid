use std::{sync::Arc, time::Duration};

use capsid_attachment::{Broker, Operation, ledger as attachment};
use capsid_core::{
    Category, ErrorReport as _, diagnostic, len_u64,
    units::{MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use capsid_model::{
    RequestId,
    ledger::{
        Answer, Call, EntryHeader, Ledger, MAX_PAGE_ENTRIES, PageHeader, SNAPSHOT_PART_BYTES,
        SnapshotObject, SnapshotRef, State, Tail,
    },
    time::UnixMillis,
};
use capsid_offsite::{File, Space};
use capsid_protocol::entries;
use futures_util::{StreamExt as _, stream};

use crate::offsite::{
    CONCURRENT_FILES,
    catalog::{Catalog, LedgerCopy, Part},
    job::{Sending, Sent},
    refill::Filling,
    with_store,
};

const CALL_TIMEOUT: Duration = Duration::from_mins(1);

// The size from which a part stays as it is. The last one of a backup is made
// again with what came after it until then.
const PART_BYTES: u64 = 4 * MIB;

// How often a copy starts again because the ledger was trimmed under it.
const COPY_TRIES: usize = 3;

struct Copied {
    copy: LedgerCopy,

    files: Vec<File>,
}

// The leader reads the ledgers itself, as the operator does. One that can't be
// read keeps the copy of the backup before.
pub(crate) async fn send(
    sending: &Sending<'_>,
    sent: &mut Sent,
    catalog: &mut Catalog,
) -> Result<()> {
    let mut ledgers = with_store(sending.authority, |store| Ok(store.list_ledgers()?)).await?;
    // The API still fills a fork.
    ledgers.retain(|ledger| ledger.fork.is_none());
    let mut copying = Vec::new();
    for ledger in &ledgers {
        copying.push(async move {
            let gone = ledger.state == State::Lost || ledger.restoring;
            let copied = if gone {
                None
            } else {
                copy(sending, ledger).await
            };
            (ledger, gone, copied)
        });
    }

    let mut copying = stream::iter(copying).buffer_unordered(CONCURRENT_FILES);
    while let Some((ledger, gone, copied)) = copying.next().await {
        let fresh = copied.is_some();
        let copied = copied.or_else(|| before(sending, ledger));
        if copied.is_none() || !fresh && !gone {
            sent.lack(format!("ledger {}", ledger.name));
        }

        if let Some(Copied { copy, files }) = copied {
            catalog.ledgers.insert(ledger.id, copy);
            sent.extend(files);
        }
    }
    Ok(())
}

fn space(ledger: &Ledger) -> Space {
    Space::Project(ledger.project)
}

// What the backup before has of a ledger, if the bucket still has all of it.
fn before(sending: &Sending<'_>, ledger: &Ledger) -> Option<Copied> {
    let copy = sending.known.catalog.ledgers.get(&ledger.id)?;
    let files = copy
        .files()
        .map(|file| sending.there(space(ledger), file))
        .collect::<Option<_>>()?;
    Some(Copied {
        copy: copy.clone(),
        files,
    })
}

async fn copy(sending: &Sending<'_>, ledger: &Ledger) -> Option<Copied> {
    let reading = Reading {
        sending,
        ledger,
        sequencer: Sequencer {
            broker: sending.broker,
            ledger,
        },
    };
    let failure = match reading.run().await {
        Ok(copied) => return Some(copied),
        Err(error) => error,
    };
    diagnostic::warning!(
        "ledger {} could not be read for the backup: {}",
        ledger.id,
        failure.report()
    );
    None
}

// Calls to the worker that sequences a ledger, as the operator.
struct Sequencer<'a> {
    broker: &'a Arc<Broker>,

    ledger: &'a Ledger,
}

impl Sequencer<'_> {
    async fn call(&self, call: Call, bodies: Vec<Vec<u8>>) -> Result<(Answer, Vec<Vec<u8>>)> {
        let ledger = self.ledger;
        let node = ledger
            .sequencer
            .ok_or_else(|| Error::busy(format!("ledger {} has no sequencer yet", ledger.name)))?;
        let answered = with_deadline(CALL_TIMEOUT, "a ledger's answer", async {
            let operation = Operation::Ledger { ledger: ledger.id };
            let mut channel = self
                .broker
                .open_worker(ledger.project, node, operation)
                .await?;
            attachment::call(&mut channel, &call, &bodies).await
        });
        answered.await?
    }

    fn unexpected(&self) -> Error {
        Error::unexpected_reply(format_args!("the sequencer of ledger {}", self.ledger.name))
    }

    async fn tail(&self) -> Result<Tail> {
        match self.call(Call::Tail, Vec::new()).await? {
            (Answer::Tail(tail), _) => Ok(tail),
            _ => Err(self.unexpected()),
        }
    }

    async fn snapshots(&self) -> Result<Vec<SnapshotRef>> {
        match self.call(Call::Snapshots, Vec::new()).await? {
            (Answer::Snapshots { snapshots }, _) => Ok(snapshots),
            _ => Err(self.unexpected()),
        }
    }

    async fn read(&self, from: u64, limit: usize) -> Result<(PageHeader, Vec<Vec<u8>>)> {
        let read = Call::Read {
            from,
            limit,
            wait_ms: 0,
        };
        match self.call(read, Vec::new()).await? {
            (Answer::Page(page), bodies) => Ok((page, bodies)),
            _ => Err(self.unexpected()),
        }
    }

    async fn snapshot_part(&self, index: u64, offset: u64) -> Result<Vec<u8>> {
        let read = Call::GetSnapshot {
            index: Some(index),
            offset,
        };
        match self.call(read, Vec::new()).await? {
            (Answer::SnapshotPart { .. }, mut bodies) if bodies.len() == 1 => Ok(bodies.remove(0)),
            _ => Err(self.unexpected()),
        }
    }
}

struct Reading<'a> {
    sending: &'a Sending<'a>,

    ledger: &'a Ledger,

    sequencer: Sequencer<'a>,
}

impl Reading<'_> {
    async fn run(&self) -> Result<Copied> {
        for _ in 0..COPY_TRIES {
            if let Some(copied) = self.copy().await? {
                return Ok(copied);
            }
        }
        Err(Error::busy(
            "it is trimmed faster than its entries can be read",
        ))
    }

    // Nothing if the ledger was trimmed past what is read.
    async fn copy(&self) -> Result<Option<Copied>> {
        let end = self.sequencer.tail().await?.next;
        let snapshot = self.sequencer.snapshots().await?.pop();
        let mut copied = Copied {
            copy: LedgerCopy {
                snapshot,
                parts: Vec::new(),
            },
            files: Vec::new(),
        };
        if let Some(snapshot) = &copied.copy.snapshot {
            let file = match self.there(snapshot) {
                Some(file) => file,
                None => match self.send_snapshot(snapshot).await {
                    Ok(file) => file,
                    Err(error) if error.category() == Category::NotFound => return Ok(None),
                    Err(error) => return Err(error),
                },
            };
            copied.files.push(file);
        }

        if !self.keep_parts(&mut copied, end).await? {
            return Ok(None);
        }

        while copied.copy.next() < end {
            let Some((part, file)) = self.send_part(copied.copy.next(), end).await? else {
                return Ok(None);
            };
            copied.copy.parts.push(part);
            copied.files.push(file);
        }
        Ok(Some(copied))
    }

    fn there(&self, snapshot: &SnapshotRef) -> Option<File> {
        self.sending
            .there(space(self.ledger), &snapshot.digest)
            .filter(|file| file.bytes == snapshot.size_bytes)
    }

    // Takes the parts of the backup before that can't grow and whose entries the
    // ledger still has. Answers whether it still had those it was asked for.
    async fn keep_parts(&self, copied: &mut Copied, end: u64) -> Result<bool> {
        let first = copied.copy.first();
        let known = &self.sending.known.catalog.ledgers;
        let Some(before) = known.get(&self.ledger.id) else {
            return Ok(true);
        };
        let snapshot = copied.files.len();
        for part in &before.parts {
            if part.last.index < first {
                continue;
            }

            let file = self
                .sending
                .there(space(self.ledger), &part.file)
                .filter(|file| file.bytes >= PART_BYTES);
            let fits = part.first <= copied.copy.next() && part.last.index < end;
            let Some(file) = file.filter(|_| fits) else {
                break;
            };
            copied.copy.parts.push(part.clone());
            copied.files.push(file);
        }

        while let Some(part) = copied.copy.parts.last() {
            let (page, _) = self.sequencer.read(part.last.index, 1).await?;
            if page.trimmed.is_some() {
                return Ok(false);
            }

            if page.entries.first() == Some(&part.last) {
                break;
            }

            copied.copy.parts.pop();
            copied.files.truncate(snapshot + copied.copy.parts.len());
        }
        Ok(true)
    }

    async fn send_snapshot(&self, snapshot: &SnapshotRef) -> Result<File> {
        let sending = self.sending;
        let mut outgoing = sending
            .repository
            .outgoing(&sending.known.uploads, space(self.ledger));
        let mut offset = 0;
        while offset < snapshot.size_bytes {
            let data = self.sequencer.snapshot_part(snapshot.index, offset).await?;
            if data.is_empty() {
                return Err(self.sequencer.unexpected());
            }

            offset += len_u64(data.len());
            outgoing.write(&data).await?;
        }

        let file = outgoing.finish().await?;
        if file.digest != snapshot.digest {
            return Err(Error::corrupt(format!(
                "the snapshot at index {} isn't what its digest names",
                snapshot.index
            )));
        }
        Ok(file)
    }

    // Sends the entries from `first` on, up to `end` or the size of a part.
    async fn send_part(&self, first: u64, end: u64) -> Result<Option<(Part, File)>> {
        let mut pages = Vec::new();
        let mut bytes = 0;
        let mut next = first;
        let mut last = None;
        while next < end && bytes < PART_BYTES {
            let (page, bodies) = self.sequencer.read(next, MAX_PAGE_ENTRIES).await?;
            if page.trimmed.is_some() {
                return Ok(None);
            }

            // What doesn't go on from there could never be imported.
            let whole = !page.entries.is_empty()
                && page.entries.len() == bodies.len()
                && (next..)
                    .zip(&page.entries)
                    .all(|(index, entry)| entry.index == index);
            if !whole {
                return Err(self.sequencer.unexpected());
            }

            next += len_u64(page.entries.len());
            let encoded = entries::encode_message(&page.entries, &bodies)?;
            bytes += len_u64(encoded.len());
            pages.push(encoded);
            last = page.entries.last().cloned();
        }

        let last = last.ok_or_else(|| self.sequencer.unexpected())?;
        let content = entries::encode(&pages)?;
        let sending = self.sending;
        let file = sending
            .repository
            .send_bytes(&sending.known.uploads, space(self.ledger), &content)
            .await?;
        let part = Part {
            first,
            last,
            file: file.digest.clone(),
        };
        Ok(Some((part, file)))
    }
}

// Fills a ledger that no worker has any more; not yet if it still waits for new
// workers.
pub(crate) async fn restore(filling: &Filling<'_>, ledger: &Ledger) -> Result<bool> {
    let Some(copy) = filling.catalog.ledgers.get(&ledger.id) else {
        return Ok(false);
    };
    let id = ledger.id;
    if ledger.state == State::Lost {
        with_store(filling.authority, move |store| {
            Ok(store.restore_ledger(id, UnixMillis::now())?)
        })
        .await?;
        return Ok(false);
    }

    let writing = Writing {
        filling,
        ledger,
        sequencer: Sequencer {
            broker: filling.broker,
            ledger,
        },
        copy,
    };
    match writing.run().await {
        Err(error) if error.category() == Category::Busy => return Ok(false),
        written => written?,
    }

    with_store(filling.authority, move |store| {
        Ok(store.ledger_restored(id, UnixMillis::now())?)
    })
    .await?;
    diagnostic::info!(
        "ledger {} came back from backup {}",
        ledger.name,
        filling.backup
    );
    Ok(true)
}

struct Writing<'a> {
    filling: &'a Filling<'a>,

    ledger: &'a Ledger,

    sequencer: Sequencer<'a>,

    copy: &'a LedgerCopy,
}

impl Writing<'_> {
    // Goes on from where an earlier try ended.
    async fn run(&self) -> Result<()> {
        let mut next = self.sequencer.tail().await?.next;
        // The release below is in.
        if next > self.copy.next() {
            return Ok(());
        }

        if next == 1
            && let Some(snapshot) = &self.copy.snapshot
        {
            self.write_snapshot(snapshot).await?;
            next = snapshot.index + 1;
        }

        for part in &self.copy.parts {
            if part.last.index >= next {
                next = self.write_part(part, next).await?;
            }
        }

        // A writer that outlived the workers may have written what the backup
        // doesn't have, so it has to claim the ledger again and see where it ends.
        if self.sequencer.tail().await?.holder.is_some() {
            let finish = Call::FinishImport {
                request_id: RequestId::new(),
            };
            self.sequencer.call(finish, Vec::new()).await?;
        }
        Ok(())
    }

    async fn write_snapshot(&self, snapshot: &SnapshotRef) -> Result<()> {
        let reader = self.filling.reader;
        let space = space(self.ledger);
        if snapshot.objects {
            self.keep_objects(snapshot).await?;
        }

        let mut offset = 0;
        loop {
            let limit = bytes_usize(SNAPSHOT_PART_BYTES);
            let data = reader.read(space, &snapshot.digest, offset, limit).await?;
            offset += len_u64(data.len());
            let last = offset >= snapshot.size_bytes;
            let import = Call::ImportSnapshot {
                index: snapshot.index,
                offset: offset - len_u64(data.len()),
                last,
                epoch: snapshot.epoch,
                holder: snapshot.holder,
                objects: snapshot.objects,
            };
            match self.sequencer.call(import, vec![data]).await? {
                // An earlier try may have written all of it.
                (Answer::Snapshot(_), _) => return Ok(()),
                (Answer::Part { offset: taken }, _) if !last && taken == offset => {}
                _ => return Err(self.sequencer.unexpected()),
            }
        }
    }

    // Has the objects that the snapshot names kept, as when it was written.
    async fn keep_objects(&self, snapshot: &SnapshotRef) -> Result<()> {
        let list = self
            .filling
            .read(space(self.ledger), &snapshot.digest)
            .await?;
        let objects = SnapshotObject::parse_list(&list)?;
        let (ledger, index) = (self.ledger.id, snapshot.index);
        with_store(self.filling.authority, move |store| {
            Ok(store.keep_snapshot_objects(ledger, index, &objects, UnixMillis::now())?)
        })
        .await
    }

    // Writes the entries of a part from `next` on, and answers the index after.
    async fn write_part(&self, part: &Part, mut next: u64) -> Result<u64> {
        let content = self.filling.read(space(self.ledger), &part.file).await?;
        for page in entries::decode(&content, usize::MAX, u64::MAX)? {
            let (mut entries, mut bodies): (Vec<EntryHeader>, _) = entries::decode_message(&page)?;
            let known = entries.partition_point(|entry| entry.index < next);
            entries.drain(..known);
            bodies.drain(..known);
            let Some(last) = entries.last().map(|entry| entry.index) else {
                continue;
            };
            let import = Call::ImportEntries { entries };
            match self.sequencer.call(import, bodies).await? {
                (Answer::Imported { next: after }, _) if after == last + 1 => next = after,
                _ => return Err(self.sequencer.unexpected()),
            }
        }
        Ok(next)
    }
}
