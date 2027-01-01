// The snapshots of a shard, on their way in and out.

use std::sync::Arc;

use capsid_core::{len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    ledger::{Answer, SnapshotRef, Writer},
};
use capsid_segment_log::{Received, SnapshotMeta};

use crate::sequencing::{
    Sequencing,
    head::{Failure, Head, Note},
    unknown,
};

// A part of a snapshot on its way in.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Part {
    pub index: u64,

    pub offset: u64,

    pub last: bool,

    pub objects: bool,
}

// Whose snapshot is on its way in: that of one request, or of the copy that
// fills a fork, of which there is one at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Uploader {
    Request(RequestId),

    Copy,
}

// The snapshot whose parts are arriving in the log's store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Upload {
    uploader: Uploader,

    index: u64,

    objects: bool,
}

pub(crate) fn reference(meta: &SnapshotMeta) -> SnapshotRef {
    let note = Note::of(meta);
    SnapshotRef {
        index: meta.index,
        size_bytes: meta.size_bytes,
        digest: meta.digest.clone(),
        epoch: note.epoch,
        holder: note.holder,
        objects: note.objects,
    }
}

fn meta(index: u64, generation: u64, received: Received, note: Note) -> Result<SnapshotMeta> {
    Ok(SnapshotMeta {
        index,
        generation,
        size_bytes: received.size_bytes,
        digest: received.digest,
        meta: serde_json::to_value(note)?,
    })
}

impl Sequencing {
    // The latest snapshot, if it is at `index`.
    fn held(&self, index: u64) -> Option<SnapshotMeta> {
        lock(self.sequencer.store())
            .snapshot()
            .filter(|snapshot| snapshot.index == index)
            .cloned()
    }

    pub(crate) async fn put_snapshot(
        self: &Arc<Self>,
        writer: Writer,
        request_id: RequestId,
        epoch: Option<u64>,
        part: Part,
        data: Vec<u8>,
    ) -> Result<Answer, Failure> {
        let index = part.index;
        // Held here, but an earlier try may have failed before a majority of
        // the replicas had it.
        if let Some(held) = self.held(index) {
            self.sequencer
                .commit_snapshot(&held)
                .await
                .map_err(unknown)?;
            return Ok(Answer::Snapshot(reference(&held)));
        }

        let head = self.head();
        head.admit(writer, epoch).map_err(|refused| {
            refused.at(&head, self.sequencer.next(), self.kept().route.holder)
        })?;
        let committed = self.sequencer.committed();
        let newest = lock(self.sequencer.store())
            .snapshot()
            .map_or(0, |snapshot| snapshot.index);
        if !(newest + 1..=committed).contains(&index) {
            return Err(Error::invalid(format!(
                "a snapshot's index is after the latest snapshot's, {newest}, and up to the last entry's, {committed}"
            ))
            .into());
        }

        let part_bytes = len_u64(data.len());
        let Some(received) = self
            .receive(Uploader::Request(request_id), part, data)
            .await?
        else {
            return Ok(Answer::Part {
                offset: part.offset + part_bytes,
            });
        };
        let meta = self
            .blocking(move |sequencing| {
                let store = lock(sequencing.sequencer.store());
                let entries = store.read(index, index, 1, u64::MAX)?;
                let entry = entries.first().ok_or_else(|| {
                    Error::invalid(format!("index {index} is no longer in the log"))
                })?;
                let note = Note::new(&Head::after(&store, entry)?, part.objects);
                meta(index, entry.generation, received, note)
            })
            .await?;
        self.sequencer
            .commit_snapshot(&meta)
            .await
            .map_err(unknown)?;
        Ok(Answer::Snapshot(reference(&meta)))
    }

    // Writes a part of a snapshot on its way in; answers what arrived once
    // the last part is in.
    async fn receive(
        self: &Arc<Self>,
        uploader: Uploader,
        part: Part,
        data: Vec<u8>,
    ) -> Result<Option<Received>> {
        let Part {
            index,
            offset,
            last,
            objects,
        } = part;
        let max_bytes = self.kept().terms.snapshot_bytes;
        if offset + len_u64(data.len()) > max_bytes {
            return Err(Error::invalid(format!(
                "a snapshot holds at most {max_bytes} bytes"
            )));
        }

        let arriving = Upload {
            uploader,
            index,
            objects,
        };
        let mut upload = self.upload.lock().await;
        if offset == 0 {
            *upload = Some(arriving);
        }

        if *upload != Some(arriving) {
            return Err(Error::conflict(
                "another snapshot is on its way since this one's last part; start again at offset 0",
            ));
        }

        let received = self
            .blocking(move |sequencing| {
                let mut store = lock(sequencing.sequencer.store());
                store.write_snapshot_part(offset, &data)?;
                Ok::<_, Error>(store.received())
            })
            .await?;
        if !last {
            return Ok(None);
        }

        *upload = None;
        received
            .map(Some)
            .ok_or_else(|| Error::internal("a snapshot upload vanished"))
    }

    // A part of the snapshot that starts a fork's empty log; the last part
    // seeds the log with it.
    pub(crate) async fn import_snapshot(
        self: &Arc<Self>,
        part: Part,
        head: Head,
        data: Vec<u8>,
    ) -> Result<Answer> {
        // Held here, but an earlier try may have failed before a majority of
        // the replicas had it.
        if let Some(held) = self.held(part.index) {
            self.sequencer.seed(&held).await?;
            return Ok(Answer::Snapshot(reference(&held)));
        }

        if lock(self.sequencer.store()).last_index() > 0 {
            return Err(Error::busy(
                "another copy filled the shard with entries meanwhile",
            ));
        }

        let part_bytes = len_u64(data.len());
        let Some(received) = self.receive(Uploader::Copy, part, data).await? else {
            return Ok(Answer::Part {
                offset: part.offset + part_bytes,
            });
        };
        let note = Note::new(&head, part.objects);
        let meta = meta(part.index, self.generation(), received, note)?;
        // Before the seed, whose retry finds the snapshot held.
        *lock(&self.head) = head;
        self.sequencer.seed(&meta).await?;
        Ok(Answer::Snapshot(reference(&meta)))
    }

    pub(crate) async fn get_snapshot(
        self: &Arc<Self>,
        index: Option<u64>,
        offset: u64,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        self.blocking(move |sequencing| {
            let store = lock(sequencing.sequencer.store());
            let snapshot = match index {
                Some(index) => store.find_snapshot(index),
                None => store.snapshot(),
            }
            .ok_or_else(|| Error::not_found("the shard holds no such snapshot"))?;
            let data = store.read_snapshot_part(snapshot.index, offset)?;
            Ok((
                Answer::SnapshotPart {
                    snapshot: reference(snapshot),
                    offset,
                },
                vec![data],
            ))
        })
        .await
    }
}
