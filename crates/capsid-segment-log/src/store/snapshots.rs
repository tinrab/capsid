use std::{
    fs::{self, File},
    io::{Read as _, Seek as _, SeekFrom, Write as _},
    path::PathBuf,
};

use capsid_core::{IgnoreNotFound as _, len_u64};
use capsid_error::{Error, Result};
use capsid_host::secret::{LedgerCipher, SNAPSHOT_IV_BYTES};
use capsid_protocol::{ContentDigest, Hasher};
use serde::{Deserialize, Serialize};

use crate::{
    protocol::MAX_MESSAGE_DATA_BYTES,
    store::{PARTIAL_SNAPSHOT, Position, SNAPSHOTS, SegmentStore, State},
};

// An application's snapshot: its state after it applied every entry through
// `index`, as bytes the log stores and never reads. `generation` is the
// generation of the entry at `index`, so an append can follow it; `meta` is
// what the application records with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotMeta {
    pub index: u64,

    pub generation: u64,

    pub size_bytes: u64,

    pub digest: ContentDigest,

    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub meta: serde_json::Value,
}

impl SnapshotMeta {
    pub(crate) fn position(&self) -> Position {
        Position {
            index: self.index,
            generation: self.generation,
        }
    }
}

// The parts of a snapshot that arrived so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    pub size_bytes: u64,

    pub digest: ContentDigest,
}

pub(crate) struct Partial {
    file: File,

    iv: [u8; SNAPSHOT_IV_BYTES],

    hasher: Hasher,
}

fn read_iv(file: &mut File) -> Result<[u8; SNAPSHOT_IV_BYTES]> {
    let mut iv = [0; SNAPSHOT_IV_BYTES];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut iv)?;
    Ok(iv)
}

impl SegmentStore {
    // The newest snapshot.
    pub fn snapshot(&self) -> Option<&SnapshotMeta> {
        self.state.snapshots.last()
    }

    // The snapshots kept, oldest first.
    pub fn snapshots(&self) -> &[SnapshotMeta] {
        &self.state.snapshots
    }

    pub fn find_snapshot(&self, index: u64) -> Option<&SnapshotMeta> {
        self.state
            .snapshots
            .iter()
            .find(|snapshot| snapshot.index == index)
    }

    // The index of the newest snapshot, or 0.
    pub(crate) fn snapshot_index(&self) -> u64 {
        self.snapshot().map_or(0, |snapshot| snapshot.index)
    }

    pub(crate) fn snapshot_path(&self, index: u64) -> PathBuf {
        self.directory
            .join(SNAPSHOTS)
            .join(format!("{index:020}.bin"))
    }

    // The snapshots that the state names and whose files are there.
    pub(crate) fn whole_snapshots(&self) -> Result<Vec<SnapshotMeta>> {
        let mut whole = Vec::new();
        for snapshot in &self.state.snapshots {
            let file = fs::metadata(self.snapshot_path(snapshot.index)).ignore_not_found()?;
            if file
                .is_some_and(|file| file.len() == len_u64(SNAPSHOT_IV_BYTES) + snapshot.size_bytes)
            {
                whole.push(snapshot.clone());
            }
        }
        Ok(whole)
    }

    // At most `MAX_MESSAGE_DATA_BYTES` of the snapshot at `index`, from
    // `offset`.
    pub fn read_snapshot_part(&self, index: u64, offset: u64) -> Result<Vec<u8>> {
        let mut file = File::open(self.snapshot_path(index))?;
        let iv = read_iv(&mut file)?;
        let size = file
            .metadata()?
            .len()
            .saturating_sub(len_u64(SNAPSHOT_IV_BYTES));
        if offset > size {
            return Err(Error::invalid(format!(
                "a snapshot part at offset {offset} is past its end"
            )));
        }

        file.seek(SeekFrom::Start(len_u64(SNAPSHOT_IV_BYTES) + offset))?;
        let length = (size - offset).min(MAX_MESSAGE_DATA_BYTES);
        let mut data = vec![0; usize::try_from(length)?];
        file.read_exact(&mut data)?;
        self.cipher.apply_snapshot(&iv, offset, &mut data)?;
        Ok(data)
    }

    // Writes part of a snapshot that is on its way, at `offset`; the first
    // part starts a new one. Each part is hashed and synced as it comes, so
    // the last step doesn't hold up appends for a large snapshot.
    pub fn write_snapshot_part(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        // A failed write leaves none, since its file has more than counted.
        let mut partial = if offset == 0 {
            let iv = LedgerCipher::snapshot_iv()?;
            let mut file = File::create(self.directory.join(PARTIAL_SNAPSHOT))?;
            file.write_all(&iv)?;
            Partial {
                file,
                iv,
                hasher: Hasher::default(),
            }
        } else {
            self.partial
                .take_if(|partial| partial.hasher.length() == offset)
                .ok_or_else(|| {
                    Error::conflict(format!(
                        "a snapshot part at offset {offset} doesn't follow the parts before it"
                    ))
                })?
        };
        let mut sealed = data.to_vec();
        self.cipher
            .apply_snapshot(&partial.iv, offset, &mut sealed)?;
        partial.file.write_all(&sealed)?;
        partial.file.sync_data()?;
        partial.hasher.update(data);
        self.partial = Some(partial);
        Ok(())
    }

    // What arrived of the snapshot that is on its way.
    pub fn received(&self) -> Option<Received> {
        self.partial.as_ref().map(|partial| Received {
            size_bytes: partial.hasher.length(),
            digest: partial.hasher.digest(),
        })
    }

    // Takes the snapshot whose parts were written, once its size and digest
    // check, as the newest, and keeps the newest `keep`. With a `base`, the
    // position before the sequencer's first entry, a replica that lacks what
    // is there starts its log over after it. A snapshot that the log doesn't
    // reach isn't kept otherwise.
    pub(crate) fn finish_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        base: Option<Position>,
        keep: usize,
    ) -> Result<()> {
        let received = self.received();
        self.partial = None;
        let expected = Received {
            size_bytes: meta.size_bytes,
            digest: meta.digest.clone(),
        };
        if received != Some(expected) {
            return Err(Error::invalid(format!(
                "the snapshot at index {} doesn't match its size and digest",
                meta.index
            )));
        }

        let partial = self.directory.join(PARTIAL_SNAPSHOT);
        let uncopied = self.state.damaged && !self.copying;
        if let Some(base) = base.filter(|base| uncopied || !self.holds(*base)) {
            capsid_host::rename_durable(&partial, &self.snapshot_path(meta.index))?;
            return self.start_over(Some(base), Some(meta));
        }

        let reached = self.generation_at(meta.index) == Some(meta.generation);
        if uncopied || !reached || self.snapshot_index() >= meta.index {
            fs::remove_file(&partial)?;
            return Ok(());
        }

        self.finish_truncation()?;
        capsid_host::rename_durable(&partial, &self.snapshot_path(meta.index))?;
        self.keep_snapshot(meta, keep)
    }

    // Takes a snapshot whose file is already in `snapshots/` as the newest,
    // and drops the oldest beyond `keep`.
    fn keep_snapshot(&mut self, meta: &SnapshotMeta, keep: usize) -> Result<()> {
        let mut state = self.state.clone();
        state.snapshots.push(meta.clone());
        let beyond = state.snapshots.len().saturating_sub(keep.max(1));
        let dropped: Vec<SnapshotMeta> = state.snapshots.drain(..beyond).collect();
        // A snapshot is taken only of committed entries, and a trim may
        // follow it before this replica hears of the commit.
        state.committed = state.committed.max(meta.index);
        self.save(state)?;
        self.remove_snapshots(&dropped)
    }

    // Drops every entry and snapshot, so that a copy of the sequencer's log
    // can follow `base`, with the snapshot that has what is before it. The
    // replica keeps its log generation, and stays damaged if it was, until it
    // holds that log to its end.
    pub(crate) fn start_over(
        &mut self,
        base: Option<Position>,
        snapshot: Option<&SnapshotMeta>,
    ) -> Result<()> {
        let mut dropped = self.state.snapshots.clone();
        self.save(State {
            committed: base.map_or(0, |base| base.index),
            base,
            snapshots: snapshot.cloned().into_iter().collect(),
            truncate_after: Some(0),
            ..self.state.clone()
        })?;
        self.finish_truncation()?;
        self.copying = self.state.damaged;
        dropped.retain(|old| self.find_snapshot(old.index).is_none());
        self.remove_snapshots(&dropped)
    }

    fn remove_snapshots(&self, dropped: &[SnapshotMeta]) -> Result<()> {
        for old in dropped {
            fs::remove_file(self.snapshot_path(old.index)).ignore_not_found()?;
        }
        Ok(())
    }
}
