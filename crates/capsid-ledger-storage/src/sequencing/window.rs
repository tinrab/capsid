use std::collections::BTreeMap;

use capsid_error::Result;
use capsid_model::{
    InstanceId, RequestId,
    ledger::{Cause, DEDUPE_WINDOW_MS, EntryKind},
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, Hasher};
use capsid_segment_log::{Entry, SegmentStore};

use crate::{
    entry::{self, Stamp},
    sequencing::head::{Head, Refused},
};

// Entries read at once while the window is rebuilt.
const REBUILD_PAGE: u64 = 1000;

// Who sent a write, and as which request.
pub(crate) type WriteKey = (Option<InstanceId>, RequestId);

// A write that is in the log: what it held, and its answer.
#[derive(Debug, Clone)]
pub(crate) struct Written {
    pub digest: ContentDigest,

    pub index: u64,

    pub epoch: u64,

    pub kind: EntryKind,

    pub at: UnixMillis,
}

impl Written {
    pub(crate) fn read(entry: &Entry) -> Result<(WriteKey, Self)> {
        let (header, data) = entry::decode(entry)?;
        let stamp = Stamp::of(&header);
        Ok((
            stamp.key(),
            Self {
                digest: digest(stamp.kind, &stamp.successors, &data),
                index: entry.index,
                epoch: stamp.epoch,
                kind: stamp.kind,
                at: stamp.committed_at,
            },
        ))
    }

    // Whether this is the write that a request with its key asks for again.
    pub(crate) fn answers(&self, kind: EntryKind, digest: &ContentDigest) -> Result<(), Refused> {
        if self.kind == kind && self.digest == *digest {
            return Ok(());
        }

        Err(Refused::new(
            Cause::RequestId,
            format!(
                "the request ID belongs to another write, at index {}",
                self.index
            ),
        ))
    }
}

// Only an end has successors, and it has no data.
pub(crate) fn digest(kind: EntryKind, successors: &[u32], data: &[u8]) -> ContentDigest {
    let mut hasher = Hasher::default();
    hasher.update(kind.as_str().as_bytes());
    // Ends the kind, so that no other kind and data hash the same.
    hasher.update(&[0]);
    for successor in successors {
        hasher.update(&successor.to_be_bytes());
    }

    hasher.update(data);
    hasher.digest()
}

// The writes of the last `DEDUPE_WINDOW_MS`.
#[derive(Default)]
pub(crate) struct Window {
    writes: BTreeMap<WriteKey, Written>,
}

fn is_recent(at: UnixMillis, now: UnixMillis) -> bool {
    now.as_ms().saturating_sub(at.as_ms()) < DEDUPE_WINDOW_MS
}

impl Window {
    pub(crate) fn expire(&mut self, now: UnixMillis) {
        self.writes.retain(|_, written| is_recent(written.at, now));
    }

    pub(crate) fn find(&self, key: &WriteKey) -> Option<&Written> {
        self.writes.get(key)
    }

    pub(crate) fn insert(&mut self, key: WriteKey, written: Written) {
        self.writes.insert(key, written);
    }

    // The oldest entry that a retry may still ask for.
    pub(crate) fn first(&self) -> Option<u64> {
        self.writes.values().map(|written| written.index).min()
    }
}

// What the last entry left, and the window, read back from the end of the
// log.
pub(crate) fn rebuild(store: &SegmentStore, now: UnixMillis) -> Result<(Head, Window)> {
    let first = store.first();
    let mut head = store
        .snapshot()
        .map_or_else(Head::default, Head::at_snapshot);
    let mut window = Window::default();
    let mut through = store.last_index();
    let mut newest = true;
    while through >= first && through > 0 {
        let from = through.saturating_sub(REBUILD_PAGE - 1).max(first);
        let entries = store.read(from, through, usize::MAX, u64::MAX)?;
        for read in entries.iter().rev() {
            let stamp = entry::stamp(read)?;
            if newest {
                head = Head::after(store, read)?;
                newest = false;
            }

            if !is_recent(stamp.committed_at, now) {
                return Ok((head, window));
            }

            let (key, written) = Written::read(read)?;
            window.insert(key, written);
        }

        through = from - 1;
    }
    Ok((head, window))
}
