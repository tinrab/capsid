mod record;
mod snapshots;

use std::{
    fs::{self, File, OpenOptions},
    io::{Read as _, Seek as _, SeekFrom, Write as _},
    path::{Path, PathBuf},
};

use capsid_core::{
    ErrorReport as _, IgnoreNotFound as _, diagnostic, is_default, len_u64, units::MIB,
};
use capsid_error::{Error, Result};
use capsid_host::secret::LedgerCipher;
use serde::{Deserialize, Serialize};

pub use self::snapshots::{Received, SnapshotMeta};
use self::{
    record::{MAX_ENTRY_BYTES, RECORD_HEADER_BYTES},
    snapshots::Partial,
};
#[cfg(test)]
use crate::mutation::{Mutation, mutated};

// A chunk file takes no more records once it holds this many bytes.
const CHUNK_BYTES: u64 = 8 * MIB;

const STATE_FILE: &str = "state.json";

const CHUNKS: &str = "chunks";

const SNAPSHOTS: &str = "snapshots";

const PARTIAL_SNAPSHOT: &str = "partial.bin";

// An entry of a log: its index, the generation whose sequencer wrote it, and
// its bytes, which the log never reads and a message carries after its JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub index: u64,

    pub generation: u64,

    #[serde(skip)]
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub index: u64,

    pub generation: u64,
}

// What a replica stores of a log besides its entries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct State {
    // The newest generation this replica took a request of.
    pub(crate) accepted: u64,

    // The generation whose sequencer last made this replica's log a prefix of
    // its own. A claim adopts the log with the greatest (log generation, last
    // index).
    pub(crate) log_generation: u64,

    // Entries through this index are committed; it lags after a restart.
    pub(crate) committed: u64,

    // Entries that this replica held are gone or can't be read. Its log
    // doesn't count until a sequencer has copied its own over it.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) damaged: bool,

    // The position before the first retained entry: the trim point, or that
    // of the sequencer that started this log over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base: Option<Position>,

    // The snapshots kept, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) snapshots: Vec<SnapshotMeta>,

    // Set before the entries after it are cut; the cut is finished on open,
    // or before the log changes again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) truncate_after: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct Location {
    chunk: u64,

    offset: u64,

    generation: u64,

    // The record's bytes: the entry's, sealed.
    length: u32,
}

impl Location {
    fn stored(&self) -> u64 {
        len_u64(RECORD_HEADER_BYTES) + u64::from(self.length)
    }
}

// Where the chunk files end: the last chunk, and its length.
#[derive(Debug, Clone, Copy)]
struct End {
    chunk: u64,

    length: u64,
}

// What a sequencer sends with an append: entries that follow `prev`, its
// commit index, where the log its generation adopted ends, and the index of
// its newest snapshot.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Batch<'a> {
    pub(crate) prev: Option<Position>,

    pub(crate) entries: &'a [Entry],

    pub(crate) committed: u64,

    pub(crate) end: u64,

    pub(crate) snapshot: u64,
}

// What an append at a generation came to on this replica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Appended {
    // The replica holds the sequencer's log through this index.
    Through(u64),

    // The entry before the append isn't the one the sequencer names, or the
    // replica's log ends before it or is damaged.
    Diverged,
}

// One replica's copy of one log: append-only chunk files of checksummed
// records, `state.json`, and the newest snapshots.
//
// Its entries and snapshots are encrypted with `cipher`, the log's own: each
// record holds its entry sealed, and each snapshot's file a counter block and
// then its bytes at their plaintext offsets. Checksums cover what is stored,
// so a torn tail is cut without a key. What the store answers is plain.
//
// Crash safety:
// - An append writes its records to the last chunk and syncs it before it
//   answers, and starts a chunk only once the one before is synced. So a
//   crash tears nothing but the end of the last chunk, which is cut on open.
// - An append that makes the log a prefix of a newer generation's first
//   records the index to cut after, then cuts the divergent suffix, then
//   clears the mark, then appends; a crash in between leaves a common prefix,
//   and the cut is finished on open.
// - A write or a cut that fails drops its entries from `locations` at once,
//   and nothing more is written before the files are cut there too: whole
//   records of a failed append would otherwise pass for those of the next
//   one, which has the same indexes.
// - A trim records the new base before it removes whole chunks below it.
// - A snapshot is written to `partial.bin` and renamed into `snapshots/`
//   before the state names it.
//
// Damage is what no crash explains: a file that is missing, or a record that
// doesn't check although a later one says that it was synced, as every record
// says of those before its append, or the state says that it was committed.
// The replica then keeps its files and answers what it can still read, but
// its log counts for nothing until a sequencer copied its own over it. What
// can't be told from a torn end is damage to the records of the last append.
pub struct SegmentStore {
    directory: PathBuf,

    cipher: LedgerCipher,

    state: State,

    // Every entry from the first chunk's on, by index.
    locations: Vec<Location>,

    // The bytes that these entries take in the chunk files.
    entry_bytes: u64,

    // The index of `locations[0]`.
    start: u64,

    // Where the files must be cut before anything else is written to them.
    cut: Option<End>,

    // A sequencer started this damaged log over since it was opened, so what
    // it holds now is a prefix of that sequencer's.
    copying: bool,

    // The snapshot whose parts are arriving.
    partial: Option<Partial>,
}

impl SegmentStore {
    pub fn open(directory: &Path, cipher: LedgerCipher) -> Result<Self> {
        fs::create_dir_all(directory.join(CHUNKS))?;
        fs::create_dir_all(directory.join(SNAPSHOTS))?;
        let state = capsid_host::read_json_optional::<State>(&directory.join(STATE_FILE))?
            .unwrap_or_default();
        let mut store = Self {
            directory: directory.to_owned(),
            cipher,
            state,
            locations: Vec::new(),
            entry_bytes: 0,
            start: 1,
            cut: None,
            copying: false,
            partial: None,
        };
        store.recover()?;
        Ok(store)
    }

    pub(crate) fn state(&self) -> &State {
        &self.state
    }

    // The first index a read may return.
    pub fn first(&self) -> u64 {
        self.state.base.map_or(1, |base| base.index + 1)
    }

    pub fn last(&self) -> Option<Position> {
        let count = len_u64(self.locations.len());
        if count == 0 {
            return self.state.base;
        }

        let index = self.start + count - 1;
        if index < self.first() {
            return self.state.base;
        }
        self.locations.last().map(|location| Position {
            index,
            generation: location.generation,
        })
    }

    pub fn last_index(&self) -> u64 {
        self.last().map_or(0, |last| last.index)
    }

    // The generation of the entry at `index`, when this replica can tell.
    pub(crate) fn generation_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }

        if let Some(base) = self.state.base
            && base.index == index
        {
            return Some(base.generation);
        }

        if index < self.first() {
            return None;
        }
        self.location(index).map(|location| location.generation)
    }

    // Where the entry at `index` is, when this replica can tell; none stands
    // for the start of the log.
    pub(crate) fn position_at(&self, index: u64) -> Option<Position> {
        if index == 0 {
            return None;
        }
        self.generation_at(index)
            .map(|generation| Position { index, generation })
    }

    // Whether the sequencer's entry at `position` is this replica's too. The
    // entries that this replica knows as committed are the same everywhere.
    pub(crate) fn holds(&self, position: Position) -> bool {
        position.index <= self.state.committed
            || self.generation_at(position.index) == Some(position.generation)
    }

    pub fn stored_bytes(&self) -> u64 {
        let snapshots: u64 = self
            .state
            .snapshots
            .iter()
            .map(|snapshot| snapshot.size_bytes)
            .sum();
        self.entry_bytes + snapshots
    }

    // The index after which the entries through `through` take at most `bytes`.
    pub fn before_newest(&self, through: u64, bytes: u64) -> u64 {
        let mut left = bytes;
        let mut index = through;
        while index >= self.first()
            && let Some(location) = self.location(index)
            && let Some(rest) = left.checked_sub(location.stored())
        {
            left = rest;
            index -= 1;
        }
        index
    }

    // Raises the accepted generation, as a claim does.
    pub(crate) fn accept(&mut self, generation: u64) -> Result<()> {
        if generation > self.state.accepted {
            self.save(State {
                accepted: generation,
                ..self.state.clone()
            })?;
        }
        Ok(())
    }

    // Takes entries from the sequencer of `generation`, the generation this
    // replica accepted. At its own log generation the replica's log must
    // reach `prev`, and entries it already holds are skipped. From an older
    // one, the entry at `prev` must match, and the log is cut only where it
    // differs from the sequencer's: it may be one of few that hold what was
    // acknowledged. The replica takes the new log generation once it holds
    // the log the generation adopted, through `end`: a partial copy keeps the
    // old one, so a later claim can't adopt it over a longer log it is a
    // prefix of. A damaged log starts over with entries from the log's start,
    // and counts again once it holds all that was committed, with the
    // sequencer's newest snapshot.
    pub(crate) fn append(&mut self, generation: u64, batch: Batch<'_>) -> Result<Appended> {
        let Batch {
            prev,
            entries,
            committed,
            end,
            snapshot,
        } = batch;
        if generation != self.state.accepted {
            return Err(Error::conflict(format!(
                "an append of generation {generation} reached a replica at generation {}",
                self.state.accepted
            )));
        }

        let after = prev.map_or(0, |prev| prev.index);
        for (expected, entry) in (after + 1..).zip(entries) {
            if entry.index != expected || entry.generation > generation {
                return Err(Error::invalid(
                    "an append's entries follow its previous position in order",
                ));
            }
        }

        if self.state.damaged && !self.copying {
            if prev.is_some() {
                return Ok(Appended::Diverged);
            }

            self.start_over(None, None)?;
        }

        self.finish_truncation()?;
        if prev.is_some_and(|prev| !self.holds(prev)) || after > self.last_index() {
            return Ok(Appended::Diverged);
        }

        if self.is_whole(generation) {
            let last = self.last_index();
            let fresh: Vec<&Entry> = entries.iter().filter(|entry| entry.index > last).collect();
            self.write(&fresh)?;
            self.observe_commit(committed);
            return Ok(Appended::Through(last.max(after + len_u64(entries.len()))));
        }

        // The entries through the base are committed, so the sequencer's are
        // the same.
        let fresh: Vec<&Entry> = entries
            .iter()
            .skip_while(|entry| {
                entry.index < self.first()
                    || self.generation_at(entry.index) == Some(entry.generation)
            })
            .collect();
        if let Some(first) = fresh.first() {
            self.truncate_after(first.index - 1)?;
        }

        self.write(&fresh)?;
        let through = (after + len_u64(entries.len())).max(self.first() - 1);
        let is_copied =
            !self.state.damaged || (through >= committed && self.snapshot_index() >= snapshot);
        if through >= end && is_copied {
            self.truncate_after(through)?;
            self.save(State {
                log_generation: generation,
                damaged: false,
                ..self.state.clone()
            })?;
            self.copying = false;
            self.observe_commit(committed);
        }
        Ok(Appended::Through(through))
    }

    // Whether this replica's log is a prefix of the log of the sequencer of
    // `generation` and holds all that was committed before.
    pub(crate) fn is_whole(&self, generation: u64) -> bool {
        self.state.log_generation == generation && !self.state.damaged
    }

    // Raises the commit index to what the sequencer committed, as far as
    // this replica's log is a prefix of the sequencer's.
    pub(crate) fn observe_commit(&mut self, committed: u64) {
        if self.is_whole(self.state.accepted) {
            let reach = committed.min(self.last_index());
            if reach > self.state.committed {
                self.state.committed = reach;
            }
        }
    }

    // Entries from `from` on, at most `max_entries` and about `max_bytes`
    // (always at least one), through `through`.
    pub fn read(
        &self,
        from: u64,
        through: u64,
        max_entries: usize,
        max_bytes: u64,
    ) -> Result<Vec<Entry>> {
        let from = from.max(self.first());
        let through = through.min(self.last_index());
        let mut entries = Vec::new();
        let mut bytes = 0;
        let mut index = from;
        let mut open: Option<(u64, File)> = None;
        while index <= through && entries.len() < max_entries {
            let Some(location) = self.location(index) else {
                break;
            };
            let size = u64::from(location.length);
            if !entries.is_empty() && bytes + size > max_bytes {
                break;
            }

            let file = match &mut open {
                Some((chunk, file)) if *chunk == location.chunk => file,
                _ => {
                    let file = File::open(self.chunk_path(location.chunk))?;
                    &mut open.insert((location.chunk, file)).1
                }
            };
            file.seek(SeekFrom::Start(
                location.offset + len_u64(RECORD_HEADER_BYTES),
            ))?;
            let mut sealed = vec![0; usize::try_from(location.length)?];
            file.read_exact(&mut sealed)?;
            entries.push(Entry {
                index,
                generation: location.generation,
                data: self.cipher.open_entry(index, location.generation, sealed)?,
            });
            bytes += size;
            index += 1;
        }
        Ok(entries)
    }

    // Drops the entries through `through`, or through the oldest snapshot
    // kept if that is older, so every index from that snapshot on can be
    // rebuilt, and the chunks that hold only those. Answers the first index
    // kept.
    pub(crate) fn trim(&mut self, through: u64) -> Result<u64> {
        if self.state.damaged {
            return Ok(self.first());
        }

        let limit = self
            .state
            .snapshots
            .first()
            .map_or(0, |snapshot| snapshot.index);
        #[cfg(test)]
        let limit = if mutated(Mutation::TrimPastSnapshot) {
            u64::MAX
        } else {
            limit
        };
        self.finish_truncation()?;
        let through = through.min(limit).min(self.last_index());
        if through < self.first() {
            return Ok(self.first());
        }

        let Some(base) = self.position_at(through) else {
            return Ok(self.first());
        };
        self.save(State {
            base: Some(base),
            ..self.state.clone()
        })?;
        self.drop_trimmed()?;
        Ok(self.first())
    }

    // Gives up what can't be read any more, once a person accepted the loss:
    // the log goes on from its last good entry, or from its newest snapshot if
    // that is past it. Entries after a gap at the log's start stay only if the
    // snapshot fills the gap.
    pub(crate) fn accept_loss(&mut self) -> Result<()> {
        self.finish_truncation()?;
        let last = if self.start > self.first() {
            self.first() - 1
        } else {
            self.last_index()
        };
        let ahead = self
            .snapshot()
            .filter(|snapshot| snapshot.index > last)
            .map(SnapshotMeta::position);
        if !self.state.damaged && ahead.is_none() {
            return Ok(());
        }

        let mut state = State {
            damaged: false,
            ..self.state.clone()
        };
        let from = ahead.map_or(last, |position| position.index);
        state.base = ahead.or(state.base);
        if (self.start - 1..=self.last_index()).contains(&from) {
            state.committed = state
                .committed
                .max(ahead.map_or(0, |position| position.index));
        } else {
            state.committed = from;
            state.truncate_after = Some(0);
        }

        self.save(state)?;
        self.copying = false;
        self.finish_truncation()
    }

    // Removes the chunks that hold only entries before the first index kept.
    fn drop_trimmed(&mut self) -> Result<()> {
        let first = self.first();
        let chunks = self.chunks()?;
        // A chunk ends where the next one starts.
        let Some(kept) = chunks.iter().rposition(|chunk| *chunk <= first) else {
            return Ok(());
        };
        if kept == 0 {
            return Ok(());
        }

        for chunk in &chunks[..kept] {
            fs::remove_file(self.chunk_path(*chunk)).ignore_not_found()?;
        }

        capsid_host::sync_directory(self.directory.join(CHUNKS))?;
        let start = chunks[kept];
        let dropped = usize::try_from(start.saturating_sub(self.start))?;
        for location in self.locations.drain(..dropped.min(self.locations.len())) {
            self.entry_bytes -= location.stored();
        }

        self.start = start;
        Ok(())
    }

    fn location(&self, index: u64) -> Option<Location> {
        let offset = usize::try_from(index.checked_sub(self.start)?).ok()?;
        self.locations.get(offset).copied()
    }

    fn chunk_path(&self, chunk: u64) -> PathBuf {
        self.directory.join(CHUNKS).join(format!("{chunk:020}.log"))
    }

    fn chunks(&self) -> Result<Vec<u64>> {
        let mut chunks = Vec::new();
        for entry in fs::read_dir(self.directory.join(CHUNKS))? {
            let path = entry?.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("log") {
                continue;
            }
            if let Some(first) = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.parse::<u64>().ok())
            {
                chunks.push(first);
            }
        }

        chunks.sort_unstable();
        Ok(chunks)
    }

    // Takes a new state once it is stored, so that a generation whose save
    // failed is not answered as accepted.
    fn save(&mut self, state: State) -> Result<()> {
        capsid_host::atomic_json(&self.directory.join(STATE_FILE), &state)?;
        self.state = state;
        Ok(())
    }

    // Reads what the files hold, finishes what a crash interrupted, and marks
    // the replica as damaged if something is missing that no crash explains.
    fn recover(&mut self) -> Result<()> {
        self.drop_trimmed()?;
        let snapshots = self.whole_snapshots()?;
        let lost = self.read_chunks()? || (self.first() > 1 && snapshots.is_empty());
        #[cfg(test)]
        let lost = lost && !mutated(Mutation::CutDamage);
        fs::remove_file(self.directory.join(PARTIAL_SNAPSHOT)).ignore_not_found()?;
        if lost && !self.state.damaged {
            diagnostic::warning!(
                "the log in {} is damaged after entry {}",
                self.directory.display(),
                self.last_index()
            );
        }

        if lost || self.state.damaged {
            // The files stay as they are until a sequencer starts them over.
            let committed = self.state.committed.min(self.last_index());
            return self.save(State {
                damaged: true,
                committed,
                snapshots,
                ..self.state.clone()
            });
        }

        if snapshots != self.state.snapshots {
            self.save(State {
                snapshots,
                ..self.state.clone()
            })?;
        }
        self.finish_truncation()
    }

    // Reads the records of every chunk as far as they check, and answers
    // whether some are gone that this replica had synced. What follows is to
    // be cut: a torn end, or once the log starts over, everything after the
    // damage.
    fn read_chunks(&mut self) -> Result<bool> {
        let chunks = self.chunks()?;
        self.start = chunks.first().copied().unwrap_or_else(|| self.first());
        let mut expected = self.start;
        let mut known = self.state.committed;
        // The accepted generation is stored before the first entry, so entries
        // without one lost their state.
        let mut early =
            self.start > self.first() || (self.state.accepted == 0 && !chunks.is_empty());
        for (position, chunk) in chunks.iter().copied().enumerate() {
            let newest = position + 1 == chunks.len();
            if chunk != expected {
                self.cut = Some(End { chunk, length: 0 });
                early = true;
                break;
            }

            let path = self.chunk_path(chunk);
            let bytes = fs::read(&path)?;
            let mut offset = 0;
            while let Some(found) =
                record::parse(&bytes[offset..]).filter(|found| found.index == expected)
            {
                let location = Location {
                    chunk,
                    offset: len_u64(offset),
                    generation: found.generation,
                    length: found.length,
                };
                offset += usize::try_from(location.stored())?;
                self.entry_bytes += location.stored();
                self.locations.push(location);
                known = known.max(found.synced);
                expected += 1;
            }

            if offset < bytes.len() || (offset == 0 && newest) {
                known = known.max(record::synced_within(&bytes[offset..], expected));
                self.cut = Some(End {
                    chunk,
                    length: len_u64(offset),
                });
                early |= !newest;
                break;
            }

            if newest {
                // What was read may only be in the page cache.
                File::open(&path)?.sync_data()?;
            }
        }

        if self.locations.is_empty() {
            self.start = self.first();
        }

        // Entries that were to be cut anyway aren't missed.
        let kept = self.state.truncate_after.unwrap_or(u64::MAX);
        Ok((early && expected <= kept) || known.min(kept) > self.last_index())
    }

    // Cuts every entry after `index`, with a mark first, so that a crash
    // can't leave some of them.
    fn truncate_after(&mut self, index: u64) -> Result<()> {
        if index >= self.last_index() {
            return Ok(());
        }

        self.save(State {
            truncate_after: Some(index),
            ..self.state.clone()
        })?;
        self.finish_truncation()
    }

    // Finishes the cuts that a crash or an error interrupted: of the entries
    // after `truncate_after`, and of the files. Everything that changes the
    // log calls this first.
    fn finish_truncation(&mut self) -> Result<()> {
        if let Some(after) = self.state.truncate_after {
            self.cut_after(after)?;
            self.save(State {
                truncate_after: None,
                ..self.state.clone()
            })?;
        }
        self.finish_cut()
    }

    // Drops the locations from `keep` on.
    fn forget_after(&mut self, keep: usize) {
        for location in self.locations.drain(keep.min(self.locations.len())..) {
            self.entry_bytes -= location.stored();
        }
    }

    // Cuts every entry after `index`.
    fn cut_after(&mut self, index: u64) -> Result<()> {
        let keep = usize::try_from((index + 1).saturating_sub(self.start))?;
        if let Some(first) = self.locations.get(keep) {
            self.cut = Some(End {
                chunk: first.chunk,
                length: first.offset,
            });
            self.forget_after(keep);
        }

        if self.locations.is_empty() {
            self.start = self.first();
        }
        self.finish_cut()
    }

    // Cuts the files where `cut` says, after the last entry of `locations`.
    fn finish_cut(&mut self) -> Result<()> {
        let Some(end) = self.cut else {
            return Ok(());
        };
        // The newest first, so that a crash leaves no gap.
        for chunk in self.chunks()?.into_iter().rev() {
            if chunk > end.chunk || (chunk == end.chunk && end.length == 0) {
                fs::remove_file(self.chunk_path(chunk)).ignore_not_found()?;
            }
        }

        if end.length > 0 {
            let file = OpenOptions::new()
                .write(true)
                .open(self.chunk_path(end.chunk))?;
            file.set_len(end.length)?;
            file.sync_all()?;
        }

        capsid_host::sync_directory(self.directory.join(CHUNKS))?;
        self.cut = None;
        Ok(())
    }

    // Writes and syncs `entries`, which follow the last one, all or none.
    fn write(&mut self, entries: &[&Entry]) -> Result<()> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        if first.index != self.last_index() + 1 {
            return Err(Error::internal(format!(
                "entry {} doesn't follow the log's last, {}",
                first.index,
                self.last_index()
            )));
        }

        if entries
            .iter()
            .any(|entry| len_u64(entry.data.len()) > MAX_ENTRY_BYTES)
        {
            return Err(Error::invalid(format!(
                "an entry holds at most {MAX_ENTRY_BYTES} bytes"
            )));
        }

        let synced = self.last_index();
        let held = self.locations.len();
        if held == 0 {
            self.start = first.index;
        }

        let end = self.locations.last().map_or(
            End {
                chunk: first.index,
                length: 0,
            },
            |last| End {
                chunk: last.chunk,
                length: last.offset + last.stored(),
            },
        );
        let written = self.write_records(entries, end, synced);
        if written.is_err() {
            self.forget_after(held);
            self.cut = Some(end);
            if let Err(error) = self.finish_cut() {
                diagnostic::warning!(
                    "the records of a failed append stay in {} until its next write: {}",
                    self.directory.display(),
                    error.report()
                );
            }
        }
        written
    }

    // Writes entries from `end` on, starting new chunks as they fill. Those
    // through `synced` are on the disk.
    fn write_records(&mut self, entries: &[&Entry], mut end: End, synced: u64) -> Result<()> {
        let mut file: Option<File> = None;
        let mut created = false;
        for entry in entries {
            if end.length >= CHUNK_BYTES {
                if let Some(file) = file.take() {
                    file.sync_data()?;
                }

                end = End {
                    chunk: entry.index,
                    length: 0,
                };
            }

            created |= end.length == 0;
            let handle = match &mut file {
                Some(handle) => handle,
                None => file.insert(
                    OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(self.chunk_path(end.chunk))?,
                ),
            };
            let sealed = self
                .cipher
                .seal_entry(entry.index, entry.generation, &entry.data)?;
            let encoded = record::encode(entry.index, entry.generation, synced, &sealed)?;
            handle.write_all(&encoded)?;
            let location = Location {
                chunk: end.chunk,
                offset: end.length,
                generation: entry.generation,
                length: u32::try_from(sealed.len())?,
            };
            self.entry_bytes += location.stored();
            self.locations.push(location);
            end.length += location.stored();
        }

        if let Some(file) = file {
            file.sync_data()?;
        }

        if created {
            capsid_host::sync_directory(self.directory.join(CHUNKS))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
