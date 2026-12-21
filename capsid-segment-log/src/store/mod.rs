use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek as _, SeekFrom, Write as _},
    mem,
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound as _, len_u64, units::MIB};
use capsid_error::{Error, Result};
#[cfg(test)]
use capsid_host::secret::SealingKey;
use capsid_host::secret::{ENTRY_OVERHEAD, LedgerCipher, SNAPSHOT_IV_BYTES};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::protocol::MAX_MESSAGE_DATA_BYTES;

// A chunk file takes no more records once it holds this many bytes.
const CHUNK_BYTES: u64 = 8 * MIB;

// Length, checksum, index, and generation, before each record's bytes.
const RECORD_HEADER_BYTES: usize = 4 + 4 + 8 + 8;

// The most one entry may hold; larger lengths are damage.
const MAX_ENTRY_BYTES: usize = 16 * 1024 * 1024;

// The most a record may hold: an entry's bytes, sealed.
const MAX_RECORD_DATA_BYTES: usize = MAX_ENTRY_BYTES + ENTRY_OVERHEAD;

const STATE_FILE: &str = "state.json";

const CHUNKS: &str = "chunks";

const SNAPSHOTS: &str = "snapshots";

const PARTIAL_SNAPSHOT: &str = "partial.bin";

// An entry of a log: its index, the generation whose sequencer wrote it, and
// its bytes, which the log never reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub index: u64,

    pub generation: u64,

    pub data: Vec<u8>,
}

impl Entry {
    pub fn position(&self) -> Position {
        Position {
            index: self.index,
            generation: self.generation,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub index: u64,

    pub generation: u64,
}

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

// What a replica stores of a log besides its entries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    // The newest generation this replica took a request of.
    pub accepted: u64,

    // The generation whose sequencer last made this replica's log a prefix of
    // its own. A claim adopts the log with the greatest (log generation, last
    // index).
    pub log_generation: u64,

    // Entries through this index are committed; it may lag after a restart.
    pub committed: u64,

    // The position before the first retained entry: the trim point, or the
    // snapshot a replica that was behind installed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<Position>,

    // The snapshots kept, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshots: Vec<SnapshotMeta>,

    // Set before a divergent suffix is cut; the cut is finished on open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncate_after: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct Location {
    chunk: u64,

    offset: u64,

    generation: u64,

    // The record's bytes: the entry's, sealed.
    length: u32,
}

// What an append at a generation came to on this replica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Appended {
    // The replica holds the log through `through`.
    Through(u64),

    // The entry before the append isn't the one the sequencer names, or the
    // replica's log ends before it.
    Diverged,
}

// One replica's copy of one log: append-only chunk files of checksummed
// records, `state.json`, and the newest snapshots.
//
// Its entries and snapshots are encrypted with `cipher`, the log's own: each
// record holds its entry sealed, and each snapshot's file a counter block and
// then its bytes at their plaintext offsets. Checksums cover what is stored,
// so a torn tail is cut as before. What the store answers is plain.
//
// Crash safety:
// - An append writes its records to the last chunk and syncs it before it
//   answers; a torn or damaged tail is found by its checksum on open and cut.
// - An append that makes the log a prefix of a newer generation's first
//   records the new log generation and the index to cut after, then cuts the
//   divergent suffix, then clears the mark, then appends; a crash in between
//   leaves a prefix of the new generation's log, and the cut is finished on
//   open.
// - A trim records the new base before it removes whole chunks below it.
// - A snapshot is written to `partial.bin` and renamed into `snapshots/`
//   before the state names it.
pub struct SegmentStore {
    directory: PathBuf,

    cipher: LedgerCipher,

    state: State,

    // Every entry from the first chunk's on, by index.
    locations: Vec<Location>,

    // The index of `locations[0]`.
    start: u64,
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
            start: 1,
        };
        store.recover()?;
        Ok(store)
    }

    pub fn state(&self) -> &State {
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
    pub fn generation_at(&self, index: u64) -> Option<u64> {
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

        let offset = usize::try_from(index.checked_sub(self.start)?).ok()?;
        self.locations
            .get(offset)
            .map(|location| location.generation)
    }

    pub fn stored_bytes(&self) -> u64 {
        let entries: u64 = self
            .locations
            .iter()
            .map(|location| u64::from(location.length) + len_u64(RECORD_HEADER_BYTES))
            .sum();
        entries
            + self
                .state
                .snapshots
                .iter()
                .map(|snapshot| snapshot.size_bytes)
                .sum::<u64>()
    }

    // Raises the accepted generation, as a claim does.
    pub(crate) fn accept(&mut self, generation: u64) -> Result<()> {
        if generation > self.state.accepted {
            self.state.accepted = generation;
            self.save()?;
        }
        Ok(())
    }

    // Takes `entries`, which follow `prev`, from the sequencer of
    // `generation`, the generation this replica accepted. At its own log
    // generation the replica's log must reach `prev`, and entries it already
    // holds are skipped; from an older one, the entry at `prev` must match,
    // and everything after it is cut before the entries are written. The
    // replica takes the new log generation only once it holds the log the
    // generation adopted, through `end`: a partial copy keeps the old one,
    // so a later claim can't adopt it over a longer log it is a prefix of.
    // `committed` is the sequencer's commit index.
    pub(crate) fn append(
        &mut self,
        generation: u64,
        prev: Option<Position>,
        entries: &[Entry],
        committed: u64,
        end: u64,
    ) -> Result<Appended> {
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

        let matches = match prev {
            None => true,
            Some(prev) => {
                prev.index <= self.state.committed
                    || self.generation_at(prev.index) == Some(prev.generation)
            }
        };
        if !matches || after > self.last_index() {
            return Ok(Appended::Diverged);
        }

        if self.state.log_generation == generation {
            let last = self.last_index();
            let fresh: Vec<&Entry> = entries.iter().filter(|entry| entry.index > last).collect();
            self.write(&fresh)?;
        } else {
            self.state.truncate_after = Some(after);
            self.save()?;
            self.cut_after(after)?;
            self.state.truncate_after = None;
            self.save()?;
            let all: Vec<&Entry> = entries.iter().collect();
            self.write(&all)?;
            if self.last_index() >= end {
                self.state.log_generation = generation;
                self.save()?;
            }
        }

        self.observe_commit(committed);
        Ok(Appended::Through(self.last_index()))
    }

    // Raises the commit index to what the sequencer committed, as far as
    // this replica's log is a prefix of the sequencer's.
    pub(crate) fn observe_commit(&mut self, committed: u64) {
        if self.state.log_generation == self.state.accepted {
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

    fn snapshot_path(&self, index: u64) -> PathBuf {
        self.directory
            .join(SNAPSHOTS)
            .join(format!("{index:020}.bin"))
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
    // part starts a new one.
    pub fn write_snapshot_part(&self, offset: u64, data: &[u8]) -> Result<()> {
        let path = self.directory.join(PARTIAL_SNAPSHOT);
        let (mut file, iv) = if offset == 0 {
            let iv = LedgerCipher::snapshot_iv()?;
            let mut file = File::create(&path)?;
            file.write_all(&iv)?;
            (file, iv)
        } else {
            let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
            let iv = read_iv(&mut file)?;
            (file, iv)
        };
        if file.metadata()?.len() != len_u64(SNAPSHOT_IV_BYTES) + offset {
            return Err(Error::conflict(format!(
                "a snapshot part at offset {offset} doesn't follow the parts before it"
            )));
        }

        let mut sealed = data.to_vec();
        self.cipher.apply_snapshot(&iv, offset, &mut sealed)?;
        file.seek(SeekFrom::Start(len_u64(SNAPSHOT_IV_BYTES) + offset))?;
        file.write_all(&sealed)?;
        Ok(())
    }

    // Takes the snapshot whose parts were written, once its size and digest
    // check, as the newest, and keeps the newest `keep`. A replica whose log
    // doesn't hold the snapshot's position starts its log after it.
    pub fn finish_snapshot(&mut self, meta: &SnapshotMeta, keep: usize) -> Result<()> {
        let partial = self.directory.join(PARTIAL_SNAPSHOT);
        let mut file = File::open(&partial)?;
        file.sync_all()?;
        let size = file
            .metadata()?
            .len()
            .saturating_sub(len_u64(SNAPSHOT_IV_BYTES));
        let iv = read_iv(&mut file)?;
        let digest = ContentDigest::read(Plain {
            file,
            cipher: &self.cipher,
            iv,
            offset: 0,
        })?;
        if size != meta.size_bytes || digest != meta.digest {
            return Err(Error::invalid(format!(
                "the snapshot at index {} doesn't match its size and digest",
                meta.index
            )));
        }

        if self.holds_snapshot(meta.index) {
            fs::remove_file(&partial)?;
            return Ok(());
        }

        capsid_host::rename_durable(&partial, &self.snapshot_path(meta.index))?;
        self.keep_snapshot(meta, keep)
    }

    fn holds_snapshot(&self, index: u64) -> bool {
        self.snapshot().is_some_and(|held| held.index >= index)
    }

    // Takes a snapshot whose file is already in `snapshots/` as the newest,
    // and drops the oldest beyond `keep`. A snapshot the log doesn't reach
    // is kept alone, since the entries after the older ones are gone.
    pub(crate) fn keep_snapshot(&mut self, meta: &SnapshotMeta, keep: usize) -> Result<()> {
        if self.holds_snapshot(meta.index) {
            return Ok(());
        }

        let covered = self.generation_at(meta.index) == Some(meta.generation);
        let mut dropped = if covered {
            Vec::new()
        } else {
            mem::take(&mut self.state.snapshots)
        };
        self.state.snapshots.push(meta.clone());
        let beyond = self.state.snapshots.len().saturating_sub(keep.max(1));
        dropped.extend(self.state.snapshots.drain(..beyond));
        if covered {
            self.save()?;
        } else {
            // The log doesn't reach the snapshot, or holds another entry at
            // its index: it starts after the snapshot. It keeps its log
            // generation until it holds the sequencer's log to its end.
            self.state.base = Some(Position {
                index: meta.index,
                generation: meta.generation,
            });
            self.state.committed = self.state.committed.max(meta.index);
            self.save()?;
            self.locations.clear();
            self.start = meta.index + 1;
            for chunk in self.chunks()? {
                fs::remove_file(self.chunk_path(chunk)).ignore_not_found()?;
            }

            capsid_host::sync_directory(self.directory.join(CHUNKS))?;
        }

        for old in dropped {
            if old.index != meta.index {
                fs::remove_file(self.snapshot_path(old.index)).ignore_not_found()?;
            }
        }
        Ok(())
    }

    // Drops the entries through `through`, or through the oldest snapshot
    // kept if that is older, so every index from that snapshot on can be
    // rebuilt, and the chunks that hold only those. Answers the first index
    // kept.
    pub fn trim(&mut self, through: u64) -> Result<u64> {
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
        let through = through.min(limit).min(self.last_index());
        if through < self.first() {
            return Ok(self.first());
        }

        let Some(generation) = self.generation_at(through) else {
            return Ok(self.first());
        };
        self.state.base = Some(Position {
            index: through,
            generation,
        });
        self.save()?;

        let chunks = self.chunks()?;
        let mut removed = false;
        for pair in chunks.windows(2) {
            // A chunk is whole below the trim point when the next one starts
            // at or before the first index kept.
            if pair[1] <= through + 1 {
                fs::remove_file(self.chunk_path(pair[0])).ignore_not_found()?;
                removed = true;
            }
        }

        if removed {
            capsid_host::sync_directory(self.directory.join(CHUNKS))?;
            self.reload()?;
        }
        Ok(self.first())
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

    fn save(&self) -> Result<()> {
        capsid_host::atomic_json(&self.directory.join(STATE_FILE), &self.state)?;
        Ok(())
    }

    fn recover(&mut self) -> Result<()> {
        self.reload()?;
        if let Some(after) = self.state.truncate_after {
            self.cut_after(after)?;
            self.state.truncate_after = None;
            self.save()?;
        }

        // Finish a trim: chunks wholly below the base.
        let first = self.first();
        let chunks = self.chunks()?;
        let mut removed = false;
        for pair in chunks.windows(2) {
            if pair[1] <= first {
                fs::remove_file(self.chunk_path(pair[0])).ignore_not_found()?;
                removed = true;
            }
        }

        if removed {
            self.reload()?;
        }

        let partial = self.directory.join(PARTIAL_SNAPSHOT);
        fs::remove_file(partial).ignore_not_found()?;
        Ok(())
    }

    // Reads every chunk's records, cutting a damaged or torn tail and the
    // chunks after it.
    fn reload(&mut self) -> Result<()> {
        self.locations.clear();
        let chunks = self.chunks()?;
        let first_chunk = chunks.first().copied();
        self.start = first_chunk.unwrap_or_else(|| self.first());
        let mut expected = self.start;
        let mut damaged = false;
        for chunk in chunks {
            let path = self.chunk_path(chunk);
            if damaged || chunk != expected {
                fs::remove_file(&path).ignore_not_found()?;
                damaged = true;
                continue;
            }

            let bytes = fs::read(&path)?;
            let mut offset = 0;
            while offset < bytes.len() {
                if let Some((generation, length)) = parse_record(&bytes[offset..], expected) {
                    self.locations.push(Location {
                        chunk,
                        offset: len_u64(offset),
                        generation,
                        length,
                    });
                    offset += RECORD_HEADER_BYTES + usize::try_from(length)?;
                    expected += 1;
                } else {
                    let file = OpenOptions::new().write(true).open(&path)?;
                    file.set_len(len_u64(offset))?;
                    file.sync_all()?;
                    damaged = true;
                    break;
                }
            }
        }

        if self.locations.is_empty() {
            self.start = self.first();
            for chunk in self.chunks()? {
                if fs::metadata(self.chunk_path(chunk))?.len() == 0 {
                    fs::remove_file(self.chunk_path(chunk)).ignore_not_found()?;
                }
            }
        }
        Ok(())
    }

    // Cuts every entry after `index`.
    fn cut_after(&mut self, index: u64) -> Result<()> {
        if index >= self.start + len_u64(self.locations.len()) {
            return Ok(());
        }

        // `index` is below the log's end, so `keep` is at most its length.
        let keep = if index < self.start {
            0
        } else {
            usize::try_from(index - self.start + 1)?
        };
        let cut = self.locations.get(keep).copied();
        if let Some(cut) = cut {
            for chunk in self.chunks()? {
                if chunk > cut.chunk {
                    fs::remove_file(self.chunk_path(chunk)).ignore_not_found()?;
                }
            }

            let file = OpenOptions::new()
                .write(true)
                .open(self.chunk_path(cut.chunk))?;
            file.set_len(cut.offset)?;
            file.sync_all()?;
            if cut.offset == 0 {
                fs::remove_file(self.chunk_path(cut.chunk)).ignore_not_found()?;
            }

            capsid_host::sync_directory(self.directory.join(CHUNKS))?;
        }

        self.locations.truncate(keep);
        if self.locations.is_empty() {
            self.start = index + 1;
        }
        Ok(())
    }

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

        if self.locations.is_empty() {
            self.start = first.index;
        }

        let mut chunk = self.locations.last().map(|location| location.chunk);
        let mut file: Option<File> = None;
        let mut size = match chunk {
            Some(chunk) => fs::metadata(self.chunk_path(chunk))?.len(),
            None => 0,
        };
        let mut created = false;
        for entry in entries {
            if entry.data.len() > MAX_ENTRY_BYTES {
                return Err(Error::invalid(format!(
                    "an entry holds at most {MAX_ENTRY_BYTES} bytes"
                )));
            }

            if chunk.is_none() || size >= CHUNK_BYTES {
                if let Some(file) = file.take() {
                    file.sync_data()?;
                }

                chunk = Some(entry.index);
                size = 0;
                created = true;
            }

            let current = chunk.unwrap_or(entry.index);
            let handle = match &mut file {
                Some(handle) => handle,
                None => file.insert(
                    OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(self.chunk_path(current))?,
                ),
            };
            let sealed = self
                .cipher
                .seal_entry(entry.index, entry.generation, &entry.data)?;
            let record = encode_record(entry.index, entry.generation, &sealed)?;
            handle.write_all(&record)?;
            self.locations.push(Location {
                chunk: current,
                offset: size,
                generation: entry.generation,
                length: u32::try_from(sealed.len())?,
            });
            size += len_u64(record.len());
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

fn checksum(index: u64, generation: u64, data: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&index.to_be_bytes());
    hasher.update(&generation.to_be_bytes());
    hasher.update(data);
    hasher.finalize()
}

fn encode_record(index: u64, generation: u64, data: &[u8]) -> Result<Vec<u8>> {
    let mut record = Vec::with_capacity(RECORD_HEADER_BYTES + data.len());
    let length = u32::try_from(data.len())?;
    record.extend_from_slice(&length.to_be_bytes());
    record.extend_from_slice(&checksum(index, generation, data).to_be_bytes());
    record.extend_from_slice(&index.to_be_bytes());
    record.extend_from_slice(&generation.to_be_bytes());
    record.extend_from_slice(data);
    Ok(record)
}

// The generation and length of the record at the start of `bytes`, when it
// is whole, checks, and has index `expected`.
fn parse_record(bytes: &[u8], expected: u64) -> Option<(u64, u32)> {
    let header = bytes.get(..RECORD_HEADER_BYTES)?;
    let length = u32::from_be_bytes(header[0..4].try_into().ok()?);
    let sum = u32::from_be_bytes(header[4..8].try_into().ok()?);
    let index = u64::from_be_bytes(header[8..16].try_into().ok()?);
    let generation = u64::from_be_bytes(header[16..24].try_into().ok()?);
    let size = usize::try_from(length).ok()?;
    if size > MAX_RECORD_DATA_BYTES || index != expected {
        return None;
    }

    let data = bytes.get(RECORD_HEADER_BYTES..RECORD_HEADER_BYTES + size)?;
    (checksum(index, generation, data) == sum).then_some((generation, length))
}

// The cipher of the logs in tests, the same each time a store reopens.
#[cfg(test)]
pub(crate) fn fixed_cipher() -> Result<LedgerCipher> {
    let key = SealingKey::from_bytes(&[7; 32])?;
    Ok(LedgerCipher::create(&key)?)
}

fn read_iv(file: &mut File) -> Result<[u8; SNAPSHOT_IV_BYTES]> {
    let mut iv = [0; SNAPSHOT_IV_BYTES];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut iv)?;
    Ok(iv)
}

// The plaintext of a snapshot's file, read from after its counter block.
struct Plain<'a> {
    file: File,

    cipher: &'a LedgerCipher,

    iv: [u8; SNAPSHOT_IV_BYTES],

    offset: u64,
}

impl Read for Plain<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.file.read(buffer)?;
        self.cipher
            .apply_snapshot(&self.iv, self.offset, &mut buffer[..read])
            .map_err(capsid_host::Error::into_io)?;
        self.offset += len_u64(read);
        Ok(read)
    }
}

#[cfg(test)]
mod tests;
