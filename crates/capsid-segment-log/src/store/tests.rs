use std::{fs, ops::RangeInclusive};

use capsid_core::{testing::Result, units::bytes_usize};
use capsid_host::secret::{ENTRY_OVERHEAD, SealingKey};
use capsid_protocol::ContentDigest;

use super::*;
use crate::testing::fixed_cipher;

fn entry(index: u64, generation: u64) -> Entry {
    Entry {
        index,
        generation,
        data: format!("entry {index} of {generation}").into_bytes(),
    }
}

fn entries(range: RangeInclusive<u64>, generation: u64) -> Vec<Entry> {
    range.map(|index| entry(index, generation)).collect()
}

fn batch(prev: Option<Position>, entries: &[Entry], committed: u64, end: u64) -> Batch<'_> {
    Batch {
        prev,
        entries,
        committed,
        end,
        snapshot: 0,
    }
}

fn position(index: u64, generation: u64) -> Position {
    Position { index, generation }
}

fn open(directory: &Path, generation: u64) -> Result<SegmentStore> {
    let mut store = SegmentStore::open(directory, fixed_cipher()?)?;
    store.accept(generation)?;
    Ok(store)
}

impl SegmentStore {
    // Flips a bit in the bytes of a stored record.
    pub(crate) fn damage(&self, index: u64) -> Result {
        let location = self.location(index).ok_or("no such record")?;
        let path = self.chunk_path(location.chunk);
        let mut bytes = fs::read(&path)?;
        bytes[usize::try_from(location.offset)? + RECORD_HEADER_BYTES] ^= 1;
        fs::write(&path, bytes)?;
        Ok(())
    }

    // The entries before those of the last append, whose damage shows.
    pub(crate) fn synced(&self) -> Result<RangeInclusive<u64>> {
        let synced = match self.location(self.last_index()) {
            Some(last) => {
                let bytes = fs::read(self.chunk_path(last.chunk))?;
                record::parse(&bytes[usize::try_from(last.offset)?..])
                    .ok_or("the last record is damaged")?
                    .synced
            }
            None => 0,
        };
        Ok(self.first()..=synced)
    }
}

fn indexes(store: &SegmentStore) -> Result<Vec<(u64, u64)>> {
    Ok(store
        .read(1, u64::MAX, usize::MAX, u64::MAX)?
        .into_iter()
        .map(|entry| (entry.index, entry.generation))
        .collect())
}

#[test]
fn test_appends_survive_a_reopen_and_read_back_in_order() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    assert_eq!(
        store.append(1, batch(None, &entries(1..=3, 1), 0, 0))?,
        Appended::Through(3)
    );
    assert_eq!(
        store.append(1, batch(Some(position(3, 1)), &entries(4..=5, 1), 4, 0))?,
        Appended::Through(5)
    );
    store.save(store.state.clone())?;
    drop(store);

    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.last(), Some(position(5, 1)));
    assert_eq!(store.state().committed, 4);
    assert_eq!(store.state().log_generation, 1);
    let read = store.read(2, 4, usize::MAX, u64::MAX)?;
    assert_eq!(read, entries(2..=4, 1));
    Ok(())
}

#[test]
fn test_a_torn_tail_is_cut_at_every_byte_of_the_last_record() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=3, 1), 0, 0))?;
    let chunk = store.chunk_path(1);
    drop(store);

    let whole = fs::read(&chunk)?;
    let last_start = whole.len() - (RECORD_HEADER_BYTES + entry(3, 1).data.len() + ENTRY_OVERHEAD);
    for cut in last_start..whole.len() {
        fs::write(&chunk, &whole[..cut])?;
        let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
        assert_eq!(store.last(), Some(position(2, 1)), "cut at {cut}");
        assert_eq!(fs::metadata(&chunk)?.len(), u64::try_from(last_start)?);
    }

    // Nothing says whether the last record was torn or damaged later.
    let mut damaged = whole.clone();
    if let Some(byte) = damaged.last_mut() {
        *byte ^= 0xff;
    }
    fs::write(&chunk, &damaged)?;
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.last(), Some(position(2, 1)));
    assert!(!store.state().damaged);
    Ok(())
}

#[test]
fn test_a_damaged_record_that_was_committed_stops_the_log_from_counting() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=3, 1), 0, 0))?;
    store.append(1, batch(Some(position(3, 1)), &entries(4..=4, 1), 3, 0))?;
    store.append(1, batch(Some(position(4, 1)), &entries(5..=5, 1), 4, 0))?;
    store.damage(2)?;
    drop(store);

    // Every file stays, and what is before the damage can be read, until a
    // sequencer copies its log over it. The log counts again once it holds
    // all that was committed.
    let size = |store: &SegmentStore| fs::metadata(store.chunk_path(1)).map(|file| file.len());
    let mut store = open(directory.path(), 2)?;
    let kept = size(&store)?;
    assert!(store.state().damaged);
    assert_eq!(indexes(&store)?, vec![(1, 1)]);
    assert_eq!(
        store.append(2, batch(Some(position(1, 1)), &entries(2..=2, 1), 4, 4))?,
        Appended::Diverged
    );
    assert_eq!(size(&store)?, kept);
    assert_eq!(
        store.append(2, batch(None, &entries(1..=4, 1), 5, 4))?,
        Appended::Through(4)
    );
    assert!(store.state().damaged);
    assert_eq!(
        store.append(2, batch(Some(position(4, 1)), &entries(5..=5, 1), 5, 4))?,
        Appended::Through(5)
    );
    assert!(!store.state().damaged);
    assert_eq!(store.state().log_generation, 2);
    Ok(())
}

#[test]
fn test_an_append_of_a_newer_generation_drops_a_divergent_suffix() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=4, 1), 2, 0))?;

    // Generation 2's log holds 1 and 2 of generation 1, then its own 3.
    store.accept(2)?;
    assert_eq!(
        store.append(2, batch(Some(position(2, 1)), &entries(3..=3, 2), 2, 0))?,
        Appended::Through(3)
    );
    assert_eq!(indexes(&store)?, vec![(1, 1), (2, 1), (3, 2)]);
    assert_eq!(store.state().log_generation, 2);
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(indexes(&store)?, vec![(1, 1), (2, 1), (3, 2)]);
    Ok(())
}

#[test]
fn test_a_cut_interrupted_by_a_crash_is_finished_on_open() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=4, 1), 0, 0))?;
    // The new log generation and the mark are saved, the cut isn't made.
    store.save(State {
        log_generation: 2,
        accepted: 2,
        truncate_after: Some(2),
        ..store.state.clone()
    })?;
    drop(store);

    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(indexes(&store)?, vec![(1, 1), (2, 1)]);
    assert_eq!(store.state().truncate_after, None);
    Ok(())
}

// The second chunk can't be created while a directory has its name, so the
// append fails after it wrote its first records, and so does the cut.
#[test]
fn test_a_failed_append_leaves_nothing_that_a_later_one_takes_for_its_own() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=1, 1), 0, 0))?;
    let filled = |fill: u8| -> Vec<Entry> {
        (2..=5)
            .map(|index| Entry {
                index,
                generation: 1,
                data: vec![fill; bytes_usize(3 * MIB)],
            })
            .collect()
    };
    let blocked = store.chunk_path(5);
    fs::create_dir(&blocked)?;
    let first = Some(position(1, 1));
    assert!(store.append(1, batch(first, &filled(1), 0, 0)).is_err());
    assert_eq!(store.last(), first);
    assert!(store.append(1, batch(first, &filled(2), 0, 0)).is_err());
    assert_eq!(store.last(), first);

    fs::remove_dir(&blocked)?;
    assert_eq!(
        store.append(1, batch(first, &filled(3), 0, 0))?,
        Appended::Through(5)
    );
    assert_eq!(store.read(2, 5, usize::MAX, u64::MAX)?, filled(3));
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.read(2, 5, usize::MAX, u64::MAX)?, filled(3));
    Ok(())
}

#[test]
fn test_an_append_without_the_entry_before_it_diverges() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=2, 1), 0, 0))?;

    // A gap at the replica's own log generation.
    assert_eq!(
        store.append(1, batch(Some(position(4, 1)), &entries(5..=5, 1), 0, 0))?,
        Appended::Diverged
    );

    // Another generation's entry before the append.
    store.accept(2)?;
    assert_eq!(
        store.append(2, batch(Some(position(2, 2)), &entries(3..=3, 2), 0, 0))?,
        Appended::Diverged
    );
    assert_eq!(store.state().log_generation, 1);
    assert_eq!(indexes(&store)?, vec![(1, 1), (2, 1)]);
    Ok(())
}

#[test]
fn test_an_append_at_another_generation_than_accepted_is_refused() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 2)?;
    assert!(
        store
            .append(1, batch(None, &entries(1..=1, 1), 0, 0))
            .is_err()
    );
    Ok(())
}

fn put_snapshot(store: &mut SegmentStore, generation: u64, index: u64) -> Result<SnapshotMeta> {
    keep_snapshot(store, generation, index, 1)
}

fn keep_snapshot(
    store: &mut SegmentStore,
    generation: u64,
    index: u64,
    keep: usize,
) -> Result<SnapshotMeta> {
    let data = format!("state through {index}").into_bytes();
    let meta = SnapshotMeta {
        index,
        generation: store.generation_at(index).unwrap_or(generation),
        size_bytes: len_u64(data.len()),
        digest: ContentDigest::of(&data),
        meta: serde_json::Value::Null,
    };
    store.write_snapshot_part(0, &data)?;
    store.finish_snapshot(&meta, None, keep)?;
    Ok(meta)
}

#[test]
fn test_kept_snapshots_hold_back_the_trim_and_the_oldest_goes_first() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=9, 1), 9, 0))?;
    for index in [2, 4, 6] {
        keep_snapshot(&mut store, 1, index, 2)?;
    }

    let kept: Vec<u64> = store.snapshots().iter().map(|meta| meta.index).collect();
    assert_eq!(kept, [4, 6]);
    assert!(!store.snapshot_path(2).exists());
    assert!(store.find_snapshot(4).is_some());
    assert_eq!(store.snapshot().map(|meta| meta.index), Some(6));
    // A trim stops at the oldest kept snapshot, so every index from it on
    // can be rebuilt.
    assert_eq!(store.trim(6)?, 5);
    assert!(store.stored_bytes() > 0);

    // A snapshot past the log is kept alone, and only with the position
    // after which the log starts over.
    store.accept(2)?;
    let data = b"state through 20".to_vec();
    let far = SnapshotMeta {
        index: 20,
        generation: 1,
        size_bytes: len_u64(data.len()),
        digest: ContentDigest::of(&data),
        meta: serde_json::Value::Null,
    };
    store.write_snapshot_part(0, &data)?;
    store.finish_snapshot(&far, None, 2)?;
    assert_eq!(store.snapshot().map(|meta| meta.index), Some(6));
    store.write_snapshot_part(0, &data)?;
    store.finish_snapshot(&far, Some(position(18, 1)), 2)?;
    assert_eq!(store.last(), Some(position(18, 1)));
    let kept: Vec<u64> = store.snapshots().iter().map(|meta| meta.index).collect();
    assert_eq!(kept, [20]);
    assert!(!store.snapshot_path(6).exists());
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.snapshots().len(), 1);
    Ok(())
}

// The log's later entries would otherwise win a claim over a log that has all.
#[test]
fn test_a_log_without_its_first_chunk_goes_on_only_from_a_snapshot() -> Result {
    for saved in [false, true] {
        let directory = tempfile::tempdir()?;
        let mut store = open(directory.path(), 1)?;
        let written: Vec<Entry> = (1..=6)
            .map(|index| Entry {
                index,
                generation: 1,
                data: vec![1; bytes_usize(2 * MIB)],
            })
            .collect();
        store.append(1, batch(None, &written, 0, 0))?;
        if saved {
            put_snapshot(&mut store, 1, 5)?;
        }
        fs::remove_file(store.chunk_path(1))?;
        drop(store);

        let mut store = open(directory.path(), 2)?;
        assert!(store.state().damaged);
        store.accept_loss()?;
        assert!(!store.state().damaged);
        let kept = if saved { vec![(6, 1)] } else { Vec::new() };
        assert_eq!(indexes(&store)?, kept);
        assert_eq!(store.last(), saved.then(|| position(6, 1)));
    }
    Ok(())
}

#[test]
fn test_a_snapshot_with_the_wrong_digest_is_refused() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    let meta = SnapshotMeta {
        index: 1,
        generation: 1,
        size_bytes: 3,
        digest: ContentDigest::of(b"abc"),
        meta: serde_json::Value::Null,
    };
    store.write_snapshot_part(0, b"abd")?;
    assert!(store.finish_snapshot(&meta, None, 1).is_err());
    assert!(store.snapshot().is_none());
    Ok(())
}

#[test]
fn test_a_partial_copy_keeps_the_old_log_generation_until_it_reaches_the_end() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=4, 1), 1, 0))?;

    // The first part of a copy that has the same entries leaves the rest,
    // since this may be one of few replicas that hold them.
    store.accept(2)?;
    assert_eq!(
        store.append(2, batch(None, &entries(1..=2, 1), 1, 4))?,
        Appended::Through(2)
    );
    assert_eq!(store.last(), Some(position(4, 1)));

    // Generation 3 adopted a log of generation 2 that ends at 6; the first
    // part of the copy reaches 3.
    store.accept(3)?;
    assert_eq!(
        store.append(3, batch(Some(position(1, 1)), &entries(2..=3, 2), 1, 6))?,
        Appended::Through(3)
    );
    assert_eq!(store.state().log_generation, 1);
    assert_eq!(indexes(&store)?, vec![(1, 1), (2, 2), (3, 2)]);

    assert_eq!(
        store.append(3, batch(Some(position(3, 2)), &entries(4..=6, 2), 1, 6))?,
        Appended::Through(6)
    );
    assert_eq!(store.state().log_generation, 3);
    Ok(())
}

#[test]
fn test_entries_and_snapshots_are_stored_encrypted_and_read_plain() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, batch(None, &entries(1..=3, 1), 3, 0))?;
    let snapshot = put_snapshot(&mut store, 1, 2)?;
    let plain = format!("state through {}", snapshot.index).into_bytes();
    assert_eq!(store.read_snapshot_part(2, 0)?, plain);
    assert_eq!(store.read_snapshot_part(2, 6)?, plain[6..]);
    drop(store);

    let mut stored = Vec::new();
    for chunk in fs::read_dir(directory.path().join(CHUNKS))? {
        stored.extend(fs::read(chunk?.path())?);
    }
    stored.extend(fs::read(
        directory
            .path()
            .join(SNAPSHOTS)
            .join(format!("{:020}.bin", 2)),
    )?);
    for needle in [&b"entry 1 of 1"[..], b"entry 3 of 1", b"state through"] {
        assert!(!stored.windows(needle.len()).any(|window| window == needle));
    }

    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.read(1, 3, usize::MAX, u64::MAX)?, entries(1..=3, 1));

    // Another key opens the log, since checksums cover what is stored, but
    // reads none of it.
    let other = LedgerCipher::create(&SealingKey::random()?)?;
    let store = SegmentStore::open(directory.path(), other)?;
    assert_eq!(store.last(), Some(position(3, 1)));
    assert!(store.read(1, 1, usize::MAX, u64::MAX).is_err());
    assert_ne!(store.read_snapshot_part(2, 0)?, plain);
    Ok(())
}
