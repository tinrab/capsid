use std::{fs, ops::RangeInclusive};

use capsid_core::testing::Result;
use capsid_host::secret::SealingKey;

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

fn position(index: u64, generation: u64) -> Position {
    Position { index, generation }
}

fn open(directory: &Path, generation: u64) -> Result<SegmentStore> {
    let mut store = SegmentStore::open(directory, fixed_cipher()?)?;
    store.accept(generation)?;
    Ok(store)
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
        store.append(1, None, &entries(1..=3, 1), 0, 0)?,
        Appended::Through(3)
    );
    assert_eq!(
        store.append(1, Some(position(3, 1)), &entries(4..=5, 1), 4, 0)?,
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
    store.append(1, None, &entries(1..=3, 1), 0, 0)?;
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

    // A flipped byte inside the last record is damage too.
    let mut damaged = whole.clone();
    if let Some(byte) = damaged.last_mut() {
        *byte ^= 0xff;
    }
    fs::write(&chunk, &damaged)?;
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.last(), Some(position(2, 1)));
    Ok(())
}

#[test]
fn test_an_append_of_a_newer_generation_drops_a_divergent_suffix() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=4, 1), 2, 0)?;

    // Generation 2's log holds 1 and 2 of generation 1, then its own 3.
    store.accept(2)?;
    assert_eq!(
        store.append(2, Some(position(2, 1)), &entries(3..=3, 2), 2, 0)?,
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
fn test_an_empty_aligning_append_only_drops_a_stale_suffix() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=3, 1), 1, 0)?;
    store.accept(3)?;
    assert_eq!(
        store.append(3, Some(position(1, 1)), &[], 1, 0)?,
        Appended::Through(1)
    );
    assert_eq!(indexes(&store)?, vec![(1, 1)]);
    assert_eq!(store.state().log_generation, 3);
    Ok(())
}

#[test]
fn test_a_cut_interrupted_by_a_crash_is_finished_on_open() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=4, 1), 0, 0)?;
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
    store.append(1, None, &entries(1..=1, 1), 0, 0)?;
    let batch = |fill: u8| -> Vec<Entry> {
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
    assert!(store.append(1, first, &batch(1), 0, 0).is_err());
    assert_eq!(store.last(), first);
    assert!(store.append(1, first, &batch(2), 0, 0).is_err());
    assert_eq!(store.last(), first);

    fs::remove_dir(&blocked)?;
    assert_eq!(
        store.append(1, first, &batch(3), 0, 0)?,
        Appended::Through(5)
    );
    assert_eq!(store.read(2, 5, usize::MAX, u64::MAX)?, batch(3));
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.read(2, 5, usize::MAX, u64::MAX)?, batch(3));
    Ok(())
}

#[test]
fn test_a_snapshot_past_the_log_interrupted_by_a_crash_drops_the_old_entries() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=2, 1), 0, 0)?;
    // The new base and the mark are saved, the old entries aren't cut.
    store.save(State {
        base: Some(position(10, 1)),
        committed: 10,
        truncate_after: Some(0),
        ..store.state.clone()
    })?;
    drop(store);

    let mut store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.last(), Some(position(10, 1)));
    assert_eq!(
        store.append(1, Some(position(10, 1)), &entries(11..=11, 1), 11, 0)?,
        Appended::Through(11)
    );
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(indexes(&store)?, vec![(11, 1)]);
    Ok(())
}

// A sequencer that doesn't know how far a replica's snapshot reaches sends
// entries from below its trim point.
#[test]
fn test_a_newer_generation_repeats_entries_below_the_trim_point() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=5, 1), 0, 0)?;
    put_snapshot(&mut store, 1, 3)?;
    assert_eq!(store.state().committed, 3);
    assert_eq!(store.trim(3)?, 4);

    store.accept(2)?;
    assert_eq!(
        store.append(2, Some(position(1, 1)), &entries(2..=5, 1), 3, 5)?,
        Appended::Through(5)
    );
    assert_eq!(store.state().log_generation, 2);
    assert_eq!(indexes(&store)?, vec![(4, 1), (5, 1)]);
    Ok(())
}

#[test]
fn test_an_append_without_the_entry_before_it_diverges() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=2, 1), 0, 0)?;

    // A gap at the replica's own log generation.
    assert_eq!(
        store.append(1, Some(position(4, 1)), &entries(5..=5, 1), 0, 0)?,
        Appended::Diverged
    );

    // Another generation's entry before the append.
    store.accept(2)?;
    assert_eq!(
        store.append(2, Some(position(2, 2)), &entries(3..=3, 2), 0, 0)?,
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
    assert!(store.append(1, None, &entries(1..=1, 1), 0, 0).is_err());
    Ok(())
}

#[test]
fn test_entries_already_held_are_skipped() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=3, 1), 0, 0)?;
    assert_eq!(
        store.append(1, Some(position(1, 1)), &entries(2..=5, 1), 0, 0)?,
        Appended::Through(5)
    );
    assert_eq!(indexes(&store)?.len(), 5);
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
    store.finish_snapshot(&meta, keep)?;
    Ok(meta)
}

#[test]
fn test_kept_snapshots_hold_back_the_trim_and_the_oldest_goes_first() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=9, 1), 9, 0)?;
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

    // A snapshot past the log is kept alone.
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
    store.finish_snapshot(&far, 2)?;
    let kept: Vec<u64> = store.snapshots().iter().map(|meta| meta.index).collect();
    assert_eq!(kept, [20]);
    assert!(!store.snapshot_path(6).exists());
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.snapshots().len(), 1);
    Ok(())
}

#[test]
fn test_a_trim_stops_at_the_snapshot_and_keeps_later_entries() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=6, 1), 6, 0)?;
    assert_eq!(store.trim(4)?, 1, "no snapshot, nothing trimmed");

    put_snapshot(&mut store, 1, 3)?;
    assert_eq!(store.trim(5)?, 4);
    assert_eq!(store.first(), 4);
    assert_eq!(
        store
            .read(1, u64::MAX, usize::MAX, u64::MAX)?
            .first()
            .map(|entry| entry.index),
        Some(4)
    );

    // An append after a trim still follows the last entry.
    assert_eq!(
        store.append(1, Some(position(6, 1)), &entries(7..=7, 1), 7, 0)?,
        Appended::Through(7)
    );
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.first(), 4);
    assert_eq!(store.last(), Some(position(7, 1)));
    assert_eq!(store.snapshot().map(|snapshot| snapshot.index), Some(3));
    Ok(())
}

#[test]
fn test_a_replica_behind_a_snapshot_starts_its_log_after_it() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=2, 1), 2, 0)?;

    // Generation 2 sends a snapshot at 10, past this replica's log.
    store.accept(2)?;
    let data = b"state through 10".to_vec();
    let meta = SnapshotMeta {
        index: 10,
        generation: 1,
        size_bytes: len_u64(data.len()),
        digest: ContentDigest::of(&data),
        meta: serde_json::Value::Null,
    };
    store.write_snapshot_part(0, &data[..5])?;
    store.write_snapshot_part(5, &data[5..])?;
    store.finish_snapshot(&meta, 1)?;
    assert_eq!(store.first(), 11);
    assert_eq!(store.last(), Some(position(10, 1)));
    // It takes generation 2 as its log generation with the next append.
    assert_eq!(store.state().log_generation, 1);
    assert_eq!(
        store.append(2, Some(position(10, 1)), &entries(11..=11, 2), 11, 10)?,
        Appended::Through(11)
    );
    assert_eq!(store.state().log_generation, 2);
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(indexes(&store)?, vec![(11, 2)]);
    Ok(())
}

#[test]
fn test_a_snapshot_with_the_wrong_digest_is_refused() -> Result {
    let directory = tempfile::tempdir()?;
    let store = open(directory.path(), 1)?;
    let mut store = store;
    let meta = SnapshotMeta {
        index: 1,
        generation: 1,
        size_bytes: 3,
        digest: ContentDigest::of(b"abc"),
        meta: serde_json::Value::Null,
    };
    store.write_snapshot_part(0, b"abd")?;
    assert!(store.finish_snapshot(&meta, 1).is_err());
    assert!(store.snapshot().is_none());
    Ok(())
}

#[test]
fn test_records_roll_over_into_new_chunks_and_trim_drops_whole_ones() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    let big = |index| Entry {
        index,
        generation: 1,
        data: vec![u8::try_from(index % 251).unwrap_or_default(); bytes_usize(3 * MIB)],
    };
    for index in 1..=8 {
        let prev = (index > 1).then(|| Position {
            index: index - 1,
            generation: 1,
        });
        store.append(1, prev, &[big(index)], index, 0)?;
    }
    let chunks = store.chunks()?;
    assert!(chunks.len() >= 3, "{chunks:?}");

    put_snapshot(&mut store, 1, 6)?;
    store.trim(6)?;
    assert!(store.chunks()?.len() < chunks.len());
    drop(store);
    let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
    assert_eq!(store.first(), 7);
    assert_eq!(store.last(), Some(position(8, 1)));
    assert_eq!(
        store.read(7, 8, usize::MAX, u64::MAX)?,
        vec![big(7), big(8)]
    );
    assert!(store.directory.exists());
    Ok(())
}

#[test]
fn test_a_partial_copy_keeps_the_old_log_generation_until_it_reaches_the_end() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=4, 1), 1, 0)?;

    // Generation 3 adopted a log of generation 2 that ends at 6; the first
    // part of the copy reaches 3.
    store.accept(3)?;
    assert_eq!(
        store.append(3, Some(position(1, 1)), &entries(2..=3, 2), 1, 6)?,
        Appended::Through(3)
    );
    assert_eq!(store.state().log_generation, 1);
    assert_eq!(indexes(&store)?, vec![(1, 1), (2, 2), (3, 2)]);

    assert_eq!(
        store.append(3, Some(position(3, 2)), &entries(4..=6, 2), 1, 6)?,
        Appended::Through(6)
    );
    assert_eq!(store.state().log_generation, 3);
    Ok(())
}

#[test]
fn test_entries_and_snapshots_are_stored_encrypted_and_read_plain() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store = open(directory.path(), 1)?;
    store.append(1, None, &entries(1..=3, 1), 3, 0)?;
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
