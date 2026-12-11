use std::{collections::BTreeMap, fs, io::Read as _, mem, path::Path};

use capsid_core::{Category, testing::Result};
use capsid_protocol::durable::Page;
use rusqlite::Connection;

use super::*;

const PAGE_SIZE: u32 = 4096;

const LIMIT: u64 = 64 * 1024 * 1024;

const KEY: &str = "room-42";

// The pages of the transactions committed in a SQLite write-ahead log after
// offset `from`, as a script host reads them
// (https://sqlite.org/fileformat.html, "The WAL File Format").
struct Frames {
    pages: Vec<Page>,

    size_pages: u32,

    end: u64,
}

fn word(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

fn frames(wal: &Path, from: u64) -> Result<Frames> {
    let log = fs::read(wal)?;
    let salts = &log[16..24];
    let page = usize::try_from(PAGE_SIZE)?;
    let frame = 24 + page;
    let mut at = usize::try_from(from.max(32))?;
    let (mut committed, mut open) = (BTreeMap::new(), Vec::new());
    let mut result = Frames {
        pages: Vec::new(),
        size_pages: 0,
        end: from,
    };
    while at + frame <= log.len() {
        let header = &log[at..at + 24];
        if &header[8..16] != salts {
            break;
        }

        open.push((word(header, 0), log[at + 24..at + frame].to_vec()));
        at += frame;
        let size = word(header, 4);
        if size != 0 {
            committed.extend(mem::take(&mut open));
            result.size_pages = size;
            result.end = u64::try_from(at)?;
        }
    }

    result.pages = committed
        .into_iter()
        .filter(|(number, _)| *number <= result.size_pages)
        .map(|(number, data)| Page { number, data })
        .collect();
    Ok(result)
}

struct Fixture {
    _directory: tempfile::TempDir,

    root: StateRoot,

    class: DurableClassId,

    store: ShardStore,
}

fn fixture() -> Result<Fixture> {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path().join("state"));
    fs::create_dir(&*root)?;
    let class = DurableClassId::new();
    let store = ShardStore::open(&root, class, 3)?;
    Ok(Fixture {
        _directory: directory,
        root,
        class,
        store,
    })
}

fn commit(class: DurableClassId, sequence: u64, frames: &Frames) -> Commit {
    Commit {
        class,
        shard: 3,
        generation: 1,
        key: KEY.to_owned(),
        sequence,
        page_size: PAGE_SIZE,
        size_pages: frames.size_pages,
        pages: frames.pages.clone(),
    }
}

// A commit of `size_pages` pages that each hold `fill`.
fn filled(class: DurableClassId, sequence: u64, size_pages: u32, fill: u8) -> Commit {
    let frames = Frames {
        pages: (1..=size_pages)
            .map(|number| Page {
                number,
                data: vec![fill; 4096],
            })
            .collect(),
        size_pages,
        end: 0,
    };
    commit(class, sequence, &frames)
}

fn bytes(stored: Option<Stored>) -> Result<(Vec<u8>, u64)> {
    let mut stored = stored.ok_or("no stored database")?;
    let mut data = Vec::new();
    stored.file.read_to_end(&mut data)?;
    assert_eq!(u64::try_from(data.len())?, stored.length);
    Ok((data, stored.sequence))
}

fn rows(path: &Path) -> Result<Vec<(i64, String)>> {
    let connection = Connection::open(path)?;
    let check: String = connection.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
    assert_eq!(check, "ok");
    let mut statement = connection.prepare("SELECT k, v FROM t ORDER BY k")?;
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

#[test]
fn test_the_pages_of_each_commit_rebuild_the_database_in_the_shard() -> Result {
    let mut fixture = fixture()?;
    let scratch = tempfile::tempdir()?;
    let path = scratch.path().join("object.db");
    let wal = scratch.path().join("object.db-wal");
    let connection = Connection::open(&path)?;
    connection.pragma_update(None, "page_size", PAGE_SIZE)?;
    connection.pragma_update(None, "journal_mode", "wal")?;
    connection.pragma_update(None, "wal_autocheckpoint", 0)?;
    connection.execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")?;
    let mut shipped = frames(&wal, 0)?;
    let mut sequence = 1;
    fixture
        .store
        .commit(&commit(fixture.class, sequence, &shipped), 1, LIMIT)?;
    for round in 0..20_i64 {
        connection.execute_batch("BEGIN")?;
        for row in 0..10 {
            connection.execute(
                "INSERT OR REPLACE INTO t VALUES (?1, ?2)",
                (round * 7 + row, "x".repeat(300)),
            )?;
        }
        connection.execute_batch("COMMIT")?;
        shipped = frames(&wal, shipped.end)?;
        sequence += 1;
        let acknowledged =
            fixture
                .store
                .commit(&commit(fixture.class, sequence, &shipped), 1, LIMIT)?;
        assert_eq!(acknowledged.sequence, sequence);
        if round == 10 {
            connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
            shipped.end = 0;
        }
    }

    let (data, stored) = bytes(fixture.store.read(KEY)?)?;
    assert_eq!(stored, sequence);
    let copy = scratch.path().join("copy.db");
    fs::write(&copy, data)?;
    assert_eq!(rows(&copy)?, rows(&path)?);

    // A store opened again keeps the generation and the objects.
    let mut reopened = ShardStore::open(&fixture.root, fixture.class, 3)?;
    assert_eq!(reopened.generation(), 1);
    assert_eq!(bytes(reopened.read(KEY)?)?.1, sequence);
    assert!(reopened.read("other")?.is_none());
    Ok(())
}

#[test]
fn test_an_older_generation_is_refused_after_a_newer_one() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    fixture.store.commit(&filled(class, 1, 2, 1), 1, LIMIT)?;
    fixture.store.claim(2, 2)?;

    let error = fixture
        .store
        .commit(&filled(class, 2, 2, 2), 1, LIMIT)
        .err()
        .ok_or("an old generation was accepted")?;
    assert_eq!(error.category(), Category::Conflict);

    // The accepted generation lasts across a reopen.
    let mut reopened = ShardStore::open(&fixture.root, class, 3)?;
    assert_eq!(reopened.generation(), 2);
    assert!(reopened.claim(1, 1).is_err());

    // A commit must carry the routes' generation.
    assert!(reopened.commit(&filled(class, 2, 2, 2), 3, LIMIT).is_err());

    let mut newer = filled(class, 2, 2, 2);
    newer.generation = 2;
    assert_eq!(reopened.commit(&newer, 2, LIMIT)?.sequence, 2);
    assert_eq!(bytes(reopened.read(KEY)?)?, (vec![2; 8192], 2));
    Ok(())
}

#[test]
fn test_an_applied_sequence_is_acknowledged_again_without_a_write() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    fixture.store.commit(&filled(class, 1, 2, 1), 1, LIMIT)?;
    fixture.store.commit(&filled(class, 2, 3, 2), 1, LIMIT)?;

    let again = fixture.store.commit(&filled(class, 2, 1, 9), 1, LIMIT)?;
    assert_eq!(again.sequence, 2);
    assert_eq!(
        fixture
            .store
            .commit(&filled(class, 1, 1, 9), 1, LIMIT)?
            .sequence,
        1
    );
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 3 * 4096], 2));
    Ok(())
}

#[test]
fn test_a_sequence_that_skips_ahead_is_refused() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    let error = fixture
        .store
        .commit(&filled(class, 2, 1, 1), 1, LIMIT)
        .err()
        .ok_or("a first commit after a gap was accepted")?;
    assert_eq!(error.category(), Category::Conflict);

    fixture.store.commit(&filled(class, 1, 1, 1), 1, LIMIT)?;
    assert!(
        fixture
            .store
            .commit(&filled(class, 3, 1, 3), 1, LIMIT)
            .is_err()
    );
    assert_eq!(bytes(fixture.store.read(KEY)?)?.1, 1);
    Ok(())
}

#[test]
fn test_a_database_past_the_storage_limit_is_refused() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    fixture.store.commit(&filled(class, 1, 2, 1), 1, 2 * 4096)?;
    let error = fixture
        .store
        .commit(&filled(class, 2, 3, 2), 1, 2 * 4096)
        .err()
        .ok_or("a database past the limit was accepted")?;
    assert_eq!(error.category(), Category::StorageFull);
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![1; 8192], 1));
    Ok(())
}

#[test]
fn test_a_commit_interrupted_after_it_was_kept_is_finished_on_the_next_use() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    fixture.store.commit(&filled(class, 1, 2, 1), 1, LIMIT)?;

    // A crash after step 1: the commit is kept, half of its pages written.
    let name = object_name(KEY);
    let directory = fixture.root.durable_shard(class, 3);
    let second = filled(class, 2, 3, 2);
    fs::write(directory.object_pending(&name), second.encode()?)?;
    let file = OpenOptions::new()
        .write(true)
        .open(directory.object(&name))?;
    file.write_all_at(&[2; 4096], 0)?;

    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 3 * 4096], 2));
    assert!(!directory.object_pending(&name).exists());

    // A kept commit that was already recorded is dropped.
    fs::write(directory.object_pending(&name), second.encode()?)?;
    assert_eq!(
        fixture
            .store
            .commit(&filled(class, 3, 1, 3), 1, LIMIT)?
            .sequence,
        3
    );
    assert!(!directory.object_pending(&name).exists());
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![3; 4096], 3));
    Ok(())
}

#[test]
fn test_removed_objects_shards_and_classes_leave_nothing() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    fixture.store.commit(&filled(class, 1, 2, 1), 1, LIMIT)?;
    fixture.store.remove_object(KEY)?;
    assert!(fixture.store.read(KEY)?.is_none());

    // A removed object starts again from its first commit.
    fixture.store.commit(&filled(class, 1, 1, 4), 1, LIMIT)?;
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![4; 4096], 1));

    fixture.store.remove_shard()?;
    assert!(!fixture.root.durable_shard(class, 3).exists());
    assert!(fixture.root.durable_class(class).exists());
    remove_class(&fixture.root, class)?;
    assert!(!fixture.root.durable_class(class).exists());
    remove_class(&fixture.root, class)?;
    Ok(())
}
