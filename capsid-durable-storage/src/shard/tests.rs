use std::{fs, io::Read as _, path::Path};

use capsid_core::{Category, testing::Result, units::MIB};
use capsid_durable_sqlite::wal::{self, Frames};
use capsid_model::{NodeId, ProjectId};
use capsid_protocol::durable::Page;
use rusqlite::Connection;

use super::*;
use crate::replica::{Reply, Request, Routed, serve};

const PAGE_SIZE: u32 = 4096;

const LIMIT: u64 = 64 * MIB;

const KEY: &str = "room-42";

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

// What a replica whose routes name generation `routed` answers a request at
// `generation`.
fn answer(fixture: &mut Fixture, generation: u64, routed: u64) -> Result<Reply, Error> {
    let owner = NodeId::new();
    let routed = Routed {
        project: ProjectId::DEFAULT,
        generation: routed,
        keeper: Some(owner),
        fencing: Fencing::Shard,
        copying: false,
    };
    let claim = Request::Claim {
        class: fixture.class,
        shard: 3,
        generation,
        object: None,
    };
    serve(&mut fixture.store, routed, owner, &claim, None, LIMIT)
}

// Applies a commit as the owner's worker does, after its own copy.
fn local(store: &mut ShardStore, commit: &Commit, limit: u64) -> Result<Applied, Error> {
    store.claim(commit.generation)?;
    let base = store.version(&object_name(&commit.key))?;
    store.apply(commit, 0, commit.generation, base, limit)
}

// Applies a commit that arrives at its own generation, as an owner sends it.
fn apply(
    store: &ShardStore,
    commit: &Commit,
    base: Option<Version>,
    limit: u64,
) -> Result<Applied, Error> {
    store.apply(commit, 0, commit.generation, base, limit)
}

fn version(generation: u64, sequence: u64) -> Version {
    Version {
        generation,
        claim: 0,
        sequence,
    }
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
        alarm_at: None,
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
    let log = scratch.path().join("object.db-wal");
    let connection = Connection::open(&path)?;
    connection.pragma_update(None, "page_size", PAGE_SIZE)?;
    connection.pragma_update(None, "journal_mode", "wal")?;
    connection.pragma_update(None, "wal_autocheckpoint", 0)?;
    connection.execute_batch("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")?;
    let mut shipped = wal::read(&log, 0, PAGE_SIZE)?;
    let mut sequence = 1;
    local(
        &mut fixture.store,
        &commit(fixture.class, sequence, &shipped),
        LIMIT,
    )?;
    for round in 0..20_i64 {
        connection.execute_batch("BEGIN")?;
        for row in 0..10 {
            connection.execute(
                "INSERT OR REPLACE INTO t VALUES (?1, ?2)",
                (round * 7 + row, "x".repeat(300)),
            )?;
        }
        connection.execute_batch("COMMIT")?;
        shipped = wal::read(&log, shipped.end, PAGE_SIZE)?;
        sequence += 1;
        let applied = local(
            &mut fixture.store,
            &commit(fixture.class, sequence, &shipped),
            LIMIT,
        )?;
        assert_eq!(applied, Applied::Applied);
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
    let reopened = ShardStore::open(&fixture.root, fixture.class, 3)?;
    assert_eq!(reopened.state.generation, 1);
    assert_eq!(bytes(reopened.read(KEY)?)?.1, sequence);
    assert!(reopened.read("other")?.is_none());
    Ok(())
}

#[test]
fn test_an_older_generation_is_refused_after_a_newer_one() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    local(&mut fixture.store, &filled(class, 1, 2, 1), LIMIT)?;
    assert!(matches!(answer(&mut fixture, 2, 2)?, Reply::Claimed { .. }));

    let refused = Reply::Refused { generation: 2 };
    assert_eq!(answer(&mut fixture, 1, 2)?, refused);
    // A generation the routes don't name yet waits for them.
    assert_eq!(answer(&mut fixture, 3, 2)?, Reply::Stale { generation: 2 });
    let error = apply(
        &fixture.store,
        &filled(class, 2, 2, 2),
        Some(version(1, 1)),
        LIMIT,
    )
    .err()
    .ok_or("an old generation was applied")?;
    assert_eq!(error.category(), Category::Conflict);

    // The accepted generation lasts across a reopen, though routes lag.
    fixture.store = ShardStore::open(&fixture.root, class, 3)?;
    assert_eq!(fixture.store.accepted(), 2);
    assert_eq!(answer(&mut fixture, 1, 1)?, refused);
    assert!(fixture.store.claim(1).is_err());

    let mut newer = filled(class, 2, 2, 2);
    newer.generation = 2;
    assert_eq!(
        apply(&fixture.store, &newer, Some(version(1, 1)), LIMIT)?,
        Applied::Applied
    );
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 8192], 2));
    assert_eq!(
        fixture.store.version(&object_name(KEY))?,
        Some(version(2, 2))
    );
    Ok(())
}

#[test]
fn test_a_commit_applies_once_and_only_over_its_base() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    local(&mut fixture.store, &filled(class, 1, 2, 1), LIMIT)?;
    local(&mut fixture.store, &filled(class, 2, 3, 2), LIMIT)?;

    // The same commit again, or an older one of the same generation, is
    // already there.
    let again = apply(
        &fixture.store,
        &filled(class, 2, 1, 9),
        Some(version(1, 1)),
        LIMIT,
    )?;
    assert_eq!(again, Applied::Applied);
    assert_eq!(
        apply(&fixture.store, &filled(class, 1, 1, 9), None, LIMIT)?,
        Applied::Applied
    );
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 3 * 4096], 2));

    // A commit over another version, such as one this replica missed, is
    // behind and changes nothing.
    assert_eq!(
        apply(
            &fixture.store,
            &filled(class, 4, 1, 4),
            Some(version(1, 3)),
            LIMIT
        )?,
        Applied::Behind
    );
    fixture.store.claim(2)?;
    let mut diverged = filled(class, 3, 1, 5);
    diverged.generation = 2;
    assert_eq!(
        apply(&fixture.store, &diverged, Some(version(0, 2)), LIMIT)?,
        Applied::Behind
    );
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 3 * 4096], 2));

    // A sequence that doesn't follow its base is a mistake of the sender.
    assert!(apply(&fixture.store, &diverged, Some(version(1, 1)), LIMIT).is_err());
    Ok(())
}

#[test]
fn test_a_database_past_the_storage_limit_is_refused() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    local(&mut fixture.store, &filled(class, 1, 2, 1), 2 * 4096)?;
    let error = local(&mut fixture.store, &filled(class, 2, 3, 2), 2 * 4096)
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
    local(&mut fixture.store, &filled(class, 1, 2, 1), LIMIT)?;

    // A crash after step 1: the commit is kept, half of its pages written.
    let name = object_name(KEY);
    let directory = fixture.root.durable_shard(class, 3);
    let second = filled(class, 2, 3, 2);
    fs::write(directory.object_pending(&name), encode_pending(0, &second)?)?;
    let file = OpenOptions::new()
        .write(true)
        .open(directory.object(&name))?;
    file.write_all_at(&[2; 4096], 0)?;

    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 3 * 4096], 2));
    assert!(!directory.object_pending(&name).exists());

    // A kept commit that was already recorded is dropped.
    fs::write(directory.object_pending(&name), encode_pending(0, &second)?)?;
    local(&mut fixture.store, &filled(class, 3, 1, 3), LIMIT)?;
    assert!(!directory.object_pending(&name).exists());
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![3; 4096], 3));
    Ok(())
}

#[test]
fn test_whole_copies_replace_only_older_versions() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    let name = object_name(KEY);
    local(&mut fixture.store, &filled(class, 1, 2, 1), LIMIT)?;
    local(&mut fixture.store, &filled(class, 2, 2, 2), LIMIT)?;
    let exported = fixture.store.export(&name)?.ok_or("nothing to export")?;
    assert_eq!(exported.version, version(1, 2));
    assert_eq!(exported.data, vec![2; 8192]);
    assert_eq!(
        fixture.store.inventory()?,
        BTreeMap::from([(name.clone(), version(1, 2))])
    );

    // A copy of a generation the shard hasn't accepted is refused.
    let mut copy = ObjectFile {
        version: version(2, 1),
        page_size: PAGE_SIZE,
        key: KEY.to_owned(),
        alarm_at: None,
        data: vec![7; 4096],
    };
    assert!(
        fixture
            .store
            .install(&name, &copy, LIMIT, Fencing::Shard)
            .is_err()
    );

    // A newer generation's copy replaces a longer history of an older one.
    fixture.store.claim(2)?;
    fixture.store.install(&name, &copy, LIMIT, Fencing::Shard)?;
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![7; 4096], 1));

    // An older or equal copy changes nothing.
    copy.data = vec![8; 4096];
    fixture.store.install(&name, &copy, LIMIT, Fencing::Shard)?;
    fixture
        .store
        .install(&name, &exported, LIMIT, Fencing::Shard)?;
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![7; 4096], 1));

    // A commit then follows the copy.
    let mut next = filled(class, 2, 2, 9);
    next.generation = 2;
    assert_eq!(
        apply(&fixture.store, &next, Some(version(2, 1)), LIMIT)?,
        Applied::Applied
    );

    // A name is a key's hash, and a copy is whole pages.
    assert!(
        fixture
            .store
            .install("../x", &copy, LIMIT, Fencing::Shard)
            .is_err()
    );
    copy.data.pop();
    assert!(
        fixture
            .store
            .install(&object_name("other"), &copy, LIMIT, Fencing::Shard)
            .is_err()
    );
    assert_eq!(fixture.store.inventory()?.len(), 1);
    Ok(())
}

#[test]
fn test_shards_the_worker_does_not_keep_are_removed_with_empty_classes() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    local(&mut fixture.store, &filled(class, 1, 2, 1), LIMIT)?;
    let mut other = ShardStore::open(&fixture.root, class, 5)?;
    let mut fifth = filled(class, 1, 1, 5);
    fifth.shard = 5;
    local(&mut other, &fifth, LIMIT)?;

    remove_others(&fixture.root, |_, shard| shard == 3)?;
    assert!(fixture.root.durable_shard(class, 3).exists());
    assert!(!fixture.root.durable_shard(class, 5).exists());
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![1; 8192], 1));

    remove_others(&fixture.root, |_, _| false)?;
    assert!(!fixture.root.durable_class(class).exists());
    Ok(())
}

#[test]
fn test_the_alarm_index_follows_commits_and_copies() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    let alarms = |store: &ShardStore| -> Result<Vec<(String, u64)>> {
        Ok(store
            .alarms()?
            .into_iter()
            .map(|alarm| (alarm.key, alarm.due_at.as_ms()))
            .collect())
    };
    assert_eq!(alarms(&fixture.store)?, Vec::new());

    let mut first = filled(class, 1, 1, 1);
    first.alarm_at = Some(UnixMillis::from_ms(5_000));
    local(&mut fixture.store, &first, LIMIT)?;
    assert_eq!(alarms(&fixture.store)?, vec![(KEY.to_owned(), 5_000)]);

    // A commit that leaves the alarm as it was doesn't touch the index; one
    // that moves it does.
    let mut second = filled(class, 2, 1, 2);
    second.alarm_at = Some(UnixMillis::from_ms(5_000));
    local(&mut fixture.store, &second, LIMIT)?;
    let mut third = filled(class, 3, 1, 3);
    third.alarm_at = Some(UnixMillis::from_ms(9_000));
    local(&mut fixture.store, &third, LIMIT)?;
    assert_eq!(alarms(&fixture.store)?, vec![(KEY.to_owned(), 9_000)]);

    // A second object has its own entry, and a commit that clears an alarm
    // removes it.
    let mut other = filled(class, 1, 1, 4);
    other.key = "other".to_owned();
    other.alarm_at = Some(UnixMillis::from_ms(7_000));
    local(&mut fixture.store, &other, LIMIT)?;
    assert_eq!(alarms(&fixture.store)?.len(), 2);
    let mut cleared = filled(class, 4, 1, 5);
    cleared.alarm_at = None;
    local(&mut fixture.store, &cleared, LIMIT)?;
    assert_eq!(alarms(&fixture.store)?, vec![("other".to_owned(), 7_000)]);

    // A whole copy brings its alarm, and its record keeps the key.
    let exported = fixture
        .store
        .export(&object_name("other"))?
        .ok_or("nothing to export")?;
    assert_eq!(exported.key, "other");
    assert_eq!(exported.alarm_at, Some(UnixMillis::from_ms(7_000)));
    let mut copy = exported.clone();
    copy.version = version(2, 1);
    copy.alarm_at = Some(UnixMillis::from_ms(8_000));
    fixture.store.claim(2)?;
    fixture
        .store
        .install(&object_name("other"), &copy, LIMIT, Fencing::Shard)?;
    assert_eq!(alarms(&fixture.store)?, vec![("other".to_owned(), 8_000)]);

    // A copy whose key is not the object's is refused.
    copy.version = version(2, 2);
    copy.key = "third".to_owned();
    assert!(
        fixture
            .store
            .install(&object_name("other"), &copy, LIMIT, Fencing::Shard)
            .is_err()
    );

    // A commit whose record a crash left unwritten is applied again on the
    // next read, alarm and all.
    let mut fourth = filled(class, 5, 1, 6);
    fourth.generation = 2;
    fourth.alarm_at = Some(UnixMillis::from_ms(11_000));
    let name = object_name(KEY);
    let directory = fixture.root.durable_shard(class, 3);
    fs::write(directory.object_pending(&name), encode_pending(0, &fourth)?)?;
    assert_eq!(fixture.store.version(&name)?, Some(version(2, 5)));
    let mut expected = vec![(KEY.to_owned(), 11_000), ("other".to_owned(), 8_000)];
    let mut found = alarms(&fixture.store)?;
    expected.sort();
    found.sort();
    assert_eq!(found, expected);
    Ok(())
}

#[test]
fn test_a_fence_that_could_not_be_stored_is_not_taken() -> Result {
    let mut fixture = fixture()?;
    local(&mut fixture.store, &filled(fixture.class, 1, 1, 1), LIMIT)?;

    // A directory in the place of the state's file fails the write.
    let state = fixture.root.durable_shard(fixture.class, 3).state();
    fs::remove_file(&state)?;
    fs::create_dir(&state)?;
    let name = object_name(KEY);
    let writer = Writer {
        generation: 5,
        claim: 2,
    };
    assert!(answer(&mut fixture, 2, 2).is_err());
    assert!(fixture.store.fence_key(&name, writer).is_err());
    assert_eq!(fixture.store.accepted(), 1);
    assert!(fixture.store.state.keys.is_empty());

    fs::remove_dir(&state)?;
    assert!(matches!(answer(&mut fixture, 2, 2)?, Reply::Claimed { .. }));
    assert_eq!(fixture.store.fence_key(&name, writer)?, None);
    let mut reopened = ShardStore::open(&fixture.root, fixture.class, 3)?;
    assert_eq!(reopened.accepted(), 2);
    let older = Writer { claim: 1, ..writer };
    assert_eq!(reopened.fence_key(&name, older)?, Some(writer));
    Ok(())
}

#[test]
fn test_a_commit_of_a_newer_claim_is_not_taken_for_the_one_in_its_place() -> Result {
    let mut fixture = fixture()?;
    let class = fixture.class;
    fixture.store.claim(1)?;
    let first = filled(class, 1, 1, 1);
    assert_eq!(
        fixture.store.apply(&first, 7, 1, None, LIMIT)?,
        Applied::Applied
    );
    let second = filled(class, 1, 1, 2);
    assert_eq!(
        fixture.store.apply(&second, 8, 1, None, LIMIT)?,
        Applied::Behind
    );

    // Its whole copy then replaces the other.
    let name = object_name(KEY);
    let mut copy = fixture.store.export(&name)?.ok_or("nothing to export")?;
    assert_eq!(copy.version, Version::of(&first, 7));
    copy.version = Version::of(&second, 8);
    copy.data = vec![2; 4096];
    fixture.store.install(&name, &copy, LIMIT, Fencing::Key)?;
    assert_eq!(bytes(fixture.store.read(KEY)?)?, (vec![2; 4096], 1));
    Ok(())
}
