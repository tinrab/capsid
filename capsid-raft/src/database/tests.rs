use std::{fs, future, result, time::Duration};

use openraft::{
    StorageError,
    testing::{StoreBuilder, Suite},
};
use rusqlite::Connection;
use tokio::time;

use super::{DatabaseStore, compact};
use crate::{
    Error, LogStore, MemberId, Outcome, Timing, TypeConfig,
    error::storage,
    propose,
    testing::{Cluster, EXTRA, MAIN, Result, TIMING, items, wait},
};

#[tokio::test(flavor = "multi_thread")]
async fn test_members_apply_the_same_changesets_and_a_lagging_member_installs_a_copy() -> Result {
    let cluster = Cluster::create(Timing {
        snapshot_entries: 5,
        ..TIMING
    })?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let raft = cluster.raft(leader)?;
    let lagging = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    cluster.isolate(lagging, true);

    let mut expected = items(0..12);
    cluster.insert(leader, &expected).await?;
    let command = cluster.changeset(
        MAIN,
        leader,
        "UPDATE items SET name='renamed' WHERE name='item-0'",
    )?;
    propose(&raft, command).await?;
    expected[0] = "renamed".into();
    let command = cluster.changeset(
        EXTRA,
        leader,
        "INSERT INTO items(name) VALUES('only-extra')",
    )?;
    propose(&raft, command).await?;

    // The leader compacted its log, so the lagging member needs a database copy.
    wait(|| {
        raft.metrics()
            .borrow()
            .purged
            .is_some_and(|purged| purged.index >= 5)
            .then_some(())
    })
    .await?;
    cluster.isolate(lagging, false);
    cluster.converge(&[1, 2, 3], &expected).await?;
    wait(|| {
        (1..=3)
            .all(|id| cluster.names(EXTRA, id) == ["only-extra"])
            .then_some(())
    })
    .await?;
    // Each member keeps only its latest snapshot, as one file.
    let mut files: Vec<_> = fs::read_dir(cluster.root())?
        .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
        .collect::<result::Result<_, _>>()?;
    files.retain(|name| name.contains(".snapshot"));
    files.sort();
    assert_eq!(
        files,
        [
            "log-1.db.snapshot",
            "log-2.db.snapshot",
            "log-3.db.snapshot"
        ]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_quorum_that_needs_a_slow_snapshot_goes_on_without_the_third_member() -> Result {
    let cluster = Cluster::create(Timing {
        snapshot_entries: 5,
        ..TIMING
    })?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let raft = cluster.raft(leader)?;
    let mut followers = (1..=3).filter(|id| *id != leader);
    let lagging = followers.next().ok_or("no follower")?;
    let lost = followers.next().ok_or("no second follower")?;
    cluster.isolate(lagging, true);
    let expected = items(0..12);
    cluster.insert(leader, &expected).await?;
    wait(|| {
        raft.metrics()
            .borrow()
            .purged
            .is_some_and(|purged| purged.index >= 5)
            .then_some(())
    })
    .await?;

    cluster.delay_snapshots(Duration::from_secs(1));
    cluster.stop(lost).await?;
    cluster.isolate(lagging, false);
    cluster.converge(&[leader, lagging], &expected).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_changeset_from_older_state_is_rejected_by_every_member_without_stopping() -> Result
{
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let raft = cluster.raft(leader)?;
    // Both changesets are built from the same state; the second is stale once
    // the first is applied.
    let first = cluster.changeset(MAIN, leader, "INSERT INTO items(id,name) VALUES(1,'first')")?;
    let stale = cluster.changeset(MAIN, leader, "INSERT INTO items(id,name) VALUES(1,'stale')")?;
    assert_eq!(propose(&raft, first).await?, Outcome::Applied);
    assert_eq!(propose(&raft, stale).await?, Outcome::Rejected);
    let command = cluster.changeset(MAIN, leader, "INSERT INTO items(id,name) VALUES(2,'next')")?;
    assert_eq!(propose(&raft, command).await?, Outcome::Applied);
    cluster
        .converge(&[1, 2, 3], &["first".into(), "next".into()])
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_database_behind_the_others_catches_up_without_reapplying_theirs() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1]).await?;
    let raft = cluster.raft(1)?;
    wait(|| raft.metrics().borrow().current_leader).await?;
    let extra = cluster.database(EXTRA, 1);
    let saved = cluster.root().join("extra-saved.db");
    fs::copy(&extra, &saved)?;
    for name in [MAIN, EXTRA] {
        let command = cluster.changeset(name, 1, "INSERT INTO items(name) VALUES('item')")?;
        propose(&raft, command).await?;
    }
    cluster.stop(1).await?;
    // A crash left one database behind the other.
    for suffix in ["-wal", "-shm"] {
        let mut name = extra.clone().into_os_string();
        name.push(suffix);
        let _ = fs::remove_file(name);
    }
    fs::copy(&saved, &extra)?;
    let raft = cluster.start(1).await?;
    wait(|| raft.metrics().borrow().current_leader).await?;
    raft.ensure_linearizable().await?;
    assert_eq!(cluster.names(MAIN, 1), ["item"]);
    assert_eq!(cluster.names(EXTRA, 1), ["item"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_restarted_member_keeps_its_database_and_applied_position() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1]).await?;
    cluster.leader(&[1]).await?;
    cluster.insert(1, &items(0..3)).await?;
    cluster.stop(1).await?;
    cluster.start(1).await?;
    cluster.leader(&[1]).await?;
    cluster.insert(1, &items(3..4)).await?;
    assert_eq!(cluster.names(MAIN, 1), items(0..4));
    Ok(())
}

struct Builder;

type Stores = (tempfile::TempDir, LogStore, DatabaseStore);

impl StoreBuilder<TypeConfig, LogStore, DatabaseStore, tempfile::TempDir> for Builder {
    fn build(&self) -> impl Future<Output = result::Result<Stores, StorageError<MemberId>>> + Send {
        future::ready(temporary_stores())
    }
}

fn temporary_stores() -> result::Result<Stores, StorageError<MemberId>> {
    let root = tempfile::tempdir().map_err(storage)?;
    let log = root.path().join("log.db");
    let store =
        DatabaseStore::open(&[(MAIN, &root.path().join("state.db"))], &log).map_err(storage)?;
    Ok((root, LogStore::open(&log).map_err(storage)?, store))
}

#[test]
fn test_database_storage_passes_the_openraft_conformance_suite() -> Result {
    Suite::test_all(Builder)?;
    Ok(())
}

#[test]
fn test_opening_a_member_removes_the_copies_a_crash_left() -> Result {
    let directory = tempfile::tempdir()?;
    let database = directory.path().join("main.db");
    let copies = ["main.db.snapshot-1", "main.db.snapshot-1-journal"];
    for copy in copies {
        fs::write(directory.path().join(copy), b"copy")?;
    }
    let other = directory.path().join("main.db.snapshots");
    fs::write(&other, b"other")?;
    DatabaseStore::open(&[(MAIN, &database)], &directory.path().join("log.db"))?;
    for copy in copies {
        assert!(!directory.path().join(copy).try_exists()?, "{copy}");
    }
    assert!(other.try_exists()?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_change_waits_while_a_compaction_waits_for_a_reader() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1]).await?;
    cluster.leader(&[1]).await?;
    cluster.insert(1, &items(0..3)).await?;
    let (raft, log) = (cluster.raft(1)?, cluster.database("log", 1));
    let databases = [cluster.database(MAIN, 1)];
    let change = cluster.changeset(MAIN, 1, "INSERT INTO items(name) VALUES('item-3')")?;

    let reader = Connection::open(&databases[0])?;
    reader.execute_batch("BEGIN; SELECT * FROM items;")?;
    let compaction = {
        let (raft, log, databases) = (raft.clone(), log.clone(), databases.clone());
        tokio::spawn(async move { compact(&raft, &log, &databases).await })
    };
    // By then it holds the lock that writes need.
    time::sleep(Duration::from_millis(500)).await;
    assert!(!compaction.is_finished());
    assert_eq!(propose(&raft, change).await?, Outcome::Applied);
    assert!(matches!(compaction.await?, Err(Error::JournalInUse)));

    reader.execute_batch("COMMIT")?;
    compact(&raft, &log, &databases).await?;
    cluster.converge(&[1], &items(0..4)).await
}
