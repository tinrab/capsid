use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{Connection, session::Session};

use crate::{
    BasicNode, NodeId, REJECTED, Raft, Request, Response, Timing, Transport, changeset_command,
    initialize, propose, serve, start_database,
};

type Result = std::result::Result<(), Box<dyn std::error::Error>>;
type Members = Arc<Mutex<(BTreeMap<NodeId, Raft>, BTreeSet<NodeId>)>>;

#[derive(Clone)]
struct Router {
    from: NodeId,
    members: Members,
}

impl Transport for Router {
    async fn call(
        &self,
        target: NodeId,
        _node: &BasicNode,
        request: Request,
    ) -> io::Result<Response> {
        let raft = {
            let members = self
                .members
                .lock()
                .map_err(|_| io::Error::other("poisoned"))?;
            if members.1.contains(&self.from) || members.1.contains(&target) {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "partitioned"));
            }
            members
                .0
                .get(&target)
                .cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "member is down"))?
        };
        let request: Request = serde_json::from_slice(&serde_json::to_vec(&request)?)?;
        Ok(serde_json::from_slice(&serde_json::to_vec(
            &serve(&raft, request).await,
        )?)?)
    }
}

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, name TEXT NOT NULL)";

fn database(root: &Path, id: NodeId) -> PathBuf {
    root.join(format!("state-{id}.db"))
}

fn extra(root: &Path, id: NodeId) -> PathBuf {
    root.join(format!("extra-{id}.db"))
}

/// Run `statement` against the member's current state, capture its changeset,
/// and roll back, as a controller does before proposing.
fn changeset(
    path: &Path,
    statement: &str,
) -> std::result::Result<String, Box<dyn std::error::Error>> {
    changeset_for("main", path, statement)
}

fn changeset_for(
    name: &str,
    path: &Path,
    statement: &str,
) -> std::result::Result<String, Box<dyn std::error::Error>> {
    let connection = Connection::open(path)?;
    let mut session = Session::new(&connection)?;
    session.attach(Some("items"))?;
    connection.execute_batch("BEGIN")?;
    connection.execute_batch(statement)?;
    let mut bytes = Vec::new();
    session.changeset_strm(&mut bytes)?;
    drop(session);
    connection.execute_batch("ROLLBACK")?;
    Ok(changeset_command(name, &bytes))
}

fn names(path: &Path) -> Vec<String> {
    Connection::open(path)
        .and_then(|connection| {
            let mut statement = connection.prepare("SELECT name FROM items ORDER BY id")?;
            statement
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()
        })
        .unwrap_or_default()
}

async fn wait<T>(
    mut probe: impl FnMut() -> Option<T>,
) -> std::result::Result<T, Box<dyn std::error::Error>> {
    for _ in 0..200 {
        if let Some(value) = probe() {
            return Ok(value);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("condition was not reached within 10 seconds".into())
}

const TIMING: Timing = Timing {
    heartbeat_millis: 50,
    election_millis: 300,
    snapshot_entries: 5,
};

async fn member(
    root: &Path,
    members: &Members,
    id: NodeId,
) -> std::result::Result<Raft, Box<dyn std::error::Error>> {
    // Schema is part of each member's initial state, as controller migrations are.
    Connection::open(database(root, id))?.execute_batch(SCHEMA)?;
    Connection::open(extra(root, id))?.execute_batch(SCHEMA)?;
    let router = Router {
        from: id,
        members: Arc::clone(members),
    };
    let (raft, _) = start_database(
        id,
        &root.join(format!("log-{id}.db")),
        &[("main", &database(root, id)), ("extra", &extra(root, id))],
        router,
        TIMING,
    )
    .await?;
    members
        .lock()
        .map_err(|_| "poisoned")?
        .0
        .insert(id, raft.clone());
    Ok(raft)
}

#[tokio::test(flavor = "multi_thread")]
async fn members_apply_the_same_changesets_and_a_lagging_member_installs_a_copy() -> Result {
    let root = tempfile::tempdir()?;
    let members: Members = Arc::default();
    for id in 1..=3 {
        member(root.path(), &members, id).await?;
    }
    let first = members.lock().map_err(|_| "poisoned")?.0[&1].clone();
    initialize(
        &first,
        (1..=3)
            .map(|id| (id, BasicNode::new(format!("member-{id}"))))
            .collect(),
    )
    .await?;
    let leader = wait(|| first.metrics().borrow().current_leader).await?;
    let raft = members.lock().map_err(|_| "poisoned")?.0[&leader].clone();
    let lagging = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    members.lock().map_err(|_| "poisoned")?.1.insert(lagging);

    let mut expected = Vec::new();
    for index in 0..12 {
        let name = format!("item-{index}");
        let command = changeset(
            &database(root.path(), leader),
            &format!("INSERT INTO items(name) VALUES('{name}')"),
        )?;
        propose(&raft, command).await?;
        expected.push(name);
    }
    let command = changeset(
        &database(root.path(), leader),
        "UPDATE items SET name='renamed' WHERE name='item-0'",
    )?;
    propose(&raft, command).await?;
    expected[0] = "renamed".into();
    let command = changeset_for(
        "extra",
        &extra(root.path(), leader),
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
    members.lock().map_err(|_| "poisoned")?.1.remove(&lagging);
    wait(|| {
        (1..=3)
            .all(|id| {
                names(&database(root.path(), id)) == expected
                    && names(&extra(root.path(), id)) == ["only-extra"]
            })
            .then_some(())
    })
    .await?;
    // Each member keeps only its latest snapshot, as one file.
    let mut files: Vec<_> = std::fs::read_dir(root.path())?
        .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
        .collect::<std::result::Result<_, _>>()?;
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
async fn a_changeset_from_older_state_is_rejected_by_every_member_without_stopping() -> Result {
    let root = tempfile::tempdir()?;
    let members: Members = Arc::default();
    for id in 1..=3 {
        member(root.path(), &members, id).await?;
    }
    let first = members.lock().map_err(|_| "poisoned")?.0[&1].clone();
    initialize(
        &first,
        (1..=3)
            .map(|id| (id, BasicNode::new(format!("member-{id}"))))
            .collect(),
    )
    .await?;
    let leader = wait(|| first.metrics().borrow().current_leader).await?;
    let raft = members.lock().map_err(|_| "poisoned")?.0[&leader].clone();
    let path = database(root.path(), leader);
    // Both changesets are built from the same state; the second is stale once
    // the first is applied.
    let first = changeset(&path, "INSERT INTO items(id,name) VALUES(1,'first')")?;
    let stale = changeset(&path, "INSERT INTO items(id,name) VALUES(1,'stale')")?;
    assert_eq!(propose(&raft, first).await?, "");
    assert_eq!(propose(&raft, stale).await?, REJECTED);
    let command = changeset(&path, "INSERT INTO items(id,name) VALUES(2,'next')")?;
    assert_eq!(propose(&raft, command).await?, "");
    wait(|| {
        (1..=3)
            .all(|id| names(&database(root.path(), id)) == ["first", "next"])
            .then_some(())
    })
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_behind_the_others_catches_up_without_reapplying_theirs() -> Result {
    let root = tempfile::tempdir()?;
    let members: Members = Arc::default();
    let raft = member(root.path(), &members, 1).await?;
    initialize(&raft, BTreeMap::from([(1, BasicNode::new("member-1"))])).await?;
    wait(|| raft.metrics().borrow().current_leader).await?;
    let saved = root.path().join("extra-saved.db");
    std::fs::copy(extra(root.path(), 1), &saved)?;
    for (name, path) in [
        ("main", database(root.path(), 1)),
        ("extra", extra(root.path(), 1)),
    ] {
        let command = changeset_for(name, &path, "INSERT INTO items(name) VALUES('item')")?;
        propose(&raft, command).await?;
    }
    raft.shutdown().await?;
    members.lock().map_err(|_| "poisoned")?.0.clear();
    // A crash left one database behind the other.
    for suffix in ["-wal", "-shm"] {
        let mut name = extra(root.path(), 1).into_os_string();
        name.push(suffix);
        let _ = std::fs::remove_file(name);
    }
    std::fs::copy(&saved, extra(root.path(), 1))?;
    let raft = member(root.path(), &members, 1).await?;
    wait(|| raft.metrics().borrow().current_leader).await?;
    raft.ensure_linearizable().await?;
    assert_eq!(names(&database(root.path(), 1)), ["item"]);
    assert_eq!(names(&extra(root.path(), 1)), ["item"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_member_keeps_its_database_and_applied_position() -> Result {
    let root = tempfile::tempdir()?;
    let members: Members = Arc::default();
    let raft = member(root.path(), &members, 1).await?;
    initialize(&raft, BTreeMap::from([(1, BasicNode::new("member-1"))])).await?;
    wait(|| raft.metrics().borrow().current_leader).await?;
    for index in 0..3 {
        let command = changeset(
            &database(root.path(), 1),
            &format!("INSERT INTO items(name) VALUES('item-{index}')"),
        )?;
        propose(&raft, command).await?;
    }
    raft.shutdown().await?;
    members.lock().map_err(|_| "poisoned")?.0.clear();
    let raft = member(root.path(), &members, 1).await?;
    wait(|| raft.metrics().borrow().current_leader).await?;
    let command = changeset(
        &database(root.path(), 1),
        "INSERT INTO items(name) VALUES('item-3')",
    )?;
    propose(&raft, command).await?;
    assert_eq!(
        names(&database(root.path(), 1)),
        (0..4)
            .map(|index| format!("item-{index}"))
            .collect::<Vec<_>>()
    );
    Ok(())
}

struct Builder;

impl
    openraft::testing::StoreBuilder<
        crate::TypeConfig,
        crate::LogStore,
        crate::DatabaseStore,
        tempfile::TempDir,
    > for Builder
{
    async fn build(
        &self,
    ) -> std::result::Result<
        (tempfile::TempDir, crate::LogStore, crate::DatabaseStore),
        openraft::StorageError<NodeId>,
    > {
        let failed = |error: io::Error| -> openraft::StorageError<NodeId> {
            openraft::StorageIOError::write(&error).into()
        };
        let root = tempfile::tempdir().map_err(failed)?;
        let log = root.path().join("log.db");
        let store = crate::DatabaseStore::open(&[("main", &root.path().join("state.db"))], &log)
            .map_err(failed)?;
        Ok((root, crate::LogStore::open(&log).map_err(failed)?, store))
    }
}

#[test]
fn database_storage_passes_the_openraft_conformance_suite() -> Result {
    openraft::testing::Suite::test_all(Builder)?;
    Ok(())
}
