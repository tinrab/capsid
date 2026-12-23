use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::sync::lock;
pub(crate) use capsid_core::testing::Result;
use rusqlite::{Connection, session::Session};
use tokio::time;

use crate::{
    BasicNode, Command, MemberId, Outcome, Raft, Request, Response, Timing, Transport, initialize,
    propose, serve, start,
};

pub(crate) const TIMING: Timing = Timing {
    heartbeat: Duration::from_millis(50),
    election: Duration::from_millis(300),
    snapshot_entries: 10_000,
};

pub(crate) const MAIN: &str = "main";

pub(crate) const EXTRA: &str = "extra";

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, name TEXT NOT NULL)";

const POLL_INTERVAL: Duration = Duration::from_millis(50);

const POLLS: u32 = 200;

#[derive(Default)]
struct Members {
    running: BTreeMap<MemberId, Raft>,

    isolated: BTreeSet<MemberId>,

    // Members that receive heartbeats but no new entries.
    lagging: BTreeSet<MemberId>,

    // How long a snapshot takes to arrive.
    snapshot_delay: Duration,

    // How long each entry takes to arrive.
    entry_delay: Duration,
}

#[derive(Clone)]
struct Router {
    from: MemberId,

    members: Arc<Mutex<Members>>,
}

impl Transport for Router {
    async fn call(
        &self,
        target: MemberId,
        _node: &BasicNode,
        request: Request,
    ) -> io::Result<Response> {
        let (raft, delay) = {
            let members = lock(&self.members);
            if members.isolated.contains(&self.from) || members.isolated.contains(&target) {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "partitioned"));
            }

            let entries = match &request {
                Request::AppendEntries(append) => !append.entries.is_empty(),
                Request::InstallSnapshot(_) => true,
                Request::Vote(_) | Request::ReadIndex => false,
            };
            if entries && members.lagging.contains(&target) {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "lagging"));
            }
            let raft = members
                .running
                .get(&target)
                .cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "member is down"))?;
            let delay = match &request {
                Request::InstallSnapshot(_) => members.snapshot_delay,
                Request::AppendEntries(append) => {
                    append.entries.iter().map(|_| members.entry_delay).sum()
                }
                Request::Vote(_) | Request::ReadIndex => Duration::ZERO,
            };
            (raft, delay)
        };
        time::sleep(delay).await;
        // Round trip through JSON, as a real transport would.
        let request: Request = serde_json::from_slice(&serde_json::to_vec(&request)?)?;
        let response = serve(&raft, request).await;
        Ok(serde_json::from_slice(&serde_json::to_vec(&response)?)?)
    }
}

pub(crate) struct Cluster {
    root: tempfile::TempDir,

    members: Arc<Mutex<Members>>,

    timing: Timing,
}

impl Cluster {
    pub(crate) fn create(timing: Timing) -> Result<Self> {
        Ok(Self {
            root: tempfile::tempdir()?,
            members: Arc::default(),
            timing,
        })
    }

    pub(crate) fn root(&self) -> &Path {
        self.root.path()
    }

    pub(crate) fn database(&self, name: &str, id: MemberId) -> PathBuf {
        self.root().join(format!("{name}-{id}.db"))
    }

    pub(crate) async fn start(&self, id: MemberId) -> Result<Raft> {
        let (main, extra) = (self.database(MAIN, id), self.database(EXTRA, id));
        // Schema is part of each member's initial state, as controller migrations are.
        Connection::open(&main)?.execute_batch(SCHEMA)?;
        Connection::open(&extra)?.execute_batch(SCHEMA)?;
        let router = Router {
            from: id,
            members: Arc::clone(&self.members),
        };
        let raft = start(
            id,
            &self.root().join(format!("log-{id}.db")),
            &[(MAIN, &main), (EXTRA, &extra)],
            router,
            self.timing,
        )
        .await?;
        lock(&self.members).running.insert(id, raft.clone());
        Ok(raft)
    }

    pub(crate) async fn start_all(&self, ids: &[MemberId]) -> Result {
        for id in ids {
            self.start(*id).await?;
        }
        initialize(&self.raft(ids[0])?, voters(ids)).await?;
        Ok(())
    }

    pub(crate) async fn stop(&self, id: MemberId) -> Result {
        let raft = lock(&self.members).running.remove(&id);
        if let Some(raft) = raft {
            raft.shutdown().await?;
        }

        // Raft's tasks drop their connections after the shutdown returns, and a
        // test that replaces a database SQLite still has open corrupts it.
        let files = [
            self.root().join(format!("log-{id}.db")),
            self.database(MAIN, id),
            self.database(EXTRA, id),
        ];
        wait(|| (!any_open(&files)).then_some(())).await
    }

    pub(crate) fn raft(&self, id: MemberId) -> Result<Raft> {
        Ok(lock(&self.members)
            .running
            .get(&id)
            .cloned()
            .ok_or("member is down")?)
    }

    pub(crate) fn isolate(&self, id: MemberId, isolated: bool) {
        let mut members = lock(&self.members);
        if isolated {
            members.isolated.insert(id);
        } else {
            members.isolated.remove(&id);
        }
    }

    pub(crate) fn lag(&self, id: MemberId, lagging: bool) {
        let mut members = lock(&self.members);
        if lagging {
            members.lagging.insert(id);
        } else {
            members.lagging.remove(&id);
        }
    }

    pub(crate) fn delay_snapshots(&self, delay: Duration) {
        lock(&self.members).snapshot_delay = delay;
    }

    pub(crate) fn delay_entries(&self, delay: Duration) {
        lock(&self.members).entry_delay = delay;
    }

    pub(crate) fn transport(&self, id: MemberId) -> impl Transport {
        Router {
            from: id,
            members: Arc::clone(&self.members),
        }
    }

    pub(crate) async fn leader(&self, among: &[MemberId]) -> Result<MemberId> {
        wait(|| {
            let members = lock(&self.members);
            let leaders: Vec<_> = among
                .iter()
                .filter_map(|id| members.running.get(id))
                .filter_map(|raft| raft.metrics().borrow().current_leader)
                .collect();
            let leader = *leaders.first()?;
            (among.contains(&leader)
                && leaders.iter().filter(|other| **other == leader).count() * 2 > among.len())
            .then_some(leader)
        })
        .await
    }

    pub(crate) fn names(&self, database: &str, id: MemberId) -> Vec<String> {
        Connection::open(self.database(database, id))
            .and_then(|connection| {
                let mut statement = connection.prepare("SELECT name FROM items ORDER BY id")?;
                statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<Vec<String>>>()
            })
            .unwrap_or_default()
    }

    pub(crate) async fn converge(&self, members: &[MemberId], expected: &[String]) -> Result {
        wait(|| {
            members
                .iter()
                .all(|id| self.names(MAIN, *id) == expected)
                .then_some(())
        })
        .await
    }

    pub(crate) fn changeset(
        &self,
        database: &str,
        id: MemberId,
        statement: &str,
    ) -> Result<Command> {
        let connection = Connection::open(self.database(database, id))?;
        let mut session = Session::new(&connection)?;
        session.attach(Some("items"))?;
        connection.execute_batch("BEGIN")?;
        connection.execute_batch(statement)?;
        let mut changeset = Vec::new();
        session.changeset_strm(&mut changeset)?;
        drop(session);
        connection.execute_batch("ROLLBACK")?;
        Ok(Command {
            database: database.to_owned(),
            changeset,
        })
    }

    pub(crate) async fn insert(&self, leader: MemberId, names: &[String]) -> Result {
        let raft = self.raft(leader)?;
        // A new leader may not have applied every committed entry yet.
        raft.ensure_linearizable().await?;
        for name in names {
            let command = self.changeset(
                MAIN,
                leader,
                &format!("INSERT INTO items(name) VALUES('{name}')"),
            )?;
            assert_eq!(propose(&raft, command).await?, Outcome::Applied);
        }
        Ok(())
    }
}

fn any_open(files: &[PathBuf]) -> bool {
    fs::read_dir("/proc/self/fd")
        .into_iter()
        .flatten()
        .flatten()
        // Another thread may close a descriptor while this lists them.
        .filter_map(|descriptor| fs::read_link(descriptor.path()).ok())
        .any(|open| files.contains(&open))
}

pub(crate) async fn wait<T>(mut probe: impl FnMut() -> Option<T>) -> Result<T> {
    for _ in 0..POLLS {
        if let Some(value) = probe() {
            return Ok(value);
        }
        time::sleep(POLL_INTERVAL).await;
    }
    Err("condition was not reached within 10 seconds".into())
}

pub(crate) fn voters(ids: &[MemberId]) -> BTreeMap<MemberId, BasicNode> {
    ids.iter()
        .map(|id| (*id, BasicNode::new(format!("member-{id}"))))
        .collect()
}

pub(crate) fn items(range: Range<u32>) -> Vec<String> {
    range.map(|index| format!("item-{index}")).collect()
}
