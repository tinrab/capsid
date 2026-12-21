use std::{
    collections::BTreeMap,
    future, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use capsid_database::{AuthorityEpoch, Result, StoreError, schema, sql::Transactions};
use capsid_host::StateRoot;
use capsid_raft::{BasicNode, LogStore, MemberId, Request, Response, Transport, applied_index};
use rusqlite::Connection as Sqlite;
use tokio::sync::watch;

use crate::{
    commits::Commits,
    connection::history,
    database::Database,
    group::{Group, Mode},
    log::{EPOCH_LABEL, JOINING_LABEL, MEMBER_LABEL, label, log_path, regular},
};

pub const FIRST_MEMBER: MemberId = 1;

pub(crate) struct Replica {
    pub(crate) member: MemberId,
    pub(crate) group: Group,
    pub(crate) epoch: AuthorityEpoch,
    pub(crate) paths: BTreeMap<Database, PathBuf>,
    pub(crate) writers: BTreeMap<Database, Mutex<()>>,
    // Set once a write may or may not have been accepted, after which this
    // replica's databases can't be trusted until the process starts again.
    pub(crate) poisoned: watch::Sender<bool>,

    pub(crate) commits: Arc<Commits>,
    _ephemeral: Option<tempfile::TempDir>,
}

// The transport of a replica with no controller peers: a test store or an offline
// tool.
#[derive(Clone, Copy)]
struct Isolated;

impl Transport for Isolated {
    fn call(
        &self,
        _target: MemberId,
        _node: &BasicNode,
        _request: Request,
    ) -> impl Future<Output = io::Result<Response>> + Send {
        future::ready(Err(StoreError::authority(
            "controller has no peer transport",
        )
        .into_io()))
    }
}

// The running replica of one controller's databases. The daemon starts it once and
// every store and registry connection opens through a clone of it.
#[derive(Clone)]
pub struct Authority(pub(crate) Arc<Replica>);

impl Authority {
    pub fn start(path: &Path, transport: impl Transport) -> Result<Self> {
        Ok(Self(Arc::new(start(path, None, transport)?)))
    }

    pub fn isolated(path: &Path) -> Result<Self> {
        Self::start(path, Isolated)
    }

    pub fn ephemeral() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let path = StateRoot::new(directory.path()).controller_db();
        Ok(Self(Arc::new(start(&path, Some(directory), Isolated)?)))
    }

    pub fn leadership(&self) -> Leadership {
        Leadership(Arc::clone(&self.0))
    }

    // Tells a controller that stops not to wait for a quorum that may be gone.
    pub fn stop(&self) {
        self.0.group.stop();
    }

    pub fn is_poisoned(&self) -> bool {
        *self.0.poisoned.borrow()
    }

    // Returns once a write went without an answer, after which only a restart,
    // which applies the committed log again, makes the databases usable.
    pub async fn poisoned(&self) {
        let mut poisoned = self.0.poisoned.subscribe();
        // The sender lives as long as the replica that this holds.
        let _ = poisoned.wait_for(|poisoned| *poisoned).await;
    }

    pub async fn serve_raft(&self, request: Request) -> Response {
        capsid_raft::serve(&self.0.group.raft, request).await
    }
}

impl Replica {
    #[cfg(test)]
    pub(crate) fn purged_index(&self) -> Option<u64> {
        self.group
            .raft
            .metrics()
            .borrow()
            .purged
            .map(|log_id| log_id.index)
    }

    pub(crate) fn leader(&self) -> bool {
        !*self.poisoned.borrow()
            && self
                .group
                .claimed_term(self.member)
                .is_some_and(|term| self.group.confirm(term))
    }

    pub(crate) fn settle(&self) -> Result<()> {
        match self.group.claimed_term(self.member) {
            Some(term) if !self.group.confirm(term) => Err(StoreError::NotLeader),
            _ => Ok(()),
        }
    }

    fn leader_member(&self) -> Option<MemberId> {
        let leader = self.group.raft.metrics().borrow().current_leader?;
        (leader != self.member).then_some(leader)
    }

    fn leader_address(&self) -> Option<String> {
        let metrics = self.group.raft.metrics().borrow().clone();
        let leader = metrics.current_leader?;
        (leader != self.member)
            .then(|| {
                metrics
                    .membership_config
                    .membership()
                    .get_node(&leader)
                    .map(|node| node.addr.clone())
            })
            .flatten()
    }
}

#[derive(Clone)]
pub struct Leadership(pub(crate) Arc<Replica>);

impl Leadership {
    pub fn is_leader(&self) -> bool {
        self.0.leader()
    }

    pub fn leader_address(&self) -> Option<String> {
        self.0.leader_address()
    }

    pub fn leader_member(&self) -> Option<MemberId> {
        self.0.leader_member()
    }

    pub fn changes(&self) -> watch::Receiver<bool> {
        self.0.group.leading()
    }

    pub fn follows(&self) -> bool {
        self.0.group.claimed_term(self.0.member).is_none()
    }

    // A follower waits until it has applied every change the leader committed
    // before this call; the leader's own replica is already current.
    pub async fn read_index(&self) -> Result<()> {
        if !self.follows() {
            return Ok(());
        }

        self.0.group.read_index().await
    }
}

fn prepare(path: &Path, fresh: bool, database: Database) -> Result<Sqlite> {
    let mut projection = schema::connect(path)?;
    if fresh && applied_index(&projection)?.is_some() {
        return Err(StoreError::authority(
            "controller log is missing; refusing to replace accepted history",
        ));
    }

    // Schema is identical on every member, so it is not replicated.
    let tx = projection.write()?;
    schema::create(&tx, database.schema())?;
    tx.commit()?;
    Ok(projection)
}

fn start(
    path: &Path,
    ephemeral: Option<tempfile::TempDir>,
    transport: impl Transport,
) -> Result<Replica> {
    let log = log_path(path);
    let fresh = !regular(&log)?;
    let (member, joining) = if fresh {
        (FIRST_MEMBER, false)
    } else {
        let labels = LogStore::open(&log)?;
        let member = labels
            .label(MEMBER_LABEL)?
            .map(|value| value.parse::<MemberId>())
            .transpose()
            .map_err(|_| StoreError::authority("invalid controller member label"))?
            .unwrap_or(FIRST_MEMBER);
        (member, labels.label(JOINING_LABEL)?.is_some())
    };
    let mode = match (fresh, joining) {
        (true, _) => Mode::Fresh,
        (false, true) => Mode::Joining,
        (false, false) => Mode::Existing,
    };
    let paths: BTreeMap<_, _> = Database::ALL
        .iter()
        .copied()
        .map(|database| (database, database.path(path)))
        .collect();
    let projection = prepare(&paths[&Database::Controller], fresh, Database::Controller)?;
    drop(prepare(
        &paths[&Database::Registry],
        fresh,
        Database::Registry,
    )?);
    let epoch = if fresh {
        let epoch = AuthorityEpoch::generate();
        LogStore::open(&log)?.put_label(EPOCH_LABEL, &epoch.to_string())?;
        epoch
    } else {
        label(&log)?
    };
    if history(&projection)?.is_some_and(|recorded| recorded != epoch) {
        return Err(StoreError::authority(
            "controller database and log belong to different histories",
        ));
    }

    drop(projection);
    let databases: Vec<_> = paths
        .iter()
        .map(|(database, path)| (database.as_str(), path.clone()))
        .collect();
    let group = Group::start(&databases, &log, mode, member, transport)?;
    if mode == Mode::Joining {
        // Once started, the member restarts from its own log like any other.
        LogStore::open(&log)?.remove_label(JOINING_LABEL)?;
    }
    Ok(Replica {
        member,
        group,
        epoch,
        writers: paths
            .keys()
            .map(|database| (*database, Mutex::new(())))
            .collect(),
        paths,
        poisoned: watch::Sender::new(false),
        commits: Arc::default(),
        _ephemeral: ephemeral,
    })
}
