mod connection;
mod group;
mod status;

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak, atomic::AtomicBool},
    time::Duration,
};

use cell_raft::{
    BasicNode, LogStore, NodeId, Request, Response, Transport, applied_index, caught_up,
};
use connection::history;
pub(crate) use connection::{ReplicatedConnection, Transaction};
use group::{Group, Mode};
use rusqlite::Connection as Sqlite;
pub use status::{ControllerRole, ControllerStatus};
use tokio::sync::watch;

use super::{
    AuthorityEpoch, StoreError, Transactions,
    schema::{self, Database},
};
use crate::{
    host::{self, FileKind, StateLayout, file_kind},
    ledger::Commits,
};

pub(crate) const FIRST_MEMBER: NodeId = 1;

const EPOCH_LABEL: &str = "controller_epoch";

const MEMBER_LABEL: &str = "controller_member";

const JOINING_LABEL: &str = "controller_joining";

const HISTORY_TABLE: &str = "controller_history";

const STARTUP: Duration = Duration::from_secs(30);

const CONFIRM: Duration = Duration::from_secs(10);

const PROPOSE: Duration = Duration::from_secs(30);

#[cfg(not(test))]
const SNAPSHOT_ENTRIES: u64 = 1024;

#[cfg(test)]
const SNAPSHOT_ENTRIES: u64 = 128;

pub(crate) const NOT_LEADER: &str = "this controller is not the leader; retry against the leader";

pub(crate) fn log_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".raft");
    PathBuf::from(name)
}

fn lock_path(log: &Path) -> PathBuf {
    let mut name = log.as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

fn regular(path: &Path) -> Result<bool, StoreError> {
    match file_kind(path)? {
        FileKind::Missing => Ok(false),
        FileKind::Regular => Ok(true),
        FileKind::Other => Err(StoreError::authority(
            "controller log must be a regular file",
        )),
    }
}

fn label(path: &Path) -> Result<AuthorityEpoch, StoreError> {
    let value = LogStore::open(path)?
        .label(EPOCH_LABEL)?
        .ok_or_else(|| StoreError::authority("controller log has no history identity"))?;
    AuthorityEpoch::from_record(&value)
}

pub(crate) fn check_bound_epoch(
    controller: &Path,
    expected: &AuthorityEpoch,
) -> Result<(), StoreError> {
    let path = log_path(controller);
    if !regular(&path)? {
        return Err(StoreError::authority(
            "bound controller log is missing; restore its accepted history before starting this node",
        ));
    }

    if label(&path)? != *expected {
        return Err(StoreError::authority(
            "bound controller history differs from worker journal",
        ));
    }
    Ok(())
}

pub(crate) fn check_recovery_projection(
    source: &Sqlite,
    controller: &Path,
) -> Result<(), StoreError> {
    let path = log_path(controller);
    if !regular(&path)? {
        return Err(StoreError::authority(
            "controller log is missing; restore its accepted history before offline recovery inspection",
        ));
    }

    // A single controller's logged entries are all committed when it starts.
    if !caught_up(&path, CONTROLLER, source)? {
        return Err(StoreError::authority(
            "controller database has not applied the accepted history; start the controller before offline recovery inspection",
        ));
    }
    Ok(())
}

pub(crate) fn prepare_join(
    controller: &Path,
    member: NodeId,
    epoch: &AuthorityEpoch,
) -> Result<(), StoreError> {
    let log = log_path(controller);
    if regular(&log)? || regular(controller)? {
        return Err(StoreError::authority(
            "joining requires a controller with no retained state",
        ));
    }

    let store = LogStore::open(&log)?;
    store.set_label(EPOCH_LABEL, &epoch.0.to_string())?;
    store.set_label(MEMBER_LABEL, &member.to_string())?;
    store.set_label(JOINING_LABEL, "true")?;
    Ok(())
}

pub(crate) async fn serve_raft(controller: &Path, request: Request) -> std::io::Result<Response> {
    let raft = {
        let replicas = host::lock(&REPLICAS);
        replicas
            .get(controller)
            .and_then(|slot| slot.try_lock().ok().and_then(|replica| replica.upgrade()))
            .map(|replica| replica.group.raft.clone())
    }
    .ok_or_else(|| StoreError::authority("controller group is not running"))?;
    Ok(cell_raft::serve(&raft, request).await)
}

pub(crate) const CONTROLLER: &str = "controller";

pub(crate) const REGISTRY: &str = "registry";

pub(crate) fn registry_path(controller: &Path) -> PathBuf {
    let mut name = controller.as_os_str().to_os_string();
    name.push(".registry");
    PathBuf::from(name)
}

pub(crate) struct Replica {
    member: NodeId,
    group: Group,
    epoch: AuthorityEpoch,
    paths: BTreeMap<&'static str, PathBuf>,
    writers: BTreeMap<&'static str, Mutex<()>>,
    poisoned: Arc<AtomicBool>,

    commits: Arc<Commits>,
    _ephemeral: Option<tempfile::TempDir>,
}

type Slot = Arc<Mutex<Weak<Replica>>>;

// Per-request handles open the controller by path and join the replica that the
// daemon's `Authority` started for it.
static REPLICAS: Mutex<BTreeMap<PathBuf, Slot>> = Mutex::new(BTreeMap::new());

// The transport of a replica no `Authority` started: an in-memory test store or an
// offline tool. It has no peers to reach.
#[derive(Clone, Copy)]
struct Isolated;

impl Transport for Isolated {
    async fn call(
        &self,
        _target: NodeId,
        _node: &BasicNode,
        _request: Request,
    ) -> std::io::Result<Response> {
        Err(StoreError::authority("controller has no peer transport").into())
    }
}

pub(crate) struct Authority(Arc<Replica>);

impl Authority {
    pub(crate) fn start(path: &Path, transport: impl Transport) -> Result<Self, StoreError> {
        let slot = slot(path);
        let mut slot = host::lock(&slot);
        if slot.upgrade().is_some() {
            return Err(StoreError::authority(
                "controller group is already running in this process",
            ));
        }

        let replica = Arc::new(start(path, None, transport)?);
        *slot = Arc::downgrade(&replica);
        Ok(Self(replica))
    }

    pub(crate) fn leadership(&self) -> Leadership {
        Leadership(Arc::clone(&self.0))
    }
}

impl Replica {
    fn leader(&self) -> bool {
        self.group
            .claimed_term(self.member)
            .is_some_and(|term| self.group.confirm(term))
    }

    fn settle(&self) -> Result<(), StoreError> {
        match self.group.claimed_term(self.member) {
            Some(term) if !self.group.confirm(term) => Err(StoreError::NotLeader),
            _ => Ok(()),
        }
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
pub(crate) struct Leadership(Arc<Replica>);

impl Leadership {
    pub(crate) fn is_leader(&self) -> bool {
        self.0.leader()
    }

    pub(crate) fn leader_address(&self) -> Option<String> {
        self.0.leader_address()
    }

    pub(crate) fn changes(&self) -> watch::Receiver<bool> {
        self.0.group.leading()
    }

    pub(crate) fn follows(&self) -> bool {
        self.0.group.claimed_term(self.0.member).is_none()
    }
}

fn slot(path: &Path) -> Slot {
    let mut replicas = host::lock(&REPLICAS);
    replicas.retain(|_, slot| {
        // Keep slots another thread holds or that still name a live replica.
        Arc::strong_count(slot) > 1
            || slot
                .try_lock()
                .map_or(true, |replica| replica.strong_count() > 0)
    });
    Arc::clone(replicas.entry(path.to_owned()).or_default())
}

fn replica(path: &Path) -> Result<Arc<Replica>, StoreError> {
    if path == Path::new(":memory:") {
        let directory = tempfile::tempdir()?;
        let path = directory.path().controller_db();
        return start(&path, Some(directory), Isolated).map(Arc::new);
    }

    let slot = slot(path);
    let mut slot = host::lock(&slot);
    if let Some(replica) = slot.upgrade() {
        return Ok(replica);
    }

    let replica = Arc::new(start(path, None, Isolated)?);
    *slot = Arc::downgrade(&replica);
    Ok(replica)
}

fn prepare(path: &Path, fresh: bool, database: Database) -> Result<Sqlite, StoreError> {
    let mut projection = schema::connect(path)?;
    if fresh && applied_index(&projection)?.is_some() {
        return Err(StoreError::authority(
            "controller log is missing; refusing to replace accepted history",
        ));
    }

    // Schema is identical on every member, so it is not replicated.
    let tx = projection.write()?;
    schema::create(&tx, database)?;
    tx.commit()?;
    Ok(projection)
}

fn start(
    path: &Path,
    ephemeral: Option<tempfile::TempDir>,
    transport: impl Transport,
) -> Result<Replica, StoreError> {
    let log = log_path(path);
    let fresh = !regular(&log)?;
    let (member, joining) = if fresh {
        (FIRST_MEMBER, false)
    } else {
        let labels = LogStore::open(&log)?;
        let member = labels
            .label(MEMBER_LABEL)?
            .map(|value| value.parse::<NodeId>())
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
    let registry = registry_path(path);
    let projection = prepare(path, fresh, Database::Controller)?;
    drop(prepare(&registry, fresh, Database::Registry)?);
    let epoch = if fresh {
        let epoch = uuid::Uuid::new_v4().to_string();
        LogStore::open(&log)?.set_label(EPOCH_LABEL, &epoch)?;
        AuthorityEpoch::from_record(&epoch)?
    } else {
        label(&log)?
    };
    if history(&projection)?.is_some_and(|recorded| recorded != epoch) {
        return Err(StoreError::authority(
            "controller database and log belong to different histories",
        ));
    }

    drop(projection);
    let paths = BTreeMap::from([(CONTROLLER, path.to_owned()), (REGISTRY, registry)]);
    let databases: Vec<_> = paths
        .iter()
        .map(|(name, path)| (*name, path.clone()))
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
        writers: paths.keys().map(|name| (*name, Mutex::new(()))).collect(),
        paths,
        poisoned: Arc::new(AtomicBool::new(false)),
        commits: Arc::default(),
        _ephemeral: ephemeral,
    })
}

#[cfg(test)]
mod tests;
