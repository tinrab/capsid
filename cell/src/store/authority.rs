//! Controller transactions are accepted through a Raft group before they reach
//! `controller.db`.
//!
//! A transaction runs against the local database as before, and a SQLite
//! session captures its changeset. Commit rolls the local transaction back and
//! proposes the changeset. Once Raft commits it, the group's state machine
//! applies it to `controller.db` and records the applied entry in the same
//! transaction. The Raft log beside the database (`controller.db.raft`) is the
//! accepted history; `controller.db` is always exactly the state after its
//! recorded entry. A single controller is a group of one.

use crate::versions;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::Future,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::Duration,
};

use cell_raft::{
    APPLIED_TABLE, BasicNode, ChangeMembers, LogStore, NodeId, REJECTED, Raft, Request, Response,
    ServerState, Timing, Transport, applied_index, caught_up, changeset_command,
};
use rusqlite::{
    Connection as Sqlite, OptionalExtension, TransactionBehavior,
    hooks::{AuthAction, AuthContext, Authorization},
    session::Session,
};
use tokio::sync::watch;

use super::{AuthorityEpoch, StoreError};
use crate::controllers::Status;

/// The controller that bootstrapped the group.
pub(crate) const FIRST_MEMBER: NodeId = 1;
/// Label naming this controller history in the Raft log database.
const EPOCH_LABEL: &str = "controller_epoch";
/// Label naming this controller's member identity in the group.
const MEMBER_LABEL: &str = "controller_member";
/// Label marking a controller that joined and has not yet received state.
const JOINING_LABEL: &str = "controller_joining";
/// Replicated record of the history identity inside `controller.db`.
const HISTORY_TABLE: &str = "controller_history";
const STARTUP: Duration = Duration::from_secs(30);
/// How long a leader may take to confirm its term and apply earlier changes.
const CONFIRM: Duration = Duration::from_secs(10);
/// How long a proposal may wait to be applied before its outcome is unknown.
const PROPOSE: Duration = Duration::from_secs(30);
#[cfg(not(test))]
const SNAPSHOT_ENTRIES: u64 = 1024;
#[cfg(test)]
const SNAPSHOT_ENTRIES: u64 = 128;

/// Returned when a follower is asked to change controller state.
pub(crate) const NOT_LEADER: &str = "this controller is not the leader; retry against the leader";

fn invalid(reason: impl Into<String>) -> StoreError {
    StoreError::Authority(reason.into())
}

/// The Raft log beside a controller database.
pub(super) fn log_path(path: &Path) -> PathBuf {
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
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
        Ok(metadata) if !metadata.file_type().is_file() => {
            Err(invalid("controller log must be a regular file"))
        }
        Ok(_) => Ok(true),
    }
}

fn label(path: &Path) -> Result<AuthorityEpoch, StoreError> {
    let value = LogStore::open(path)?
        .label(EPOCH_LABEL)?
        .ok_or_else(|| invalid("controller log has no history identity"))?;
    AuthorityEpoch::from_record(&value)
}

/// Check that a worker's bound controller history is the one on disk.
pub(super) fn check_bound_epoch(
    controller: &Path,
    expected: &AuthorityEpoch,
) -> Result<(), StoreError> {
    let path = log_path(controller);
    if !regular(&path)? {
        return Err(invalid(
            "bound controller log is missing; restore its accepted history before starting this node",
        ));
    }
    if label(&path)? != *expected {
        return Err(invalid(
            "bound controller history differs from worker journal",
        ));
    }
    Ok(())
}

/// Offline inspection must not grant quiescence from a database that has not
/// applied every committed entry.
pub(crate) fn check_recovery_projection(
    source: &Sqlite,
    controller: &Path,
) -> Result<(), StoreError> {
    let path = log_path(controller);
    crate::recovery::regular(&path)?;
    // A single controller's logged entries are all committed when it starts.
    if !caught_up(&path, CONTROLLER, source)? {
        return Err(invalid(
            "controller database has not applied the accepted history; start the controller before offline recovery inspection",
        ));
    }
    Ok(())
}

/// Record that the controller at `controller` will join the group with
/// history `epoch` as `member`. Its state arrives from the leader.
pub(crate) fn prepare_join(
    controller: &Path,
    member: NodeId,
    epoch: &AuthorityEpoch,
) -> Result<(), StoreError> {
    let log = log_path(controller);
    if regular(&log)? || regular(controller)? {
        return Err(invalid(
            "joining requires a controller with no retained state",
        ));
    }
    let store = LogStore::open(&log)?;
    store.set_label(EPOCH_LABEL, &epoch.0.to_string())?;
    store.set_label(MEMBER_LABEL, &member.to_string())?;
    store.set_label(JOINING_LABEL, "true")?;
    Ok(())
}

/// Handle a Raft request from another controller of the group at `controller`.
pub(crate) async fn serve_raft(controller: &Path, request: Request) -> std::io::Result<Response> {
    let raft = {
        let groups = GROUPS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        groups
            .get(controller)
            .and_then(|slot| slot.try_lock().ok().and_then(|group| group.upgrade()))
            .map(|group| group.group.raft.clone())
    }
    .ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotConnected,
            "controller group is not running",
        )
    })?;
    Ok(cell_raft::serve(&raft, request).await)
}

/// Machine database holding controller intent.
pub(crate) const CONTROLLER: &str = "controller";
/// Machine database holding cluster enrollment and session authority.
pub(crate) const REGISTRY: &str = "registry";

/// The replicated cluster registry beside a controller database.
pub(crate) fn registry_path(controller: &Path) -> PathBuf {
    let mut name = controller.as_os_str().to_os_string();
    name.push(".registry");
    PathBuf::from(name)
}

/// One group per controller database in this process. Connections to its
/// databases share it, and a per-database lock serializes writers from the
/// start of a transaction until its changeset is applied. Lock order is
/// registry before controller.
struct Shared {
    member: NodeId,
    group: Group,
    epoch: AuthorityEpoch,
    paths: BTreeMap<&'static str, PathBuf>,
    writers: BTreeMap<&'static str, Mutex<()>>,
    poisoned: Arc<AtomicBool>,
    _ephemeral: Option<tempfile::TempDir>,
}

/// One slot per controller database. The map lock is held only to find a
/// slot, so groups for different paths start in parallel.
type Slot = Arc<Mutex<Weak<Shared>>>;
static GROUPS: Mutex<BTreeMap<PathBuf, Slot>> = Mutex::new(BTreeMap::new());

impl Shared {
    fn leader(&self) -> bool {
        self.group
            .claimed_term(self.member)
            .is_some_and(|term| self.group.confirm(term))
    }

    /// Refuse to start from local state while this member claims a term it has
    /// not confirmed. A follower may read; its writes are refused on commit.
    fn settle(&self) -> Result<(), StoreError> {
        match self.group.claimed_term(self.member) {
            Some(term) if !self.group.confirm(term) => Err(StoreError::Busy(NOT_LEADER)),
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

/// Observes whether this controller leads its group. Keeps the group running.
#[derive(Clone)]
pub(crate) struct Leadership(Arc<Shared>);

impl Leadership {
    pub(crate) fn is_leader(&self) -> bool {
        self.0.leader()
    }

    pub(crate) fn leader_address(&self) -> Option<String> {
        self.0.leader_address()
    }

    /// Changes of [`Self::is_leader`], confirmed for each term.
    pub(crate) fn changes(&self) -> watch::Receiver<bool> {
        self.0.group.leading()
    }

    /// Whether this member follows, by its own view and without waiting for a
    /// quorum: then its reads may lag the leader's.
    pub(crate) fn follows(&self) -> bool {
        self.0.group.claimed_term(self.0.member).is_none()
    }
}

fn shared(path: &Path) -> Result<Arc<Shared>, StoreError> {
    if path == Path::new(":memory:") {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("controller.db");
        return start(&path, Some(directory)).map(Arc::new);
    }
    let slot = {
        let mut groups = GROUPS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        groups.retain(|_, slot| {
            // Keep slots another thread holds or that still name a live group.
            Arc::strong_count(slot) > 1
                || slot
                    .try_lock()
                    .map_or(true, |group| group.strong_count() > 0)
        });
        Arc::clone(groups.entry(path.to_owned()).or_default())
    };
    let mut slot = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(group) = slot.upgrade() {
        return Ok(group);
    }
    let group = Arc::new(start(path, None)?);
    *slot = Arc::downgrade(&group);
    Ok(group)
}

fn prepare(
    path: &Path,
    fresh: bool,
    migrate: impl FnOnce(&Sqlite) -> Result<(), StoreError>,
) -> Result<Sqlite, StoreError> {
    let projection = super::open_version(path, versions::STATE)?;
    if fresh && applied_index(&projection)?.is_some() {
        return Err(invalid(
            "controller log is missing; refusing to replace accepted history",
        ));
    }
    // Schema is identical on every member, so it is not replicated.
    migrate(&projection)?;
    let schema: u32 = projection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if schema != versions::STATE {
        return Err(invalid(
            "migration did not produce the target controller schema",
        ));
    }
    Ok(projection)
}

fn start(path: &Path, ephemeral: Option<tempfile::TempDir>) -> Result<Shared, StoreError> {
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
            .map_err(|_| invalid("invalid controller member label"))?
            .unwrap_or(FIRST_MEMBER);
        (member, labels.label(JOINING_LABEL)?.is_some())
    };
    let mode = match (fresh, joining) {
        (true, _) => Mode::Fresh,
        (false, true) => Mode::Joining,
        (false, false) => Mode::Existing,
    };
    let registry = registry_path(path);
    let projection = prepare(path, fresh, super::migrate_controller)?;
    projection.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {HISTORY_TABLE}(id INTEGER PRIMARY KEY CHECK(id=1),
            epoch TEXT NOT NULL);"
    ))?;
    drop(prepare(&registry, fresh, super::registry::migrate)?);
    let epoch = if fresh {
        let epoch = uuid::Uuid::new_v4().to_string();
        LogStore::open(&log)?.set_label(EPOCH_LABEL, &epoch)?;
        AuthorityEpoch::from_record(&epoch)?
    } else {
        label(&log)?
    };
    if history(&projection)?.is_some_and(|recorded| recorded != epoch) {
        return Err(invalid(
            "controller database and log belong to different histories",
        ));
    }
    drop(projection);
    let paths = BTreeMap::from([(CONTROLLER, path.to_owned()), (REGISTRY, registry)]);
    let databases: Vec<_> = paths
        .iter()
        .map(|(name, path)| (*name, path.clone()))
        .collect();
    let root = path.parent().unwrap_or_else(|| Path::new(".")).to_owned();
    let group = Group::start(&databases, &log, mode, member, &root)?;
    if mode == Mode::Joining {
        // Once started, the member restarts from its own log like any other.
        LogStore::open(&log)?.remove_label(JOINING_LABEL)?;
    }
    Ok(Shared {
        member,
        group,
        epoch,
        writers: paths.keys().map(|name| (*name, Mutex::new(()))).collect(),
        paths,
        poisoned: Arc::new(AtomicBool::new(false)),
        _ephemeral: ephemeral,
    })
}

mod connection;
mod group;
#[cfg(test)]
mod tests;

use connection::history;
pub(crate) use connection::{Connection, Transaction};
use group::{Group, Mode, Proposal};
