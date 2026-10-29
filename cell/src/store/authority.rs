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
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

use cell_raft::{
    APPLIED_TABLE, BasicNode, ChangeMembers, LogStore, NodeId, Raft, Request, Response,
    ServerState, Timing, Transport, applied_index, caught_up, changeset_command,
};
use rusqlite::{
    Connection as Sqlite, OptionalExtension, TransactionBehavior,
    hooks::{AuthAction, AuthContext, Authorization},
    session::Session,
};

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
pub(super) fn journal_path(path: &Path) -> PathBuf {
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
    let path = journal_path(controller);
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
    let path = journal_path(controller);
    crate::recovery::regular(&path)?;
    // A single controller's logged entries are all committed when it starts.
    if !caught_up(&path, CONTROLLER, source)? {
        return Err(invalid(
            "controller database has not applied the accepted history; start the controller before offline recovery inspection",
        ));
    }
    Ok(())
}

/// Raft requests to other controllers over the cluster's mutual TLS.
#[derive(Clone)]
struct Peers {
    root: PathBuf,
}

impl Transport for Peers {
    async fn call(
        &self,
        _target: NodeId,
        node: &BasicNode,
        request: Request,
    ) -> std::io::Result<Response> {
        #[cfg(target_os = "linux")]
        return crate::cluster::controllers::raft(&self.root, &node.addr, request).await;
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (node, request);
            Err(std::io::Error::other("controller peers require Linux"))
        }
    }
}

/// How a member starts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// A new single-controller group.
    Fresh,
    /// A member restarting from its log.
    Existing,
    /// A member added by the leader that has not yet received state.
    Joining,
}

/// Record that the controller at `controller` will join the group with
/// history `epoch` as `member`. Its state arrives from the leader.
pub(crate) fn prepare_join(
    controller: &Path,
    member: NodeId,
    epoch: &AuthorityEpoch,
) -> Result<(), StoreError> {
    let log = journal_path(controller);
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

/// The group's member and the private runtime that drives it. Synchronous
/// callers wait on a channel, so they may run inside another runtime.
struct Group {
    runtime: Option<tokio::runtime::Runtime>,
    raft: Raft,
    // One member per log: a second owner would be a second writer.
    _lock: fs::File,
}

fn runtime() -> Result<tokio::runtime::Runtime, StoreError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("cell-raft")
        .enable_all()
        .build()?)
}

fn wait<T: Send + 'static>(
    runtime: &tokio::runtime::Runtime,
    future: impl Future<Output = T> + Send + 'static,
) -> Result<T, StoreError> {
    let (sender, receiver) = mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = sender.send(future.await);
    });
    receiver
        .recv()
        .map_err(|_| invalid("controller consensus runtime stopped"))
}

impl Group {
    fn start(
        databases: &[(&'static str, PathBuf)],
        log: &Path,
        mode: Mode,
        member: NodeId,
        root: &Path,
    ) -> Result<Self, StoreError> {
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(lock_path(log))?;
        lock.try_lock().map_err(|_| {
            invalid("controller state is already open by another controller process")
        })?;
        let runtime = runtime()?;
        let (databases, log_path, peers) = (
            databases.to_vec(),
            log.to_owned(),
            Peers {
                root: root.to_owned(),
            },
        );
        let raft = wait(&runtime, async move {
            let named: Vec<(&str, &Path)> = databases
                .iter()
                .map(|(name, path)| (*name, path.as_path()))
                .collect();
            let (raft, _) = cell_raft::start_database(
                member,
                &log_path,
                &named,
                peers,
                Timing {
                    heartbeat_millis: 50,
                    election_millis: 150,
                    snapshot_entries: SNAPSHOT_ENTRIES,
                },
            )
            .await?;
            let sole = || {
                let voters: Vec<_> = raft
                    .metrics()
                    .borrow()
                    .membership_config
                    .membership()
                    .voter_ids()
                    .collect();
                voters == [member]
            };
            match mode {
                Mode::Fresh => {
                    cell_raft::initialize(
                        &raft,
                        BTreeMap::from([(member, BasicNode::new("local"))]),
                    )
                    .await?;
                }
                Mode::Existing if sole() => {
                    raft.trigger()
                        .elect()
                        .await
                        .map_err(std::io::Error::other)?;
                }
                // Other voters elect a leader; a joining member waits for one.
                Mode::Existing | Mode::Joining => return Ok::<_, std::io::Error>(raft),
            }
            raft.wait(Some(STARTUP))
                .current_leader(member, "controller leadership")
                .await
                .map_err(std::io::Error::other)?;
            // Apply every committed change before the controller serves reads.
            raft.ensure_linearizable()
                .await
                .map_err(std::io::Error::other)?;
            Ok::<_, std::io::Error>(raft)
        })??;
        Ok(Self {
            runtime: Some(runtime),
            raft,
            _lock: lock,
        })
    }

    fn run<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| invalid("controller consensus runtime stopped"))?;
        wait(runtime, future)
    }

    /// `Ok(None)` when this member is not the leader, so the change certainly
    /// was not accepted.
    fn propose(&self, database: &str, changeset: &[u8]) -> Result<Option<()>, StoreError> {
        let raft = self.raft.clone();
        let command = changeset_command(database, changeset);
        match self.run(async move { cell_raft::propose(&raft, command).await })? {
            Ok(_) => Ok(Some(())),
            Err(error) if cell_raft::rejected_as_follower(&error) => Ok(None),
            Err(error) => Err(invalid(format!(
                "controller change was not accepted: {error}"
            ))),
        }
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        let raft = self.raft.clone();
        let _ = self.run(async move { raft.shutdown().await });
        // Wait for every task, and the database connections it holds, to end
        // before the files can be reopened. A helper thread may block even when
        // this store is dropped inside another runtime.
        if let Some(runtime) = self.runtime.take() {
            let _ = std::thread::spawn(move || runtime.shutdown_timeout(STARTUP)).join();
        }
    }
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
        let metrics = self.group.raft.metrics();
        let metrics = metrics.borrow();
        metrics.current_leader == Some(self.member) && metrics.state == ServerState::Leader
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
    let log = journal_path(path);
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

/// Reads use the local database; every mutation is accepted through Raft.
pub(crate) struct Connection {
    projection: Sqlite,
    shared: Arc<Shared>,
    database: &'static str,
    permit: Arc<AtomicBool>,
}

fn history(projection: &Sqlite) -> Result<Option<AuthorityEpoch>, StoreError> {
    let exists: bool = projection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [HISTORY_TABLE],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    projection
        .query_row(
            &format!("SELECT epoch FROM {HISTORY_TABLE} WHERE id=1"),
            [],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|value| AuthorityEpoch::from_record(&value))
        .transpose()
}

impl Connection {
    pub(crate) fn epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        Ok(self.shared.epoch.clone())
    }

    pub(super) fn status(&self) -> Status {
        let metrics = self.shared.group.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        Status {
            member: metrics.id,
            role: format!("{:?}", metrics.state).to_lowercase(),
            term: metrics.current_term,
            leader: metrics.current_leader,
            voters: membership.voter_ids().collect(),
            learners: membership.learner_ids().collect(),
            last_log: metrics.last_log_index,
            applied: metrics.last_applied.map(|log_id| log_id.index),
            snapshot: metrics.snapshot.map(|log_id| log_id.index),
        }
    }

    /// Open the controller database of the group for `path`.
    pub(super) fn open(path: &Path) -> Result<Self, StoreError> {
        let mut connection = Self::open_named(path, CONTROLLER)?;
        if history(&connection.projection)?.is_none() && connection.leader() {
            let epoch = connection.shared.epoch.0.to_string();
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute(
                &format!("INSERT OR IGNORE INTO {HISTORY_TABLE}(id,epoch) VALUES(1,?1)"),
                [epoch],
            )?;
            transaction.commit()?;
        }
        Ok(connection)
    }

    /// Whether this member currently leads the group and may accept changes.
    pub(crate) fn leader(&self) -> bool {
        self.shared.leader()
    }

    /// Address of the current leader, if known and not this member.
    pub(crate) fn leader_address(&self) -> Option<String> {
        self.shared.leader_address()
    }

    /// A handle that observes this group's leadership without a connection.
    pub(crate) fn leadership(&self) -> Leadership {
        Leadership(Arc::clone(&self.shared))
    }

    fn change(&self, change: ChangeMembers<NodeId, BasicNode>) -> Result<(), StoreError> {
        let raft = self.shared.group.raft.clone();
        self.shared
            .group
            .run(async move { raft.change_membership(change, true).await })?
            .map(|_| ())
            .map_err(|error| invalid(format!("controller membership change failed: {error}")))
    }

    /// Publish the address other controllers use to reach this member.
    pub(crate) fn set_address(&self, address: &str) -> Result<(), StoreError> {
        let current = self
            .shared
            .group
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .get_node(&self.shared.member)
            .map(|node| node.addr.clone());
        if current.as_deref() == Some(address) {
            return Ok(());
        }
        self.change(ChangeMembers::SetNodes(BTreeMap::from([(
            self.shared.member,
            BasicNode::new(address),
        )])))
    }

    /// Add a controller as a learner that receives state but does not vote.
    pub(crate) fn add_learner(&self, member: NodeId, address: &str) -> Result<(), StoreError> {
        self.change(ChangeMembers::AddNodes(BTreeMap::from([(
            member,
            BasicNode::new(address),
        )])))
    }

    /// Promote learners that have caught up with the leader's log to voters.
    pub(crate) fn promote_caught_up(&self) -> Result<Vec<NodeId>, StoreError> {
        let metrics = self.shared.group.raft.metrics().borrow().clone();
        let Some(replication) = &metrics.replication else {
            return Ok(Vec::new());
        };
        let last = metrics.last_log_index.unwrap_or(0);
        let ready: BTreeSet<NodeId> = metrics
            .membership_config
            .membership()
            .learner_ids()
            .filter(|learner| {
                replication
                    .get(learner)
                    .and_then(|matched| *matched)
                    .is_some_and(|matched| matched.index + 1 >= last)
            })
            .collect();
        if ready.is_empty() {
            return Ok(Vec::new());
        }
        self.change(ChangeMembers::AddVoterIds(ready.clone()))?;
        Ok(ready.into_iter().collect())
    }

    /// Remove a controller from the group through joint consensus.
    pub(crate) fn remove_member(&self, member: NodeId) -> Result<(), StoreError> {
        let voters: BTreeSet<NodeId> = self
            .shared
            .group
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        if voters.contains(&member) {
            self.change(ChangeMembers::RemoveVoters(BTreeSet::from([member])))?;
        }
        self.change(ChangeMembers::RemoveNodes(BTreeSet::from([member])))
    }

    /// Open the replicated cluster registry of the controller at `controller`.
    pub(crate) fn open_registry(controller: &Path) -> Result<Self, StoreError> {
        Self::open_named(controller, REGISTRY)
    }

    fn open_named(path: &Path, database: &'static str) -> Result<Self, StoreError> {
        let shared = shared(path)?;
        let projection = super::open_version(&shared.paths[database], versions::STATE)?;
        let permit = Arc::new(AtomicBool::new(false));
        let allowed = Arc::clone(&permit);
        let failed = Arc::clone(&shared.poisoned);
        projection.authorizer(Some(move |context: AuthContext<'_>| {
            if failed.load(Ordering::Relaxed)
                || (!allowed.load(Ordering::Relaxed)
                    && matches!(
                        context.action,
                        AuthAction::Insert { .. }
                            | AuthAction::Update { .. }
                            | AuthAction::Delete { .. }
                    ))
            {
                Authorization::Deny
            } else {
                Authorization::Allow
            }
        }))?;
        Ok(Self {
            projection,
            shared,
            database,
            permit,
        })
    }

    pub(crate) fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>, StoreError> {
        let permit = MutationPermit::new(&self.permit);
        let mut session = Session::new(&self.projection)?;
        let tables = self
            .projection
            .prepare(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name<>?1",
            )?
            .query_map([APPLIED_TABLE], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for table in tables {
            session.attach(Some(table.as_str()))?;
        }
        let writer = self.shared.writers[self.database]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let transaction = rusqlite::Transaction::new_unchecked(&self.projection, behavior)?;
        Ok(Transaction {
            transaction,
            session,
            shared: &self.shared,
            database: self.database,
            projection: &self.projection,
            _permit: permit,
            _writer: writer,
        })
    }

    pub(crate) fn transaction(&mut self) -> Result<Transaction<'_>, StoreError> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    // Damaged-state fixtures deliberately bypass consensus.
    // These methods do not exist in a production build.
    #[cfg(test)]
    pub(crate) fn execute<P: rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> rusqlite::Result<usize> {
        let _permit = MutationPermit::new(&self.permit);
        self.projection.execute(sql, params)
    }

    #[cfg(test)]
    pub(crate) fn execute_batch(&self, sql: &str) -> rusqlite::Result<()> {
        let _permit = MutationPermit::new(&self.permit);
        self.projection.execute_batch(sql)
    }
}

struct MutationPermit {
    flag: Arc<AtomicBool>,
    previous: bool,
}

impl MutationPermit {
    fn new(flag: &Arc<AtomicBool>) -> Self {
        Self {
            previous: flag.swap(true, Ordering::Relaxed),
            flag: Arc::clone(flag),
        }
    }
}

impl Drop for MutationPermit {
    fn drop(&mut self) {
        self.flag.store(self.previous, Ordering::Relaxed);
    }
}

impl Deref for Connection {
    type Target = Sqlite;
    fn deref(&self) -> &Self::Target {
        &self.projection
    }
}

pub(crate) struct Transaction<'a> {
    transaction: rusqlite::Transaction<'a>,
    session: Session<'a>,
    shared: &'a Shared,
    database: &'static str,
    projection: &'a Sqlite,
    _permit: MutationPermit,
    // Held until the changeset is applied, so no writer starts from older state.
    _writer: MutexGuard<'a, ()>,
}

impl Transaction<'_> {
    pub(crate) fn commit(self) -> Result<(), StoreError> {
        let Self {
            transaction,
            mut session,
            shared,
            database,
            projection,
            _permit,
            _writer,
        } = self;
        let mut payload = Vec::new();
        session.changeset_strm(&mut payload)?;
        drop(session);
        if payload.is_empty() {
            transaction.commit()?;
            return Ok(());
        }
        // The group's state machine applies the accepted changeset through its
        // own connection, so the local transaction must not hold the write lock.
        transaction.rollback()?;
        let outcome = match shared.group.propose(database, &payload) {
            Ok(Some(())) => Ok(()),
            // Only the leader accepts changes; nothing changed, so the
            // caller may retry against the leader.
            Ok(None) => return Err(StoreError::Busy(NOT_LEADER)),
            Err(error) => Err(error),
        };
        if outcome.is_err() {
            // The change may or may not have been accepted. No caller,
            // reconciliation loop, or helper may read possibly stale intent;
            // restart re-applies the committed log.
            shared.poisoned.store(true, Ordering::Relaxed);
            projection.flush_prepared_statement_cache();
        }
        outcome
    }
}

impl<'a> Deref for Transaction<'a> {
    type Target = rusqlite::Transaction<'a>;
    fn deref(&self) -> &Self::Target {
        &self.transaction
    }
}

#[cfg(test)]
mod tests;
