use std::{
    collections::BTreeMap,
    future, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use capsid_database::{Result, StoreError, schema, sql::Transactions};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_identity::Signatory;
use capsid_model::AuthorityEpoch;
use capsid_raft::{LogStore, MemberId, Request, Response, applied_index};
use rusqlite::Connection as Sqlite;
use tokio::sync::watch;

use crate::{
    commits::Commits,
    connection::history,
    database::Database,
    fence::{Fence, Fenced, FencedPeers, Peers, replaced},
    group::{Group, Mode},
    log::{
        EPOCH_LABEL, ERA_LABEL, JOINING_LABEL, MEMBER_LABEL, label, log_path, number, regular,
        replaced_path,
    },
};

pub const FIRST_MEMBER: MemberId = 1;

pub(crate) struct Replica {
    pub(crate) member: MemberId,

    pub(crate) group: Group,

    pub(crate) epoch: AuthorityEpoch,

    pub(crate) fence: Arc<Fence>,

    pub(crate) paths: BTreeMap<Database, PathBuf>,

    pub(crate) writers: BTreeMap<Database, Mutex<()>>,

    // Set once a write may or may not have been accepted, after which this
    // replica's databases can't be trusted until the process starts again.
    pub(crate) poisoned: watch::Sender<bool>,

    pub(crate) commits: Arc<Commits>,

    pub(crate) signatory: Arc<Signatory>,

    pub(crate) keyring: Keyring,

    _ephemeral: Option<tempfile::TempDir>,
}

// What a replica without other controllers has: a test store or an offline tool.
#[derive(Clone, Copy)]
struct Isolated;

impl Peers for Isolated {
    fn call(
        &self,
        _address: &str,
        _request: Fenced<Request>,
    ) -> impl Future<Output = io::Result<Fenced<Response>>> + Send {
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
    pub fn start(path: &Path, peers: impl Peers) -> Result<Self> {
        Ok(Self(Arc::new(start(path, None, peers)?)))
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

    // What this controller signs vouchers with.
    pub fn signatory(&self) -> Arc<Signatory> {
        Arc::clone(&self.0.signatory)
    }

    // This controller's handle of the cluster's keyring.
    pub fn keyring(&self) -> Keyring {
        self.0.keyring.clone()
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

    // Returns once a restored or rebuilt cluster took the place of this
    // controller's group, which `check_replaced` refuses.
    pub async fn replaced(&self) {
        self.0.fence.replaced().await;
    }

    pub fn check_replaced(&self) -> Result<()> {
        if self.0.fence.is_replaced() {
            return Err(replaced());
        }
        Ok(())
    }

    pub fn era(&self) -> u64 {
        self.0.fence.era()
    }

    // Answers another controller, unless it belongs to another era.
    pub async fn serve_raft(&self, request: Fenced<Request>) -> Result<Fenced<Response>> {
        let answer = match self.0.fence.open(request)? {
            Some(request) => Some(capsid_raft::serve(&self.0.group.raft, request).await),
            None => None,
        };
        Ok(Fenced {
            era: self.era(),
            message: answer,
        })
    }
}

impl Replica {
    #[cfg(test)]
    pub(crate) fn purged_index(&self) -> Option<u64> {
        self.group.metrics().purged.map(|log_id| log_id.index)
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
        let leader = self.group.metrics().current_leader?;
        (leader != self.member).then_some(leader)
    }

    fn leader_address(&self) -> Option<String> {
        self.group.address(self.leader_member()?)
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

fn start(path: &Path, ephemeral: Option<tempfile::TempDir>, peers: impl Peers) -> Result<Replica> {
    let marker = replaced_path(path);
    if regular(&marker)? {
        return Err(replaced());
    }

    let log = log_path(path);
    let fresh = !regular(&log)?;
    let (member, era, joining) = if fresh {
        (FIRST_MEMBER, 0, false)
    } else {
        let labels = LogStore::open(&log)?;
        (
            number(&labels, MEMBER_LABEL)?.unwrap_or(FIRST_MEMBER),
            number(&labels, ERA_LABEL)?.unwrap_or(0),
            labels.label(JOINING_LABEL)?.is_some(),
        )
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
        let epoch = AuthorityEpoch::new();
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
    let fence = Arc::new(Fence::new(era, marker));
    let transport = FencedPeers {
        peers,
        fence: Arc::clone(&fence),
    };
    let group = Group::start(&databases, &log, mode, member, transport)?;
    if mode == Mode::Joining {
        // Once started, the member restarts from its own log like any other.
        LogStore::open(&log)?.remove_label(JOINING_LABEL)?;
    }
    Ok(Replica {
        member,
        group,
        epoch,
        fence,
        writers: paths
            .keys()
            .map(|database| (*database, Mutex::new(())))
            .collect(),
        paths,
        poisoned: watch::Sender::new(false),
        commits: Arc::default(),
        signatory: Arc::default(),
        keyring: Keyring::default(),
        _ephemeral: ephemeral,
    })
}
