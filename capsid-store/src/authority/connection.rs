use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    ops::Deref,
    sync::{
        Arc, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use capsid_model::LedgerId;
use capsid_protocol::ErrorReport;
use capsid_raft::{BasicNode, ChangeMembers, NodeId, replicated_tables};
use rusqlite::{
    Connection as Sqlite, OptionalExtension, TransactionBehavior,
    hooks::{AuthAction, AuthContext, Authorization},
    session::Session,
};

use crate::authority::{
    Authority, AuthorityEpoch, CONTROLLER, ControllerStatus, HISTORY_TABLE, Leadership, REGISTRY,
    Replica, StoreError,
};
use capsid_database::{clock::Clock, schema};
use crate::{Commits, authority::group::Proposal};

pub struct ReplicatedConnection {
    pub projection: Sqlite,
    pub replica: Arc<Replica>,
    database: &'static str,
    permit: Arc<AtomicBool>,
}

pub(crate) fn history(projection: &Sqlite) -> Result<Option<AuthorityEpoch>, StoreError> {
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

impl ReplicatedConnection {
    pub fn epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        Ok(self.replica.epoch.clone())
    }

    pub fn status(&self) -> ControllerStatus {
        let metrics = self.replica.group.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        ControllerStatus {
            member: metrics.id,
            role: metrics.state.into(),
            term: metrics.current_term,
            leader: metrics.current_leader,
            voters: membership.voter_ids().collect(),
            learners: membership.learner_ids().collect(),
            last_log: metrics.last_log_index,
            applied: metrics.last_applied.map(|log_id| log_id.index),
            snapshot: metrics.snapshot.map(|log_id| log_id.index),
        }
    }

    pub fn open(authority: &Authority) -> Result<Self, StoreError> {
        let mut connection = Self::open_named(authority, CONTROLLER)?;
        if history(&connection.projection)?.is_none() && connection.leader() {
            let epoch = connection.replica.epoch.0.to_string();
            let tx = connection.write()?;
            tx.execute(
                &format!("INSERT OR IGNORE INTO {HISTORY_TABLE} (id, epoch) VALUES (1, ?1)"),
                [epoch],
            )?;
            tx.commit()?;
        }
        Ok(connection)
    }

    pub fn leader(&self) -> bool {
        self.replica.leader()
    }

    pub fn peer_addresses(&self) -> Vec<String> {
        let metrics = self.replica.group.raft.metrics().borrow().clone();
        let mut peers: Vec<_> = metrics
            .membership_config
            .membership()
            .nodes()
            .filter(|(id, _)| **id != self.replica.member)
            .map(|(id, node)| (Some(*id) != metrics.current_leader, node.addr.clone()))
            .collect();
        peers.sort();
        peers.into_iter().map(|(_, address)| address).collect()
    }

    pub fn leadership(&self) -> Leadership {
        Leadership(Arc::clone(&self.replica))
    }

    pub fn authority(&self) -> Authority {
        Authority(Arc::clone(&self.replica))
    }

    fn change(&self, change: ChangeMembers<NodeId, BasicNode>) -> Result<(), StoreError> {
        let raft = self.replica.group.raft.clone();
        self.replica
            .group
            .run(async move { raft.change_membership(change, true).await })?
            .map(|_| ())
            .map_err(|error| {
                StoreError::authority(format!(
                    "controller membership change failed: {}",
                    error.report()
                ))
            })
    }

    pub fn set_address(&self, address: &str) -> Result<(), StoreError> {
        let current = self
            .replica
            .group
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .get_node(&self.replica.member)
            .map(|node| node.addr.clone());
        if current.as_deref() == Some(address) {
            return Ok(());
        }
        self.change(ChangeMembers::SetNodes(BTreeMap::from([(
            self.replica.member,
            BasicNode::new(address),
        )])))
    }

    pub fn add_learner(&self, member: NodeId, address: &str) -> Result<(), StoreError> {
        self.change(ChangeMembers::AddNodes(BTreeMap::from([(
            member,
            BasicNode::new(address),
        )])))
    }

    pub fn promote_caught_up(&self) -> Result<Vec<NodeId>, StoreError> {
        let metrics = self.replica.group.raft.metrics().borrow().clone();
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

    pub fn remove_member(&self, member: NodeId) -> Result<(), StoreError> {
        let voters: BTreeSet<NodeId> = self
            .replica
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

    pub fn open_registry(authority: &Authority) -> Result<Self, StoreError> {
        Self::open_named(authority, REGISTRY)
    }

    pub fn open_controller(authority: &Authority) -> Result<Self, StoreError> {
        Self::open_named(authority, CONTROLLER)
    }

    fn open_named(authority: &Authority, database: &'static str) -> Result<Self, StoreError> {
        let replica = Arc::clone(&authority.0);
        let projection = schema::connect(&replica.paths[database])?;
        let permit = Arc::new(AtomicBool::new(false));
        let allowed = Arc::clone(&permit);
        let failed = Arc::clone(&replica.poisoned);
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
            replica,
            database,
            permit,
        })
    }

    pub fn write(&mut self) -> Result<Transaction<'_>, StoreError> {
        let permit = MutationPermit::new(&self.permit);
        let mut session = Session::new(&self.projection)?;
        for table in replicated_tables(&self.projection)? {
            session.attach(Some(table.as_str()))?;
        }

        let writer = capsid_host::lock(&self.replica.writers[self.database]);
        self.replica.settle()?;
        let transaction =
            rusqlite::Transaction::new_unchecked(&self.projection, TransactionBehavior::Immediate)?;
        Ok(Transaction {
            transaction,
            session,
            replica: &self.replica,
            database: self.database,
            projection: &self.projection,
            appended: RefCell::new(BTreeSet::new()),
            _permit: permit,
            _writer: writer,
        })
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn clock(&self) -> &Clock {
        &self.replica.clock
    }

    pub fn ledger_commits(&self) -> Arc<Commits> {
        Arc::clone(&self.replica.commits)
    }

    pub fn snapshot(&self) -> Result<rusqlite::Transaction<'_>, StoreError> {
        Ok(rusqlite::Transaction::new_unchecked(
            &self.projection,
            TransactionBehavior::Deferred,
        )?)
    }

    // Damaged-state fixtures deliberately bypass consensus.
    // These methods do not exist in a production build.
    #[cfg(any(test, feature = "testing"))]
    pub fn execute_unreplicated<P: rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> rusqlite::Result<usize> {
        let _permit = MutationPermit::new(&self.permit);
        self.projection.execute(sql, params)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn execute_batch_unreplicated(&self, sql: &str) -> rusqlite::Result<()> {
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

impl Deref for ReplicatedConnection {
    type Target = Sqlite;

    fn deref(&self) -> &Self::Target {
        &self.projection
    }
}

pub struct Transaction<'a> {
    transaction: rusqlite::Transaction<'a>,
    session: Session<'a>,
    replica: &'a Replica,
    database: &'static str,
    projection: &'a Sqlite,
    appended: RefCell<BTreeSet<LedgerId>>,
    _permit: MutationPermit,
    // Held until the changeset is applied, so no writer starts from older state.
    _writer: MutexGuard<'a, ()>,
}

impl Transaction<'_> {
    pub fn clock(&self) -> &Clock {
        &self.replica.clock
    }

    pub fn ledger_appended(&self, ledger: LedgerId) {
        self.appended.borrow_mut().insert(ledger);
    }

    pub fn commit(self) -> Result<(), StoreError> {
        let Self {
            transaction,
            mut session,
            replica,
            database,
            projection,
            appended,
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
        let outcome = match replica.group.propose(database, payload) {
            Ok(Proposal::Applied) => Ok(()),
            // Only the leader accepts changes; nothing changed, so the
            // caller may retry against the leader.
            Ok(Proposal::NotLeader) => return Err(StoreError::NotLeader),
            Ok(Proposal::Rejected) => {
                return Err(StoreError::busy(
                    "controller state changed during the transaction; retry",
                ));
            }
            Err(error) => Err(error),
        };
        if outcome.is_ok() {
            for ledger in appended.into_inner() {
                replica.commits.committed(ledger);
            }
        } else {
            // The change may or may not have been accepted. No caller,
            // reconciliation loop, or helper may read possibly stale intent;
            // restart re-applies the committed log.
            replica.poisoned.store(true, Ordering::Relaxed);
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
