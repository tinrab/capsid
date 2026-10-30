//! Connections to one database of the group, and transactions whose changes
//! are accepted through Raft.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    ops::Deref,
    path::Path,
    sync::{
        Arc, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use rusqlite::{
    Connection as Sqlite, OptionalExtension, TransactionBehavior,
    fallible_streaming_iterator::FallibleStreamingIterator,
    hooks::{Action, AuthAction, AuthContext, Authorization},
    session::{ChangesetIter, Session},
};

use super::{
    AuthorityEpoch, CONTROLLER, HISTORY_TABLE, Leadership, NOT_LEADER, REGISTRY, Shared,
    StoreError, invalid, shared,
};
use crate::{
    controllers::Status,
    domain::LedgerId,
    ledger::Commits,
    store::{authority::group::Proposal, open_version},
    versions,
};
use cell_raft::{APPLIED_TABLE, BasicNode, ChangeMembers, NodeId};

/// Reads use the local database; every mutation is accepted through Raft.
pub(crate) struct Connection {
    pub(super) projection: Sqlite,
    pub(super) shared: Arc<Shared>,
    database: &'static str,
    permit: Arc<AtomicBool>,
}

pub(super) fn history(projection: &Sqlite) -> Result<Option<AuthorityEpoch>, StoreError> {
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

    pub(in crate::store) fn status(&self) -> Status {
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
    pub(in crate::store) fn open(path: &Path) -> Result<Self, StoreError> {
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

    /// Addresses of the other members, the leader's first.
    pub(crate) fn peer_addresses(&self) -> Vec<String> {
        let metrics = self.shared.group.raft.metrics().borrow().clone();
        let mut peers: Vec<_> = metrics
            .membership_config
            .membership()
            .nodes()
            .filter(|(id, _)| **id != self.shared.member)
            .map(|(id, node)| (Some(*id) != metrics.current_leader, node.addr.clone()))
            .collect();
        peers.sort();
        peers.into_iter().map(|(_, address)| address).collect()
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

    /// Open the controller database for reads beside the daemon's store.
    pub(crate) fn open_controller(controller: &Path) -> Result<Self, StoreError> {
        Self::open_named(controller, CONTROLLER)
    }

    fn open_named(path: &Path, database: &'static str) -> Result<Self, StoreError> {
        let shared = shared(path)?;
        let projection = open_version(&shared.paths[database], versions::STATE)?;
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
                "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE
                    'sqlite_%' AND name<>?1",
            )?
            .query_map([APPLIED_TABLE], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for table in tables {
            session.attach(Some(table.as_str()))?;
        }
        let writer = self.shared.writers[self.database]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.shared.settle()?;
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

    /// Appends accepted through this database's group.
    pub(crate) fn ledger_commits(&self) -> Arc<Commits> {
        Arc::clone(&self.shared.commits)
    }

    pub(crate) fn transaction(&mut self) -> Result<Transaction<'_>, StoreError> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    // Damaged-state fixtures deliberately bypass consensus.
    // These methods do not exist in a production build.
    #[cfg(test)]
    pub(crate) fn execute_unreplicated<P: rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> rusqlite::Result<usize> {
        let _permit = MutationPermit::new(&self.permit);
        self.projection.execute(sql, params)
    }

    #[cfg(test)]
    pub(crate) fn execute_batch_unreplicated(&self, sql: &str) -> rusqlite::Result<()> {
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
        let appended = appended_ledgers(&payload)?;
        // The group's state machine applies the accepted changeset through its
        // own connection, so the local transaction must not hold the write lock.
        transaction.rollback()?;
        let outcome = match shared.group.propose(database, &payload) {
            Ok(Proposal::Applied) => Ok(()),
            // Only the leader accepts changes; nothing changed, so the
            // caller may retry against the leader.
            Ok(Proposal::NotLeader) => return Err(StoreError::Busy(NOT_LEADER)),
            Ok(Proposal::Rejected) => {
                return Err(StoreError::Busy(
                    "controller state changed during the transaction; retry",
                ));
            }
            Err(error) => Err(error),
        };
        if outcome.is_ok() {
            for ledger in appended {
                shared.commits.committed(ledger);
            }
        } else {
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

/// Ledgers that a changeset appends entries to.
fn appended_ledgers(payload: &[u8]) -> Result<BTreeSet<LedgerId>, StoreError> {
    let mut input: &[u8] = payload;
    let reader: &mut dyn Read = &mut input;
    let mut changes = ChangesetIter::start_strm(&reader)?;
    let mut ledgers = BTreeSet::new();
    while let Some(change) = changes.next()? {
        let operation = change.op()?;
        if operation.table_name() == "ledger_entries" && operation.code() == Action::SQLITE_INSERT {
            let ledger = change
                .new_value(0)?
                .as_str()
                .map_err(rusqlite::Error::from)?;
            if let Ok(ledger) = ledger.parse() {
                ledgers.insert(ledger);
            }
        }
    }
    Ok(ledgers)
}
