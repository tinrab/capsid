use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    ops::Deref,
    sync::{
        Arc, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use capsid_core::{ErrorReport as _, diagnostic, sync};
use capsid_database::{AuthorityEpoch, Result, StoreError, records, schema};
use capsid_raft::{BasicNode, ChangeMembers, MemberId, replicated_tables};
use rusqlite::{
    Connection as Sqlite, TransactionBehavior,
    hooks::{AuthAction, AuthContext, Authorization},
    session::Session,
};

use crate::{
    ControllerStatus,
    commits::Commits,
    database::Database,
    group::Proposal,
    replica::{Authority, Leadership, Replica},
    work,
};

const HISTORY_EXISTS: &str = "
    SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'controller_history')";

const HISTORY_EPOCH: &str = "SELECT epoch FROM controller_history WHERE id = 1";

const INSERT_HISTORY: &str = "INSERT OR IGNORE INTO controller_history (id, epoch) VALUES (1, ?1)";

pub struct ReplicatedConnection {
    pub(crate) projection: Sqlite,
    pub(crate) replica: Arc<Replica>,
    database: Database,
    permit: Arc<AtomicBool>,
}

pub(crate) fn history(projection: &Sqlite) -> Result<Option<AuthorityEpoch>> {
    if !records::exists(projection, HISTORY_EXISTS, [])? {
        return Ok(None);
    }
    records::value(projection, HISTORY_EPOCH, [])
}

impl ReplicatedConnection {
    pub fn epoch(&self) -> &AuthorityEpoch {
        &self.replica.epoch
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

    pub fn open_controller(authority: &Authority) -> Result<Self> {
        let mut connection = Self::open_named(authority, Database::Controller)?;
        if history(&connection.projection)?.is_none() && connection.leader() {
            let epoch = connection.replica.epoch.clone();
            let tx = connection.write()?;
            records::execute(&tx, INSERT_HISTORY, [epoch])?;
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

    // The address other controllers reach this one at.
    pub fn own_address(&self) -> Option<String> {
        let metrics = self.replica.group.raft.metrics().borrow().clone();
        metrics
            .membership_config
            .membership()
            .nodes()
            .find(|(id, _)| **id == self.replica.member)
            .map(|(_, node)| node.addr.clone())
    }

    pub fn leadership(&self) -> Leadership {
        Leadership(Arc::clone(&self.replica))
    }

    pub fn authority(&self) -> Authority {
        Authority(Arc::clone(&self.replica))
    }

    fn change(&self, change: ChangeMembers<MemberId, BasicNode>) -> Result<()> {
        let raft = self.replica.group.raft.clone();
        self.replica
            .group
            .run(async move { raft.change_membership(change, true).await })?
            .map_err(capsid_raft::Error::from)?;
        Ok(())
    }

    pub fn set_address(&self, address: &str) -> Result<()> {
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

    pub fn add_learner(&self, member: MemberId, address: &str) -> Result<()> {
        self.change(ChangeMembers::AddNodes(BTreeMap::from([(
            member,
            BasicNode::new(address),
        )])))
    }

    pub fn promote_caught_up(&self) -> Result<Vec<MemberId>> {
        let metrics = self.replica.group.raft.metrics().borrow().clone();
        let Some(replication) = &metrics.replication else {
            return Ok(Vec::new());
        };
        let last = metrics.last_log_index.unwrap_or(0);
        let ready: BTreeSet<MemberId> = metrics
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

    pub fn remove_member(&self, member: MemberId) -> Result<()> {
        let voters: BTreeSet<MemberId> = self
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

    pub fn open_registry(authority: &Authority) -> Result<Self> {
        Self::open_named(authority, Database::Registry)
    }

    fn open_named(authority: &Authority, database: Database) -> Result<Self> {
        let replica = Arc::clone(&authority.0);
        let projection = schema::connect(&replica.paths[&database])?;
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

    pub fn write(&mut self) -> Result<Transaction<'_>> {
        let permit = MutationPermit::new(&self.permit);
        let mut session = Session::new(&self.projection)?;
        let tables = replicated_tables(&self.projection)?;
        for table in tables {
            session.attach(Some(table.as_str()))?;
        }

        let writer = sync::lock(&self.replica.writers[&self.database]);
        self.replica.settle()?;
        let transaction =
            rusqlite::Transaction::new_unchecked(&self.projection, TransactionBehavior::Immediate)?;
        Ok(Transaction {
            transaction,
            session,
            replica: &self.replica,
            database: self.database,
            projection: &self.projection,
            secrets: Cell::new(false),
            _permit: permit,
            _writer: writer,
        })
    }

    pub fn commits(&self) -> Arc<Commits> {
        Arc::clone(&self.replica.commits)
    }

    pub fn snapshot(&self) -> Result<rusqlite::Transaction<'_>> {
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
    database: Database,
    projection: &'a Sqlite,
    secrets: Cell<bool>,
    _permit: MutationPermit,
    // Held until the changeset is applied, so no writer starts from older state.
    _writer: MutexGuard<'a, ()>,
}

impl Transaction<'_> {
    pub fn secret_changed(&self) {
        self.secrets.set(true);
    }

    pub fn commit(self) -> Result<()> {
        let Self {
            transaction,
            mut session,
            replica,
            database,
            projection,
            secrets,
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
        let changeset = payload.clone();
        let outcome = match replica.group.propose(database.as_str(), payload) {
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
            replica.commits.changed();
            if database == Database::Controller
                && let Err(error) = work::publish(projection, &replica.commits, &changeset)
            {
                diagnostic::error!("changes for workers: {}", error.report());
                replica.commits.forget();
            }

            if secrets.get() {
                replica.commits.secret_changed();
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
