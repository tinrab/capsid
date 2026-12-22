mod agent;
mod execution;
#[cfg(test)]
mod fixture;
mod gpu;
mod held;
mod management;
mod node;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod volumes;

use std::{num::NonZeroU64, path::Path};

use capsid_database::{Result, StoreError, records, schema, sql::Transactions};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, NodeId,
    time::UnixMillis,
    worker::{CleanupState, WorkerRecord},
};
use rusqlite::{Connection, params};

pub use agent::StartedAgent;
pub use gpu::{Assigning, Holding};
pub use node::{check_enrollment_state, check_worker_cluster};
pub use volumes::compatible;

const SCHEMA: &str = include_str!("journal.sql");

const DELETE_REMOVED_ATTEMPT: &str = "
    DELETE FROM attempts
    WHERE id = ?1 AND json_extract(record, '$.cleanup') = 'resources_removed'";

const ATTEMPT_BY_ID: &str = "SELECT record FROM attempts WHERE id = ?1";

const LIST_ATTEMPTS: &str = "SELECT record FROM attempts ORDER BY id";

const LIST_KEYED_ATTEMPTS: &str = "SELECT id, record FROM attempts";

const PUT_ATTEMPT: &str = "
    INSERT INTO attempts (id, record, held_from, held_seen) VALUES (?1, ?2, ?3, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const IS_RETIRED: &str =
    "SELECT EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt = ?1)";

const INSERT_RETIRED_ATTEMPT: &str = "
    INSERT OR IGNORE INTO execution_retired_attempts (attempt, instance) VALUES (?1, ?2)";

fn validate(connection: &Connection) -> Result<()> {
    node::find_identity(connection)?;
    node::get_cluster(connection)?;
    node::find_role(connection)?;
    agent::find_state(connection)?;
    execution::get_receipt(connection)?;
    management::check_worker_tables(connection)?;
    volumes::check(connection)
}

// Refuses a damaged journal before anything opens it for writing, which would
// create the tables it lost again.
pub fn check_journal(root: &StateRoot) -> Result<()> {
    match schema::open_read_only(&root.worker_db())? {
        Some(connection) => validate(&connection),
        None => Ok(()),
    }
}

pub struct WorkerJournal {
    // Public so tests in other crates can damage a journal on purpose.
    pub connection: Connection,
}

impl WorkerJournal {
    pub fn forget_removed(&mut self, id: AttemptId) -> Result<()> {
        forget_removed(&self.connection, id)
    }

    pub fn open(path: &Path) -> Result<Self> {
        let connection = schema::open_with(path, SCHEMA, node::create_identity)?;
        validate(&connection)?;
        Ok(Self { connection })
    }

    pub fn put_attempt(&mut self, record: &WorkerRecord, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let bytes = records::encode(record)?;
        let previous: Option<String> = records::value(&tx, ATTEMPT_BY_ID, [record.attempt])?;
        if previous.as_ref() == Some(&bytes) {
            return Ok(());
        }

        // A command that brought the instance back meanwhile has forgotten it,
        // and a record of it would have no owner.
        if previous.is_none() && records::exists(&tx, IS_RETIRED, [record.attempt])? {
            return Err(StoreError::conflict("the attempt was retired"));
        }

        // An attempt holds its resources from its first record until its end is
        // confirmed.
        let holds = record.cleanup == CleanupState::Pending;
        let from = holds.then_some(now);
        records::execute(&tx, PUT_ATTEMPT, params![record.attempt, bytes, from])?;
        if !holds {
            held::release(&tx, record.attempt, now)?;
        }

        execution::ownership_changed(&tx, record)?;
        Ok(tx.commit()?)
    }

    pub fn get_attempt(&self, id: AttemptId) -> Result<Option<WorkerRecord>> {
        get_attempt(&self.connection, id)
    }

    pub fn list_attempts(&self) -> Result<Vec<WorkerRecord>> {
        records::list(&self.connection, LIST_ATTEMPTS, [])
    }
}

// The node ID of a stopped host, for recovery.
pub fn offline_node(path: &Path) -> Result<NodeId> {
    node::find_identity(&schema::open_offline(path)?)
}

// The attempts of a stopped worker, for recovery.
pub fn offline_attempts(path: &Path) -> Result<Vec<WorkerRecord>> {
    let connection = schema::open_offline(path)?;
    records::keyed(&connection, LIST_KEYED_ATTEMPTS, |record: &WorkerRecord| {
        record.attempt
    })
}

pub(crate) fn get_attempt(connection: &Connection, id: AttemptId) -> Result<Option<WorkerRecord>> {
    records::get(connection, ATTEMPT_BY_ID, [id])
}

pub(crate) fn forget_removed(connection: &Connection, id: AttemptId) -> Result<()> {
    records::execute(connection, DELETE_REMOVED_ATTEMPT, [id])?;
    Ok(())
}

// An attempt the journal no longer runs keeps its identity, so a later
// command cannot hand the same attempt to another instance.
pub(crate) fn retire_attempt(
    connection: &Connection,
    attempt: AttemptId,
    instance: InstanceId,
) -> Result<()> {
    records::execute(
        connection,
        INSERT_RETIRED_ATTEMPT,
        params![attempt, instance],
    )?;
    Ok(())
}

// The value after `current` in a counter the journal stores as an SQLite
// integer.
pub(crate) fn next(current: u64, counter: &str) -> Result<NonZeroU64> {
    let next = records::next_sequence(current, counter)?;
    NonZeroU64::new(next).ok_or_else(|| StoreError::quota_exceeded(format!("{counter} exhausted")))
}

#[cfg(test)]
mod tests;
