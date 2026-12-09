mod agent;
mod binding;
mod execution;
mod management;
mod node;
#[cfg(test)]
mod testing;
mod volumes;

use std::{num::NonZeroU64, path::Path};

use capsid_database::{AuthorityEpoch, Result, StoreError, records, schema, sql::Transactions};
use capsid_model::{AttemptId, InstanceId, worker::WorkerRecord};
use rusqlite::{Connection, OptionalExtension, params};

pub use agent::StartedAgent;
pub use binding::check_controller_binding;
pub use node::{check_enrollment_state, check_worker_cluster, cluster_worker};
pub use volumes::compatible;

const SCHEMA: &str = include_str!("journal.sql");

const FORGET_REMOVED: &str = "
    DELETE FROM attempts
    WHERE id = ?1 AND json_extract(record, '$.cleanup') = 'resources_removed'";

const ATTEMPT: &str = "SELECT record FROM attempts WHERE id = ?1";

const ATTEMPTS: &str = "SELECT record FROM attempts ORDER BY id";

const KEYED_ATTEMPTS: &str = "SELECT id, record FROM attempts";

const PUT_ATTEMPT: &str = "
    INSERT INTO attempts (id, record) VALUES (?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const RETIRE_ATTEMPT: &str = "INSERT OR IGNORE INTO execution_retired_attempts VALUES (?1, ?2)";

const AUTHORITY: &str = "SELECT epoch FROM controller_authority WHERE id = 1";

const BIND_AUTHORITY: &str =
    "UPDATE controller_authority SET epoch = ?1 WHERE id = 1 AND epoch IS NULL";

pub(crate) fn validate(connection: &Connection) -> Result<Option<AuthorityEpoch>> {
    let epoch = authority(connection)?;
    node::find_identity(connection)?;
    node::get_cluster(connection)?;
    node::find_role(connection)?;
    agent::find_state(connection)?;
    execution::get_receipt(connection)?;
    management::check_worker_tables(connection)?;
    volumes::check(connection)?;
    Ok(epoch)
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

    pub fn bind_authority(&mut self, epoch: &AuthorityEpoch) -> Result<()> {
        let tx = self.connection.write()?;
        if node::get_cluster(&tx)?.is_some() {
            return Err(StoreError::conflict(
                "cluster-worker ownership cannot become standalone controller ownership",
            ));
        }

        match authority(&tx)? {
            Some(existing) if existing != *epoch => {
                return Err(StoreError::authority(
                    "bound controller authority differs from worker journal",
                ));
            }
            Some(_) => {}
            None => {
                records::execute(&tx, BIND_AUTHORITY, [epoch])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn put(&mut self, record: &WorkerRecord) -> Result<()> {
        let tx = self.connection.write()?;
        let bytes = records::encode(record)?;
        let previous: Option<String> = records::value(&tx, ATTEMPT, [record.attempt])?;
        if previous.as_ref() == Some(&bytes) {
            return Ok(());
        }

        records::execute(&tx, PUT_ATTEMPT, params![record.attempt, bytes])?;
        execution::ownership_changed(&tx, record)?;
        tx.commit()?;
        Ok(())
    }

    pub fn get(&self, id: AttemptId) -> Result<Option<WorkerRecord>> {
        get_attempt(&self.connection, id)
    }

    pub fn list(&self) -> Result<Vec<WorkerRecord>> {
        records::list(&self.connection, ATTEMPTS, [])
    }
}

// The attempts of a stopped worker, for recovery.
pub fn offline_attempts(path: &Path) -> Result<Vec<WorkerRecord>> {
    let connection = schema::open_offline(path)?;
    records::keyed(&connection, KEYED_ATTEMPTS, |record: &WorkerRecord| {
        record.attempt
    })
}

pub(crate) fn get_attempt(connection: &Connection, id: AttemptId) -> Result<Option<WorkerRecord>> {
    records::get(connection, ATTEMPT, [id])
}

pub(crate) fn forget_removed(connection: &Connection, id: AttemptId) -> Result<()> {
    records::execute(connection, FORGET_REMOVED, [id])?;
    Ok(())
}

// An attempt the journal no longer runs keeps its identity, so a later
// command cannot hand the same attempt to another instance.
pub(crate) fn retire_attempt(
    connection: &Connection,
    attempt: AttemptId,
    instance: InstanceId,
) -> Result<()> {
    records::execute(connection, RETIRE_ATTEMPT, params![attempt, instance])?;
    Ok(())
}

// The value after `current` in a counter the journal stores as an SQLite
// integer.
pub(crate) fn next(current: u64, counter: &str) -> Result<NonZeroU64> {
    let next = records::next_sequence(current, counter)?;
    NonZeroU64::new(next).ok_or_else(|| StoreError::quota_exceeded(format!("{counter} exhausted")))
}

pub(crate) fn authority(connection: &Connection) -> Result<Option<AuthorityEpoch>> {
    let missing = || StoreError::authority("worker authority binding is missing");
    connection
        .query_row(AUTHORITY, [], |row| row.get::<_, Option<String>>(0))
        .optional()
        .map_err(|_| missing())?
        .ok_or_else(missing)?
        .map(|value| value.parse())
        .transpose()
}

#[cfg(test)]
mod tests;
