//! Standalone worker journal and controller-authority binding.

use super::{
    AuthorityEpoch, StoreError, agent, execution, management, node, open_version, volumes,
    worker_authority,
};
use crate::{
    domain::{AttemptId, WorkerRecord},
    versions,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::path::Path;

/// Worker-local execution journal. It remains readable without the controller DB.
pub struct WorkerJournal {
    pub(super) connection: Connection,
}

impl WorkerJournal {
    /// Drop only a record whose resource deletion is already durable.
    pub(crate) fn forget_removed(&mut self, id: AttemptId) -> Result<(), StoreError> {
        self.connection.execute(
            "DELETE FROM attempts WHERE id=?1 AND
                json_extract(record,'$.cleanup')='resources_removed'",
            [id.to_string()],
        )?;
        Ok(())
    }
    /// Open or initialize a separate local journal database.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let mut connection = open_version(path, versions::STATE)?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: u32 =
            transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == 0 {
            transaction.execute_batch(
                "
                CREATE TABLE attempts (id TEXT PRIMARY KEY, record TEXT NOT NULL);
                CREATE TABLE controller_authority(id INTEGER PRIMARY KEY CHECK(id=1),epoch TEXT);
                INSERT INTO controller_authority(id,epoch) VALUES(1,NULL);",
            )?;
            node::initialize(&transaction)?;
            agent::initialize(&transaction)?;
            execution::initialize(&transaction)?;
            management::initialize_worker(&transaction)?;
            volumes::initialize(&transaction)?;
            transaction.pragma_update(None, "user_version", versions::STATE)?;
        }
        transaction.commit()?;
        worker_authority(&connection)?;
        node::read_identity(&connection)?;
        node::read_cluster(&connection)?;
        node::read_role(&connection)?;
        agent::read(&connection)?;
        execution::read(&connection)?;
        management::check_worker_tables(&connection)?;
        volumes::check(&connection)?;
        Ok(Self { connection })
    }

    pub(crate) fn bind_authority(&mut self, epoch: &AuthorityEpoch) -> Result<(), StoreError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if node::read_cluster(&transaction)?.is_some() {
            return Err(StoreError::Conflict(
                "cluster-worker ownership cannot become standalone controller ownership".into(),
            ));
        }
        match worker_authority(&transaction)? {
            Some(existing) if existing != *epoch => {
                return Err(StoreError::Authority(
                    "bound controller authority differs from worker journal".to_owned(),
                ));
            }
            Some(_) => {}
            None => {
                transaction.execute(
                    "UPDATE controller_authority SET epoch=?1 WHERE id=1 AND epoch IS NULL",
                    [epoch.0.to_string()],
                )?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Persist the owned-resource record before allocation or a changed observation.
    pub fn save(&mut self, record: &WorkerRecord) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bytes = serde_json::to_string(record)?;
        let previous: Option<String> = tx
            .query_row(
                "SELECT record FROM attempts WHERE id=?1",
                [record.attempt.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        if previous.as_ref() == Some(&bytes) {
            return Ok(());
        }
        tx.execute(
            "INSERT INTO attempts (id, record) VALUES (?1, ?2) ON CONFLICT(id) DO
            UPDATE SET record=excluded.record",
            params![record.attempt.to_string(), bytes],
        )?;
        execution::ownership_changed(&tx, record)?;
        tx.commit()?;
        Ok(())
    }

    /// Read the resources and identity known for an attempt.
    pub fn get(&self, id: AttemptId) -> Result<Option<WorkerRecord>, StoreError> {
        let record = self
            .connection
            .query_row(
                "SELECT record FROM attempts WHERE id=?1",
                [id.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record
            .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
            .transpose()
    }

    /// Enumerate execution records for recovery, including pending cleanup.
    pub fn list(&self) -> Result<Vec<WorkerRecord>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM attempts ORDER BY id")?;
        let records = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        records
            .into_iter()
            .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
            .collect()
    }
}
