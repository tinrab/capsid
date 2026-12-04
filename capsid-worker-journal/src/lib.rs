pub mod agent;
pub mod execution;
pub mod management;
pub mod node;
pub mod volumes;

use std::path::Path;

use capsid_model::{AttemptId, worker::WorkerRecord};
pub use node::{check_enrollment_state, check_worker_cluster, cluster_worker};
use rusqlite::{Connection, OptionalExtension, params};

use capsid_database::{
    AuthorityEpoch, StoreError, records,
    schema::{self, Database},
    sql::Transactions,
};

pub const HISTORY_CAPACITY: usize = 16;

pub const COLLECTION_BATCH: usize = 8;

const FORGET_REMOVED: &str = "
    DELETE FROM attempts
    WHERE id = ?1 AND json_extract(record, '$.cleanup') = 'resources_removed'";

const ATTEMPT: &str = "SELECT record FROM attempts WHERE id = ?1";

const UPSERT_ATTEMPT: &str = "
    INSERT INTO attempts (id, record) VALUES (?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

pub fn validate(connection: &Connection) -> Result<Option<AuthorityEpoch>, StoreError> {
    let epoch = authority(connection)?;
    node::read_identity(connection)?;
    node::read_cluster(connection)?;
    node::read_role(connection)?;
    agent::read(connection)?;
    execution::read(connection)?;
    management::check_worker_tables(connection)?;
    volumes::check(connection)?;
    Ok(epoch)
}

pub struct WorkerJournal {
    pub connection: Connection,
}

impl WorkerJournal {
    pub fn forget_removed(&mut self, id: AttemptId) -> Result<(), StoreError> {
        self.connection.execute(FORGET_REMOVED, [id])?;
        Ok(())
    }

    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let mut connection = schema::connect(path)?;
        let tx = connection.write()?;
        if schema::version(&tx)? == 0 {
            schema::create(&tx, Database::Worker)?;
            node::create_identity(&tx)?;
        }

        tx.commit()?;
        validate(&connection)?;
        Ok(Self { connection })
    }

    pub fn bind_authority(&mut self, epoch: &AuthorityEpoch) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        if node::read_cluster(&tx)?.is_some() {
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
                tx.execute(
                    "UPDATE controller_authority SET epoch = ?1 WHERE id = 1 AND epoch IS NULL",
                    [epoch.to_string()],
                )?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn put(&mut self, record: &WorkerRecord) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let bytes = records::encode(record)?;
        let previous: Option<String> = tx
            .query_row(ATTEMPT, [record.attempt], |row| row.get(0))
            .optional()?;
        if previous.as_ref() == Some(&bytes) {
            return Ok(());
        }

        tx.execute(UPSERT_ATTEMPT, params![record.attempt, bytes])?;
        execution::ownership_changed(&tx, record)?;
        tx.commit()?;
        Ok(())
    }

    pub fn get(&self, id: AttemptId) -> Result<Option<WorkerRecord>, StoreError> {
        records::get(&self.connection, ATTEMPT, [id])
    }

    pub fn list(&self) -> Result<Vec<WorkerRecord>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM attempts ORDER BY id",
            [],
        )
    }
}

pub fn authority(connection: &Connection) -> Result<Option<AuthorityEpoch>, StoreError> {
    let missing = || StoreError::authority("worker authority binding is missing");
    connection
        .query_row(
            "SELECT epoch FROM controller_authority WHERE id = 1",
            [],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(|_| missing())?
        .ok_or_else(missing)?
        .map(|value| AuthorityEpoch::from_record(&value))
        .transpose()
}
