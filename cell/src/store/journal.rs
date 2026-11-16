use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params};

use super::{
    AuthorityEpoch, SCHEMA_VERSION, StoreError, Transactions, agent, execution, management, node,
    records, schema, volumes, worker_authority,
};
use crate::{domain::AttemptId, worker::WorkerRecord};

const FORGET_REMOVED: &str = "
    DELETE FROM attempts
    WHERE id = ?1 AND json_extract(record, '$.cleanup') = 'resources_removed'";

const ATTEMPT: &str = "SELECT record FROM attempts WHERE id = ?1";

const UPSERT_ATTEMPT: &str = "
    INSERT INTO attempts (id, record) VALUES (?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

pub struct WorkerJournal {
    pub(crate) connection: Connection,
}

impl WorkerJournal {
    pub(crate) fn forget_removed(&mut self, id: AttemptId) -> Result<(), StoreError> {
        self.connection.execute(FORGET_REMOVED, [id])?;
        Ok(())
    }

    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let mut connection = schema::connect(path)?;
        let tx = connection.write()?;
        let version: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == 0 {
            tx.execute_batch(
                "
                CREATE TABLE attempts (id TEXT PRIMARY KEY, record TEXT NOT NULL);
                CREATE TABLE controller_authority(id INTEGER PRIMARY KEY CHECK(id=1),epoch TEXT);
                INSERT INTO controller_authority(id,epoch) VALUES(1,NULL);",
            )?;
            node::initialize(&tx)?;
            agent::initialize(&tx)?;
            execution::initialize(&tx)?;
            management::initialize_worker(&tx)?;
            volumes::initialize(&tx)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }

        tx.commit()?;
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
        let tx = self.connection.write()?;
        if node::read_cluster(&tx)?.is_some() {
            return Err(StoreError::Conflict(
                "cluster-worker ownership cannot become standalone controller ownership".into(),
            ));
        }

        match worker_authority(&tx)? {
            Some(existing) if existing != *epoch => {
                return Err(StoreError::Authority(
                    "bound controller authority differs from worker journal".to_owned(),
                ));
            }
            Some(_) => {}
            None => {
                tx.execute(
                    "UPDATE controller_authority SET epoch = ?1 WHERE id = 1 AND epoch IS NULL",
                    [epoch.0.to_string()],
                )?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn save(&mut self, record: &WorkerRecord) -> Result<(), StoreError> {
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
