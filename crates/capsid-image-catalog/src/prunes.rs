use capsid_database::{Result, records, schema, sql::Transactions};
use capsid_host::StateRoot;
use capsid_model::{RequestId, time::UnixMillis};
use rusqlite::{Connection, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::RETENTION_MS;

const SCHEMA: &str = include_str!("prunes.sql");

const PRUNE_BY_REQUEST: &str = "SELECT record FROM prunes WHERE request = ?1";

const PUT_PRUNE: &str = "
    INSERT INTO prunes (request, record, plan) VALUES (?1, ?2, ?3)
    ON CONFLICT(request) DO UPDATE SET
        record = excluded.record, plan = COALESCE(excluded.plan, prunes.plan)";

const LIST_RUNNING_PRUNES: &str =
    "SELECT record, plan FROM prunes WHERE json_extract(record, '$.state.kind') = 'running'";

const SETTLE_PRUNES: &str = "
    UPDATE prunes SET settled_at = ?1
    WHERE settled_at IS NULL AND json_extract(record, '$.state.kind') <> 'running'";

const DELETE_EXPIRED_PRUNES: &str = "DELETE FROM prunes WHERE settled_at < ?1";

pub struct PruneJournal {
    connection: Connection,
}

impl PruneJournal {
    pub fn open(root: &StateRoot) -> Result<Self> {
        Ok(Self {
            connection: schema::open(&root.cache().prunes_db(), SCHEMA)?,
        })
    }

    pub fn get_prune<T: DeserializeOwned>(&self, request: RequestId) -> Result<Option<T>> {
        records::get(&self.connection, PRUNE_BY_REQUEST, [request])
    }

    // Deletes the prunes that finished a day ago.
    pub fn sweep(&mut self, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, SETTLE_PRUNES, [now])?;
        records::execute(&tx, DELETE_EXPIRED_PRUNES, [now.before(RETENTION_MS)])?;
        Ok(tx.commit()?)
    }

    pub fn put_prune<T: Serialize, P: Serialize>(
        &self,
        request: RequestId,
        record: &T,
        plan: Option<&P>,
    ) -> Result<()> {
        records::execute(
            &self.connection,
            PUT_PRUNE,
            params![
                request,
                records::encode(record)?,
                plan.map(records::encode).transpose()?
            ],
        )?;
        Ok(())
    }

    pub fn list_running_prunes<T: DeserializeOwned, P: DeserializeOwned>(
        &self,
    ) -> Result<Vec<(T, Option<P>)>> {
        records::rows(&self.connection, LIST_RUNNING_PRUNES, [], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .into_iter()
        .map(|(record, plan)| {
            Ok((
                records::decode(&record)?,
                plan.as_deref().map(records::decode).transpose()?,
            ))
        })
        .collect()
    }
}
