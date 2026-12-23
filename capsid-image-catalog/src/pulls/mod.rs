use capsid_database::{Resource, Result, records, schema, sql::Transactions};
use capsid_host::StateRoot;
use capsid_model::{ProjectId, RequestId, time::UnixMillis};
use rusqlite::{Connection, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::RETENTION_MS;

const SCHEMA: &str = include_str!("pulls.sql");

const PULL_BY_REQUEST: &str = "SELECT record FROM pulls WHERE request = ?1";

const LIST_PENDING_PULLS: &str = "
    SELECT record FROM pulls
    WHERE json_extract(record, '$.state.kind') NOT IN ('ready', 'failed')
    ORDER BY rowid";

const UPDATE_PULL: &str = "UPDATE pulls SET record = ?2 WHERE request = ?1";

const INSERT_PULL: &str = "INSERT INTO pulls (request, record) VALUES (?1, ?2)";

const PUT_NAME: &str = "
    INSERT INTO registry_names (project, name, request) VALUES (?1, ?2, ?3)
    ON CONFLICT(project, name) DO UPDATE SET request = excluded.request";

const NAME_OWNER: &str = "SELECT request FROM registry_names WHERE project = ?1 AND name = ?2";

const SETTLE_PULLS: &str = "
    UPDATE pulls SET settled_at = ?1
    WHERE settled_at IS NULL
        AND json_extract(record, '$.state.kind') IN ('ready', 'failed')";

const DELETE_EXPIRED_NAMES: &str = "
    DELETE FROM registry_names WHERE request IN (
        SELECT request FROM pulls
        WHERE settled_at < ?1 AND request NOT IN (SELECT value FROM json_each(?2)))";

const DELETE_EXPIRED_PULLS: &str = "
    DELETE FROM pulls
    WHERE settled_at < ?1 AND request NOT IN (SELECT value FROM json_each(?2))";

pub struct PullJournal {
    connection: Connection,
}

impl PullJournal {
    pub fn open(root: &StateRoot) -> Result<Self> {
        Ok(Self {
            connection: schema::open(&root.pulls_db(), SCHEMA)?,
        })
    }

    pub fn open_existing(root: &StateRoot) -> Result<Option<Self>> {
        Ok(schema::open_read_only(&root.pulls_db())?.map(|connection| Self { connection }))
    }

    pub fn get_pull<T: DeserializeOwned>(&self, request: RequestId) -> Result<Option<T>> {
        records::get(&self.connection, PULL_BY_REQUEST, [request])
    }

    pub fn list_pending_pulls<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        records::list(&self.connection, LIST_PENDING_PULLS, [])
    }

    pub fn update_pull<T: Serialize>(&self, request: RequestId, record: &T) -> Result<()> {
        records::update(
            &self.connection,
            UPDATE_PULL,
            params![request, records::encode(record)?],
            Resource::Pull,
            request,
        )
    }

    pub fn insert_pull<T: Serialize>(
        &mut self,
        request: RequestId,
        project: ProjectId,
        name: &str,
        record: &T,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, INSERT_PULL, params![request, records::encode(record)?])?;
        // Acceptance order fences mutable-name publication, including across crashes.
        records::execute(&tx, PUT_NAME, params![project, name, request])?;
        Ok(tx.commit()?)
    }

    pub fn get_name_owner(&self, project: ProjectId, name: &str) -> Result<Option<RequestId>> {
        records::value(&self.connection, NAME_OWNER, params![project, name])
    }

    // Deletes the pulls that finished a day ago, except those that something
    // still waits for. A name's last pull can go with them: a pull that starts
    // later takes the name anew.
    pub fn sweep(&mut self, awaited: &[RequestId], now: UnixMillis) -> Result<()> {
        let (horizon, awaited) = (now.before(RETENTION_MS), records::encode(awaited)?);
        let tx = self.connection.write()?;
        records::execute(&tx, SETTLE_PULLS, [now])?;
        records::execute(&tx, DELETE_EXPIRED_NAMES, params![horizon, awaited])?;
        records::execute(&tx, DELETE_EXPIRED_PULLS, params![horizon, awaited])?;
        Ok(tx.commit()?)
    }
}

#[cfg(test)]
mod tests;
