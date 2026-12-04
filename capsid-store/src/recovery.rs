use std::{fmt::Display, path::Path};

use capsid_database::{Result, StoreError, records, schema};
use capsid_model::{Attempt, Instance, volume::Volume, worker::WorkerRecord};
use rusqlite::Connection;
use serde::de::DeserializeOwned;

use crate::ManagementLease;

const ATTEMPT_HISTORY: &str = "SELECT id,record FROM attempt_history";

const INSTANCES: &str = "SELECT id,record FROM instances";

const REMOTE_INSTANCES: &str =
    "SELECT id,record FROM instances WHERE json_extract(record,'$.worker') IS
    NOT NULL ORDER BY id";

const VOLUMES: &str = "SELECT id,record FROM volumes";

const REMOTE_MANAGEMENT: &str = "SELECT id,record FROM remote_management ORDER BY id";

const WORKER_ATTEMPTS: &str = "SELECT id,record FROM attempts";

const PREPARATIONS: &str = "SELECT id,record FROM preparations";

pub struct OfflineDatabase {
    connection: Connection,
}

impl OfflineDatabase {
    pub fn open(path: &Path) -> Result<Self> {
        let connection = schema::open_read_only(path)?.ok_or_else(|| {
            StoreError::conflict(format!(
                "recovery database is missing or uninitialized: {}",
                path.display()
            ))
        })?;
        Ok(Self { connection })
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn attempt_history(&self) -> Result<Vec<Attempt>> {
        self.keyed(ATTEMPT_HISTORY, |attempt: &Attempt| attempt.id)
    }

    pub fn instances(&self) -> Result<Vec<Instance>> {
        self.keyed(INSTANCES, |instance: &Instance| instance.id)
    }

    pub fn remote_instances(&self) -> Result<Vec<Instance>> {
        self.keyed(REMOTE_INSTANCES, |instance: &Instance| instance.id)
    }

    pub fn volumes(&self) -> Result<Vec<Volume>> {
        self.keyed(VOLUMES, |volume: &Volume| volume.id)
    }

    pub fn remote_management(&self) -> Result<Vec<ManagementLease>> {
        self.keyed(REMOTE_MANAGEMENT, |lease: &ManagementLease| lease.intent.id)
    }

    pub fn worker_attempts(&self) -> Result<Vec<WorkerRecord>> {
        self.keyed(WORKER_ATTEMPTS, |record: &WorkerRecord| record.attempt)
    }

    pub fn preparations<T: DeserializeOwned, K: Display>(
        &self,
        key: impl Fn(&T) -> K,
    ) -> Result<Vec<T>> {
        self.keyed(PREPARATIONS, key)
    }

    fn keyed<T: DeserializeOwned, K: Display>(
        &self,
        sql: &str,
        key: impl Fn(&T) -> K,
    ) -> Result<Vec<T>> {
        let rows = self
            .connection
            .prepare(sql)?
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(id, record)| {
                let record: T = records::decode(&record)?;
                if key(&record).to_string() != id {
                    return Err(StoreError::corrupt(
                        "recovery row identity does not match its primary key",
                    ));
                }
                Ok(record)
            })
            .collect()
    }
}
