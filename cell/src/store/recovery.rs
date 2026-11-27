use std::{fmt::Display, path::Path};

use cell_model::{Attempt, Instance, volume::Volume};
use rusqlite::{Connection, OpenFlags};
use serde::de::DeserializeOwned;

use super::{ManagementLease, StoreError, records, schema};
use crate::{
    host::{FileKind, file_kind},
    versions,
    worker::WorkerRecord,
};

const ATTEMPT_HISTORY: &str = "SELECT id,record FROM attempt_history";

const INSTANCES: &str = "SELECT id,record FROM instances";

const REMOTE_INSTANCES: &str =
    "SELECT id,record FROM instances WHERE json_extract(record,'$.worker') IS
    NOT NULL ORDER BY id";

const VOLUMES: &str = "SELECT id,record FROM volumes";

const REMOTE_MANAGEMENT: &str = "SELECT id,record FROM remote_management ORDER BY id";

const WORKER_ATTEMPTS: &str = "SELECT id,record FROM attempts";

const PREPARATIONS: &str = "SELECT id,record FROM preparations";

pub(crate) struct OfflineDatabase {
    connection: Connection,
}

impl OfflineDatabase {
    pub(crate) fn open(path: &Path) -> Result<Self, StoreError> {
        if file_kind(path)? != FileKind::Regular {
            return Err(StoreError::authority(format!(
                "recovery database is missing or not a regular file: {}",
                path.display()
            )));
        }

        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let version = schema::version(&connection)?;
        if version != versions::STORE_SCHEMA {
            return Err(StoreError::conflict(format!(
                "unsupported recovery database schema {version}: {}",
                path.display()
            )));
        }
        Ok(Self { connection })
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.connection
    }

    pub(crate) fn attempt_history(&self) -> Result<Vec<Attempt>, StoreError> {
        self.keyed(ATTEMPT_HISTORY, |attempt: &Attempt| attempt.id)
    }

    pub(crate) fn instances(&self) -> Result<Vec<Instance>, StoreError> {
        self.keyed(INSTANCES, |instance: &Instance| instance.id)
    }

    pub(crate) fn remote_instances(&self) -> Result<Vec<Instance>, StoreError> {
        self.keyed(REMOTE_INSTANCES, |instance: &Instance| instance.id)
    }

    pub(crate) fn volumes(&self) -> Result<Vec<Volume>, StoreError> {
        self.keyed(VOLUMES, |volume: &Volume| volume.id)
    }

    pub(crate) fn remote_management(&self) -> Result<Vec<ManagementLease>, StoreError> {
        self.keyed(REMOTE_MANAGEMENT, |lease: &ManagementLease| lease.intent.id)
    }

    pub(crate) fn worker_attempts(&self) -> Result<Vec<WorkerRecord>, StoreError> {
        self.keyed(WORKER_ATTEMPTS, |record: &WorkerRecord| record.attempt)
    }

    pub(crate) fn preparations<T: DeserializeOwned, K: Display>(
        &self,
        key: impl Fn(&T) -> K,
    ) -> Result<Vec<T>, StoreError> {
        self.keyed(PREPARATIONS, key)
    }

    fn keyed<T: DeserializeOwned, K: Display>(
        &self,
        sql: &str,
        key: impl Fn(&T) -> K,
    ) -> Result<Vec<T>, StoreError> {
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
