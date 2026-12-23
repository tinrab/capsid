use std::{fmt::Display, path::Path};

use capsid_database::{Result, records, schema};
use capsid_model::{Attempt, Instance, WorkloadId, publication::PublicationTarget, volume::Volume};
use rusqlite::{Connection, params};
use serde::de::DeserializeOwned;

use crate::ManagementLease;

const LIST_ATTEMPT_HISTORY: &str = "SELECT id, record FROM attempt_history";

const LIST_INSTANCES: &str = "SELECT id, record FROM instances ORDER BY id";

const LIST_VOLUMES: &str = "SELECT id, record FROM volumes";

const LIST_REMOTE_MANAGEMENT: &str = "SELECT id, record FROM remote_management ORDER BY id";

const OWNED_LAUNCH: &str = "
    SELECT i.record FROM workload_launches l JOIN instances i ON
        i.creation_request = l.request WHERE l.workload = ?1 AND l.revision = ?2 AND
        i.id = ?3 AND json_extract(i.record, '$.attempt') = ?4";

pub struct OfflineDatabase {
    connection: Connection,
}

impl OfflineDatabase {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self {
            connection: schema::open_offline(path)?,
        })
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn attempt_history(&self) -> Result<Vec<Attempt>> {
        self.keyed(LIST_ATTEMPT_HISTORY, |attempt: &Attempt| attempt.id)
    }

    pub fn instances(&self) -> Result<Vec<Instance>> {
        self.keyed(LIST_INSTANCES, |instance: &Instance| instance.id)
    }

    pub fn volumes(&self) -> Result<Vec<Volume>> {
        self.keyed(LIST_VOLUMES, |volume: &Volume| volume.id)
    }

    pub fn remote_management(&self) -> Result<Vec<ManagementLease>> {
        self.keyed(LIST_REMOTE_MANAGEMENT, |lease: &ManagementLease| {
            lease.intent.id
        })
    }

    // The instance a workload launched for `target`, read without the
    // controller so a publisher keeps routing while the controller is down.
    pub fn owned_launch(
        &self,
        workload: WorkloadId,
        target: &PublicationTarget,
    ) -> Result<Option<Instance>> {
        records::get(
            &self.connection,
            OWNED_LAUNCH,
            params![
                workload,
                target.revision,
                target.instance,
                target.attempt.to_string()
            ],
        )
    }

    fn keyed<T: DeserializeOwned, K: Display>(
        &self,
        sql: &str,
        key: impl Fn(&T) -> K,
    ) -> Result<Vec<T>> {
        records::keyed(&self.connection, sql, key)
    }
}
