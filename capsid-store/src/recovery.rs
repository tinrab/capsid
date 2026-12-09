use std::{fmt::Display, path::Path};

use capsid_database::{Result, records, schema};
use capsid_model::{Attempt, Instance, WorkloadId, publication::PublicationTarget, volume::Volume};
use rusqlite::{Connection, params};
use serde::de::DeserializeOwned;

use crate::ManagementLease;

const ATTEMPT_HISTORY: &str = "SELECT id, record FROM attempt_history";

const INSTANCES: &str = "SELECT id, record FROM instances";

const REMOTE_INSTANCES: &str = "
    SELECT id, record FROM instances WHERE json_extract(record, '$.worker') IS
        NOT NULL ORDER BY id";

const VOLUMES: &str = "SELECT id, record FROM volumes";

const REMOTE_MANAGEMENT: &str = "SELECT id, record FROM remote_management ORDER BY id";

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
