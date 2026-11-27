use std::{fs, path::Path};

use cell_model::RequestId;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

use super::{
    StoreError, Transactions, records,
    schema::{self, Database},
};
use crate::host::{IgnoreNotFound, StateLayout};

const SELECT: &str = "SELECT record FROM pulls WHERE request=?1";

const PENDING: &str = "SELECT record FROM pulls WHERE json_extract(record,'$.state.kind') NOT
    IN ('ready','failed') ORDER BY rowid";

const UPDATE: &str = "UPDATE pulls SET record=?1 WHERE request=?2";

const INSERT: &str = "INSERT INTO pulls(request,record) VALUES(?1,?2)";

const CLAIM_NAME: &str = "INSERT INTO registry_names(name,request) VALUES(?1,?2) ON CONFLICT(name)
    DO UPDATE SET request=excluded.request";

const NAME_OWNER: &str = "SELECT request FROM registry_names WHERE name=?1";

pub(crate) struct PullJournal {
    connection: Connection,
}

impl PullJournal {
    pub(crate) fn open(root: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            connection: schema::open(&root.pulls_db(), Database::Pulls)?,
        })
    }

    pub(crate) fn open_existing(root: &Path) -> Result<Option<Self>, StoreError> {
        let path = root.pulls_db();
        if fs::symlink_metadata(&path).ignore_not_found()?.is_none() {
            return Ok(None);
        }

        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Some(Self { connection }))
    }

    pub(crate) fn get<T: DeserializeOwned>(
        &self,
        request: RequestId,
    ) -> Result<Option<T>, StoreError> {
        records::get(&self.connection, SELECT, [request])
    }

    pub(crate) fn pending<T: DeserializeOwned>(&self) -> Result<Vec<T>, StoreError> {
        records::list(&self.connection, PENDING, [])
    }

    pub(crate) fn put<T: Serialize>(
        &self,
        request: RequestId,
        record: &T,
    ) -> Result<(), StoreError> {
        self.connection
            .prepare_cached(UPDATE)?
            .execute(params![records::encode(record)?, request])?;
        Ok(())
    }

    pub(crate) fn insert<T: Serialize>(
        &mut self,
        request: RequestId,
        name: &str,
        record: &T,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        tx.execute(INSERT, params![request, records::encode(record)?])?;
        // Acceptance order fences mutable-name publication, including across crashes.
        tx.execute(CLAIM_NAME, params![name, request])?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn name_owner(&self, name: &str) -> Result<Option<RequestId>, StoreError> {
        Ok(self
            .connection
            .prepare_cached(NAME_OWNER)?
            .query_row([name], |row| row.get(0))
            .optional()?)
    }
}
