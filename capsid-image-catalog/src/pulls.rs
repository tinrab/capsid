use std::{fs, path::Path};

use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::{ProjectId, RequestId};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

use capsid_database::{
    StoreError, records,
    schema::{self, Database},
    sql::Transactions,
};

const SELECT: &str = "SELECT record FROM pulls WHERE request=?1";

const PENDING: &str = "SELECT record FROM pulls WHERE json_extract(record,'$.state.kind') NOT
    IN ('ready','failed') ORDER BY rowid";

const UPDATE: &str = "UPDATE pulls SET record=?1 WHERE request=?2";

const INSERT: &str = "INSERT INTO pulls(request,record) VALUES(?1,?2)";

const CLAIM_NAME: &str = "INSERT INTO registry_names(project,name,request) VALUES(?1,?2,?3)
    ON CONFLICT(project,name) DO UPDATE SET request=excluded.request";

const NAME_OWNER: &str = "SELECT request FROM registry_names WHERE project=?1 AND name=?2";

pub struct PullJournal {
    connection: Connection,
}

impl PullJournal {
    pub fn open(root: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            connection: schema::open(&root.pulls_db(), Database::Pulls)?,
        })
    }

    pub fn open_existing(root: &Path) -> Result<Option<Self>, StoreError> {
        let path = root.pulls_db();
        if fs::symlink_metadata(&path).ignore_not_found()?.is_none() {
            return Ok(None);
        }

        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Some(Self { connection }))
    }

    pub fn get<T: DeserializeOwned>(&self, request: RequestId) -> Result<Option<T>, StoreError> {
        records::get(&self.connection, SELECT, [request])
    }

    pub fn pending<T: DeserializeOwned>(&self) -> Result<Vec<T>, StoreError> {
        records::list(&self.connection, PENDING, [])
    }

    pub fn put<T: Serialize>(&self, request: RequestId, record: &T) -> Result<(), StoreError> {
        self.connection
            .prepare_cached(UPDATE)?
            .execute(params![records::encode(record)?, request])?;
        Ok(())
    }

    pub fn insert<T: Serialize>(
        &mut self,
        request: RequestId,
        project: ProjectId,
        name: &str,
        record: &T,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        tx.execute(INSERT, params![request, records::encode(record)?])?;
        // Acceptance order fences mutable-name publication, including across crashes.
        tx.execute(CLAIM_NAME, params![project, name, request])?;
        tx.commit()?;
        Ok(())
    }

    pub fn name_owner(
        &self,
        project: ProjectId,
        name: &str,
    ) -> Result<Option<RequestId>, StoreError> {
        Ok(self
            .connection
            .prepare_cached(NAME_OWNER)?
            .query_row(params![project, name], |row| row.get(0))
            .optional()?)
    }
}

#[cfg(test)]
mod tests {
    use capsid_model::{ProjectId, RequestId};

    use super::PullJournal;

    type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_a_registry_name_belongs_to_the_project_that_pulled_it() -> Result {
        let root = tempfile::tempdir()?;
        let mut journal = PullJournal::open(root.path())?;
        let (team, other) = (ProjectId::new(), ProjectId::new());
        let first = RequestId::new();
        journal.insert(first, team, "registry.example/app:1", &"first")?;
        assert_eq!(
            journal.name_owner(team, "registry.example/app:1")?,
            Some(first)
        );
        // Another project's pull of the same name is its own, fetched with its
        // own login, and does not move the first project's name.
        assert_eq!(journal.name_owner(other, "registry.example/app:1")?, None);
        let second = RequestId::new();
        journal.insert(second, other, "registry.example/app:1", &"second")?;
        assert_eq!(
            journal.name_owner(team, "registry.example/app:1")?,
            Some(first)
        );
        assert_eq!(
            journal.name_owner(other, "registry.example/app:1")?,
            Some(second)
        );
        Ok(())
    }
}
