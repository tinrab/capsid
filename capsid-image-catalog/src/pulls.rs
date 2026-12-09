use std::path::Path;

use capsid_database::{Result, records, schema};
use capsid_host::StateLayout;
use capsid_model::{ProjectId, RequestId};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde::{Serialize, de::DeserializeOwned};

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS pulls (request TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS registry_names (
        project TEXT NOT NULL,
        name TEXT NOT NULL,
        request TEXT NOT NULL REFERENCES pulls(request),
        PRIMARY KEY(project, name)
    );";

const SELECT: &str = "SELECT record FROM pulls WHERE request=?1";

const PENDING: &str = "
    SELECT record FROM pulls WHERE json_extract(record,'$.state.kind') NOT
        IN ('ready','failed') ORDER BY rowid";

const UPDATE: &str = "UPDATE pulls SET record=?1 WHERE request=?2";

const INSERT: &str = "INSERT INTO pulls(request,record) VALUES(?1,?2)";

const CLAIM_NAME: &str = "
    INSERT INTO registry_names(project,name,request) VALUES(?1,?2,?3)
    ON CONFLICT(project,name) DO UPDATE SET request=excluded.request";

const NAME_OWNER: &str = "SELECT request FROM registry_names WHERE project=?1 AND name=?2";

pub struct PullJournal {
    connection: Connection,
}

impl PullJournal {
    pub fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            connection: schema::open(&root.pulls_db(), SCHEMA)?,
        })
    }

    pub fn open_existing(root: &Path) -> Result<Option<Self>> {
        Ok(schema::open_read_only(&root.pulls_db())?.map(|connection| Self { connection }))
    }

    pub fn get<T: DeserializeOwned>(&self, request: RequestId) -> Result<Option<T>> {
        records::get(&self.connection, SELECT, [request])
    }

    pub fn pending<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        records::list(&self.connection, PENDING, [])
    }

    pub fn update<T: Serialize>(&self, request: RequestId, record: &T) -> Result<()> {
        records::execute(
            &self.connection,
            UPDATE,
            params![records::encode(record)?, request],
        )?;
        Ok(())
    }

    pub fn insert<T: Serialize>(
        &self,
        request: RequestId,
        project: ProjectId,
        name: &str,
        record: &T,
    ) -> Result<()> {
        let tx = Transaction::new_unchecked(&self.connection, TransactionBehavior::Immediate)?;
        records::execute(&tx, INSERT, params![request, records::encode(record)?])?;
        // Acceptance order fences mutable-name publication, including across crashes.
        records::execute(&tx, CLAIM_NAME, params![project, name, request])?;
        tx.commit()?;
        Ok(())
    }

    pub fn name_owner(&self, project: ProjectId, name: &str) -> Result<Option<RequestId>> {
        records::value(&self.connection, NAME_OWNER, params![project, name])
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{ProjectId, RequestId};

    use crate::PullJournal;

    #[test]
    fn test_a_registry_name_belongs_to_the_project_that_pulled_it() -> Result {
        let root = tempfile::tempdir()?;
        let journal = PullJournal::open(root.path())?;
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
