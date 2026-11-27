use std::path::Path;

use cell_model::RequestId;
use rusqlite::{Connection, params};
use serde::{Serialize, de::DeserializeOwned};

use super::{
    StoreError, records,
    schema::{self, Database},
};
use crate::host::StateLayout;

const SELECT: &str = "SELECT record FROM prunes WHERE request=?1";

const PUT: &str = "INSERT INTO prunes(request,record,plan) VALUES(?1,?2,?3) ON
    CONFLICT(request) DO UPDATE SET
    record=excluded.record,plan=COALESCE(excluded.plan,prunes.plan)";

const RUNNING: &str =
    "SELECT record,plan FROM prunes WHERE json_extract(record,'$.state.kind')='running'";

pub(crate) struct PruneJournal {
    connection: Connection,
}

impl PruneJournal {
    pub(crate) fn open(root: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            connection: schema::open(&root.prunes_db(), Database::Prunes)?,
        })
    }

    pub(crate) fn get<T: DeserializeOwned>(
        &self,
        request: RequestId,
    ) -> Result<Option<T>, StoreError> {
        records::get(&self.connection, SELECT, [request])
    }

    pub(crate) fn put<T: Serialize, P: Serialize>(
        &self,
        request: RequestId,
        record: &T,
        plan: Option<&P>,
    ) -> Result<(), StoreError> {
        self.connection.prepare_cached(PUT)?.execute(params![
            request,
            records::encode(record)?,
            plan.map(records::encode).transpose()?
        ])?;
        Ok(())
    }

    pub(crate) fn running<T: DeserializeOwned, P: DeserializeOwned>(
        &self,
    ) -> Result<Vec<(T, Option<P>)>, StoreError> {
        let rows = self
            .connection
            .prepare_cached(RUNNING)?
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(record, plan)| {
                Ok((
                    records::decode(&record)?,
                    plan.as_deref().map(records::decode).transpose()?,
                ))
            })
            .collect()
    }
}
