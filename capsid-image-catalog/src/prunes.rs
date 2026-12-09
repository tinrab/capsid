use std::path::Path;

use capsid_database::{Result, records, schema};
use capsid_host::StateLayout;
use capsid_model::RequestId;
use rusqlite::{Connection, params};
use serde::{Serialize, de::DeserializeOwned};

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS prunes (request TEXT PRIMARY KEY, record TEXT NOT NULL, plan TEXT);";

const SELECT: &str = "SELECT record FROM prunes WHERE request=?1";

const PUT: &str = "
    INSERT INTO prunes(request,record,plan) VALUES(?1,?2,?3) ON
        CONFLICT(request) DO UPDATE SET
        record=excluded.record,plan=COALESCE(excluded.plan,prunes.plan)";

const RUNNING: &str =
    "SELECT record,plan FROM prunes WHERE json_extract(record,'$.state.kind')='running'";

pub struct PruneJournal {
    connection: Connection,
}

impl PruneJournal {
    pub fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            connection: schema::open(&root.prunes_db(), SCHEMA)?,
        })
    }

    pub fn get<T: DeserializeOwned>(&self, request: RequestId) -> Result<Option<T>> {
        records::get(&self.connection, SELECT, [request])
    }

    pub fn put<T: Serialize, P: Serialize>(
        &self,
        request: RequestId,
        record: &T,
        plan: Option<&P>,
    ) -> Result<()> {
        records::execute(
            &self.connection,
            PUT,
            params![
                request,
                records::encode(record)?,
                plan.map(records::encode).transpose()?
            ],
        )?;
        Ok(())
    }

    pub fn running<T: DeserializeOwned, P: DeserializeOwned>(&self) -> Result<Vec<(T, Option<P>)>> {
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
