use std::{path::Path, time::Duration};

use rusqlite::Connection;

use super::{StoreError, Transactions};

pub(crate) const VERSION: u32 = 4;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const PULLS: &str = "
    CREATE TABLE IF NOT EXISTS pulls (request TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS registry_names (
        name TEXT PRIMARY KEY,
        request TEXT NOT NULL REFERENCES pulls(request)
    );";

const PRUNES: &str = "
    CREATE TABLE IF NOT EXISTS prunes (request TEXT PRIMARY KEY, record TEXT NOT NULL, plan TEXT);";

const IMAGES: &str = "
    CREATE TABLE IF NOT EXISTS preparations (
        id TEXT PRIMARY KEY,
        cache_key TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS preparation_cache ON preparations(cache_key);
    CREATE TABLE IF NOT EXISTS imports (
        request TEXT PRIMARY KEY,
        spec TEXT NOT NULL,
        preparation TEXT NOT NULL REFERENCES preparations(id)
    );
    CREATE TABLE IF NOT EXISTS image_names (
        name TEXT NOT NULL,
        runtime TEXT NOT NULL,
        preparation TEXT NOT NULL REFERENCES preparations(id),
        PRIMARY KEY(name, runtime)
    );";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Database {
    Pulls,
    Prunes,
    Images,
}

impl Database {
    fn schema(self) -> &'static str {
        match self {
            Self::Pulls => PULLS,
            Self::Prunes => PRUNES,
            Self::Images => IMAGES,
        }
    }
}

pub(crate) fn connect(path: &Path) -> Result<Connection, StoreError> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    connection.pragma_update(None, "journal_mode", "WAL")?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    connection.pragma_update(None, "foreign_keys", true)?;
    let version = version(&connection)?;
    if version != 0 && version != VERSION {
        return Err(StoreError::Conflict(format!(
            "unsupported database schema {version}"
        )));
    }
    Ok(connection)
}

pub(crate) fn version(connection: &Connection) -> Result<u32, StoreError> {
    Ok(connection.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

pub(crate) fn create(connection: &Connection, schema: &str) -> Result<(), StoreError> {
    connection.execute_batch(schema)?;
    connection.pragma_update(None, "user_version", VERSION)?;
    Ok(())
}

pub(crate) fn open(path: &Path, database: Database) -> Result<Connection, StoreError> {
    let mut connection = connect(path)?;
    let tx = connection.write()?;
    create(&tx, database.schema())?;
    tx.commit()?;
    Ok(connection)
}
