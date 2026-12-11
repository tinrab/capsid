use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use capsid_core::{
    IgnoreNotFound as _, len_u64,
    units::{MIB, mib},
};
use capsid_protocol::durable::MAX_COMMIT_BYTES;
use rusqlite::{
    Connection, OpenFlags,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
    params_from_iter,
    types::Value,
};

use crate::{
    StorageError, files, to_i32,
    wal::{self, Frames},
};

const PAGE_SIZE: u32 = 4096;

// The longest string or blob one value holds.
const MAX_VALUE_BYTES: u64 = 2 * MIB;

const MAX_SQL_BYTES: i32 = 100_000;

// A log longer than this is checkpointed once the worker holds every commit
// in it.
const CHECKPOINT_WAL_BYTES: u64 = 4 * MIB;

// Tables whose names start with this are the runtime's own; user SQL can't
// name them.
const HIDDEN_PREFIX: &str = "_capsid_";

// `get`, `put`, `delete`, and `list` store JSON text in `_capsid_kv`, and
// steps their results in `_capsid_steps`;
// `_capsid_meta` holds the sequence and generation of the last commit, so a
// database file says which commit it is, and the object's alarm, in
// milliseconds since the Unix epoch, so an alarm is as durable as the write
// that set it.
const SCHEMA: &str = "
    CREATE TABLE _capsid_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
    CREATE TABLE _capsid_steps (name TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
    CREATE TABLE _capsid_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        sequence INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        alarm INTEGER
    );
    INSERT INTO _capsid_meta VALUES (1, 0, 0, NULL);
";

// Pragmas that only read the schema; user SQL may run these and no others.
const READ_PRAGMAS: [&str; 7] = [
    "foreign_key_list",
    "index_info",
    "index_list",
    "index_xinfo",
    "table_info",
    "table_list",
    "table_xinfo",
];

// The commit a database file holds last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta {
    pub sequence: u64,

    pub generation: u64,
}

pub struct Rows {
    pub columns: Vec<String>,

    pub rows: Vec<Vec<Value>>,
}

// One object's SQLite database in write-ahead log mode, with automatic
// checkpoints off, so each commit's pages can be read from the log.
pub struct Database {
    connection: Connection,

    wal: PathBuf,

    page_size: u32,

    // The log offset after the last commit already read.
    shipped: u64,

    // An open transaction, and whether it wrote.
    transaction: Option<bool>,

    // Set while the runtime runs its own statements, which the authorizer
    // lets through.
    trusted: Arc<AtomicBool>,
}

// Lets the runtime's own statements past the authorizer until dropped.
struct Trusted(Arc<AtomicBool>);

impl Drop for Trusted {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

impl Database {
    // A new database, its schema written in a transaction that the caller
    // commits as the object's first commit.
    pub fn create(path: &Path, storage_mib: u32) -> Result<Self, StorageError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let connection = Connection::open(path)?;
        connection.pragma_update(None, "page_size", PAGE_SIZE)?;
        let mut database = Self::configure(connection, path, storage_mib)?;
        database.begin()?;
        database.transaction = Some(true);
        {
            let _trusted = database.trust();
            database.connection.execute_batch(SCHEMA)?;
        }
        Ok(database)
    }

    // The database already at `path`, with the commit it holds.
    pub fn open(path: &Path, storage_mib: u32) -> Result<(Self, Meta), StorageError> {
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let database = Self::configure(connection, path, storage_mib)?;
        let meta = {
            let _trusted = database.trust();
            database.connection.query_row(
                "SELECT sequence, generation FROM _capsid_meta WHERE id = 1",
                [],
                |row| {
                    Ok(Meta {
                        sequence: row.get(0)?,
                        generation: row.get(1)?,
                    })
                },
            )?
        };
        Ok((database, meta))
    }

    fn configure(
        connection: Connection,
        path: &Path,
        storage_mib: u32,
    ) -> Result<Self, StorageError> {
        let mode: String =
            connection.pragma_update_and_check(None, "journal_mode", "wal", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StorageError::JournalMode(mode));
        }

        connection.pragma_update(None, "wal_autocheckpoint", 0)?;
        connection.pragma_update(None, "foreign_keys", true)?;
        let page_size: u32 = connection.pragma_query_value(None, "page_size", |row| row.get(0))?;
        connection.pragma_update(
            None,
            "max_page_count",
            mib(u64::from(storage_mib)) / u64::from(page_size),
        )?;
        connection.set_limit(
            Limit::SQLITE_LIMIT_LENGTH,
            to_i32(MAX_VALUE_BYTES, "value length limit")?,
        )?;
        connection.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, MAX_SQL_BYTES)?;
        connection.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
        let trusted = Arc::new(AtomicBool::new(false));
        let authorized = Arc::clone(&trusted);
        connection.authorizer(Some(move |context: AuthContext<'_>| {
            if authorized.load(Ordering::Relaxed) {
                Authorization::Allow
            } else {
                authorize(context.action)
            }
        }))?;
        let [_, wal, _] = files(path);
        Ok(Self {
            connection,
            wal,
            page_size,
            shipped: 0,
            transaction: None,
            trusted,
        })
    }

    fn trust(&self) -> Trusted {
        self.trusted.store(true, Ordering::Relaxed);
        Trusted(Arc::clone(&self.trusted))
    }

    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    // Opens the transaction of the current turn; true when this call opened
    // it.
    pub fn begin(&mut self) -> Result<bool, StorageError> {
        if self.transaction.is_some() {
            return Ok(false);
        }

        {
            let _trusted = self.trust();
            self.connection.execute_batch("BEGIN")?;
        }

        self.transaction = Some(false);
        Ok(true)
    }

    fn wrote(&mut self) {
        if let Some(dirty) = &mut self.transaction {
            *dirty = true;
        }
    }

    // Runs one statement of user SQL and returns every row it yields.
    pub fn sql(&mut self, query: &str, params: &[Value]) -> Result<Rows, StorageError> {
        let mut statement = self.connection.prepare(query)?;
        if !statement.readonly()
            && let Some(dirty) = &mut self.transaction
        {
            *dirty = true;
        }

        let columns: Vec<String> = statement
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut rows = Vec::new();
        let mut cursor = statement.query(params_from_iter(params))?;
        while let Some(row) = cursor.next()? {
            rows.push(
                (0..columns.len())
                    .map(|index| row.get::<_, Value>(index))
                    .collect::<rusqlite::Result<_>>()?,
            );
        }
        Ok(Rows { columns, rows })
    }

    pub fn get(&self, key: &str) -> Result<Option<String>, StorageError> {
        let _trusted = self.trust();
        let mut statement = self
            .connection
            .prepare_cached("SELECT value FROM _capsid_kv WHERE key = ?1")?;
        let mut rows = statement.query([key])?;
        Ok(match rows.next()? {
            Some(row) => Some(row.get(0)?),
            None => None,
        })
    }

    pub fn put(&mut self, key: &str, value: &str) -> Result<(), StorageError> {
        {
            let _trusted = self.trust();
            self.connection
                .prepare_cached(
                    "INSERT INTO _capsid_kv (key, value) VALUES (?1, ?2)
                     ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                )?
                .execute([key, value])?;
        }

        self.wrote();
        Ok(())
    }

    pub fn delete(&mut self, key: &str) -> Result<bool, StorageError> {
        let deleted = {
            let _trusted = self.trust();
            self.connection
                .prepare_cached("DELETE FROM _capsid_kv WHERE key = ?1")?
                .execute([key])?
        };
        if deleted > 0 {
            self.wrote();
        }
        Ok(deleted > 0)
    }

    // The JSON result a step of this name recorded.
    pub fn step(&self, name: &str) -> Result<Option<String>, StorageError> {
        let _trusted = self.trust();
        let mut statement = self
            .connection
            .prepare_cached("SELECT value FROM _capsid_steps WHERE name = ?1")?;
        let mut rows = statement.query([name])?;
        Ok(match rows.next()? {
            Some(row) => Some(row.get(0)?),
            None => None,
        })
    }

    // The first result of a name counts.
    pub fn record_step(&mut self, name: &str, value: &str) -> Result<(), StorageError> {
        let recorded = {
            let _trusted = self.trust();
            self.connection
                .prepare_cached(
                    "INSERT INTO _capsid_steps (name, value) VALUES (?1, ?2)
                     ON CONFLICT (name) DO NOTHING",
                )?
                .execute([name, value])?
        };
        if recorded > 0 {
            self.wrote();
        }
        Ok(())
    }

    pub fn delete_step(&mut self, name: &str) -> Result<bool, StorageError> {
        let deleted = {
            let _trusted = self.trust();
            self.connection
                .prepare_cached("DELETE FROM _capsid_steps WHERE name = ?1")?
                .execute([name])?
        };
        if deleted > 0 {
            self.wrote();
        }
        Ok(deleted > 0)
    }

    // The keys that start with `prefix`, in order, with their JSON values.
    pub fn list(
        &self,
        prefix: &str,
        limit: Option<usize>,
    ) -> Result<Vec<(String, String)>, StorageError> {
        let _trusted = self.trust();
        let mut statement = self
            .connection
            .prepare_cached("SELECT key, value FROM _capsid_kv WHERE key >= ?1 ORDER BY key")?;
        let mut rows = statement.query([prefix])?;
        let mut pairs = Vec::new();
        while let Some(row) = rows.next()? {
            if limit.is_some_and(|limit| pairs.len() >= limit) {
                break;
            }

            let key: String = row.get(0)?;
            if !key.starts_with(prefix) {
                break;
            }

            pairs.push((key, row.get(1)?));
        }
        Ok(pairs)
    }

    // The object's alarm, as the open transaction sees it.
    pub fn alarm(&self) -> Result<Option<u64>, StorageError> {
        let _trusted = self.trust();
        Ok(self
            .connection
            .query_row("SELECT alarm FROM _capsid_meta WHERE id = 1", [], |row| {
                row.get(0)
            })?)
    }

    // Sets or clears the object's alarm in the open transaction.
    pub fn set_alarm(&mut self, alarm: Option<u64>) -> Result<(), StorageError> {
        {
            let _trusted = self.trust();
            self.connection
                .prepare_cached("UPDATE _capsid_meta SET alarm = ?1 WHERE id = 1")?
                .execute([alarm])?;
        }

        self.wrote();
        Ok(())
    }

    // Ends the turn's transaction: commits it as commit `meta` when it wrote
    // and returns the pages it put in the log, or rolls it back.
    //
    // Ported in spirit from workerd's `ActorSqlite` implicit transaction
    // (`src/workerd/io/actor-sqlite.c++`, Apache-2.0): every write of one
    // turn of the event loop lands in one transaction, committed after it.
    pub fn finish(&mut self, meta: Meta) -> Result<Option<Frames>, StorageError> {
        let Some(dirty) = self.transaction.take() else {
            return Ok(None);
        };
        let _trusted = self.trust();
        if !dirty {
            self.connection.execute_batch("ROLLBACK")?;
            return Ok(None);
        }

        self.connection.execute(
            "UPDATE _capsid_meta SET sequence = ?1, generation = ?2 WHERE id = 1",
            (meta.sequence, meta.generation),
        )?;
        self.connection.execute_batch("COMMIT")?;
        let frames = wal::read(&self.wal, self.shipped, self.page_size)?;
        self.shipped = frames.end;
        if frames.pages.is_empty() {
            return Ok(None);
        }

        let bytes = len_u64(frames.pages.len()).saturating_mul(u64::from(self.page_size));
        if bytes > MAX_COMMIT_BYTES {
            return Err(StorageError::TooLarge { bytes });
        }
        Ok(Some(frames))
    }

    pub fn rollback(&mut self) -> Result<(), StorageError> {
        if self.transaction.take().is_some() {
            let _trusted = self.trust();
            self.connection.execute_batch("ROLLBACK")?;
        }
        Ok(())
    }

    // Moves the log into the database file once it is long; call it only
    // when the worker holds every commit in the log.
    pub fn checkpoint(&mut self) -> Result<(), StorageError> {
        let length = fs::metadata(&self.wal)
            .ignore_not_found()?
            .map_or(0, |metadata| metadata.len());
        if length <= CHECKPOINT_WAL_BYTES || self.transaction.is_some() {
            return Ok(());
        }

        let _trusted = self.trust();
        let busy: i64 =
            self.connection
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy == 0 {
            self.shipped = 0;
        }
        Ok(())
    }
}

// What user SQL may do: no other files, no transactions of its own, no
// pragmas that change the database, and nothing on the runtime's tables.
fn authorize(action: AuthAction<'_>) -> Authorization {
    let table = match action {
        AuthAction::Pragma {
            pragma_name,
            pragma_value,
        } => {
            return if pragma_value.is_none() && READ_PRAGMAS.contains(&pragma_name) {
                Authorization::Allow
            } else {
                Authorization::Deny
            };
        }
        AuthAction::Attach { .. }
        | AuthAction::Detach { .. }
        | AuthAction::Transaction { .. }
        | AuthAction::Savepoint { .. }
        | AuthAction::Unknown { .. } => return Authorization::Deny,
        AuthAction::CreateIndex { table_name, .. }
        | AuthAction::CreateTable { table_name }
        | AuthAction::CreateTempIndex { table_name, .. }
        | AuthAction::CreateTempTable { table_name }
        | AuthAction::CreateTempTrigger { table_name, .. }
        | AuthAction::CreateTrigger { table_name, .. }
        | AuthAction::Delete { table_name }
        | AuthAction::DropIndex { table_name, .. }
        | AuthAction::DropTable { table_name }
        | AuthAction::DropTempIndex { table_name, .. }
        | AuthAction::DropTempTable { table_name }
        | AuthAction::DropTempTrigger { table_name, .. }
        | AuthAction::DropTrigger { table_name, .. }
        | AuthAction::Insert { table_name }
        | AuthAction::Read { table_name, .. }
        | AuthAction::Update { table_name, .. }
        | AuthAction::AlterTable { table_name, .. }
        | AuthAction::Analyze { table_name }
        | AuthAction::CreateVtable { table_name, .. }
        | AuthAction::DropVtable { table_name, .. } => table_name,
        AuthAction::CreateView { view_name }
        | AuthAction::CreateTempView { view_name }
        | AuthAction::DropView { view_name }
        | AuthAction::DropTempView { view_name } => view_name,
        AuthAction::Reindex { index_name } => index_name,
        _ => return Authorization::Allow,
    };
    // SQLite names are case-insensitive, so `_CAPSID_KV` is the same table.
    if table
        .get(..HIDDEN_PREFIX.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(HIDDEN_PREFIX))
    {
        Authorization::Deny
    } else {
        Authorization::Allow
    }
}
