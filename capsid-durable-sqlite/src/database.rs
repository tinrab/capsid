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
use capsid_protocol::{durable::MAX_COMMIT_BYTES, time::UnixMillis};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension as _, Params,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
    params_from_iter,
    types::Value,
};

use crate::{
    conversion::to_i32,
    error::{Error, Result},
    files,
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

const COMMITTED: &str = "SELECT sequence, generation FROM _capsid_meta WHERE id = 1";

const SET_COMMITTED: &str = "UPDATE _capsid_meta SET sequence = ?1, generation = ?2 WHERE id = 1";

const ALARM: &str = "SELECT alarm FROM _capsid_meta WHERE id = 1";

const SET_ALARM: &str = "UPDATE _capsid_meta SET alarm = ?1 WHERE id = 1";

const VALUE: &str = "SELECT value FROM _capsid_kv WHERE key = ?1";

const VALUES_FROM: &str = "SELECT key, value FROM _capsid_kv WHERE key >= ?1 ORDER BY key";

const PUT_VALUE: &str = "
    INSERT INTO _capsid_kv (key, value) VALUES (?1, ?2)
    ON CONFLICT (key) DO UPDATE SET value = excluded.value
";

const DELETE_VALUE: &str = "DELETE FROM _capsid_kv WHERE key = ?1";

const STEP: &str = "SELECT value FROM _capsid_steps WHERE name = ?1";

const RECORD_STEP: &str = "
    INSERT INTO _capsid_steps (name, value) VALUES (?1, ?2)
    ON CONFLICT (name) DO NOTHING
";

const DELETE_STEP: &str = "DELETE FROM _capsid_steps WHERE name = ?1";

const CHECKPOINT: &str = "PRAGMA wal_checkpoint(TRUNCATE)";

// How many of SQLite's virtual machine instructions run between two looks at
// whether a statement must stop.
const STOP_CHECK_INSTRUCTIONS: i32 = 10_000;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transaction {
    None,

    // Open, with nothing written yet, so its end commits nothing.
    Clean,

    Written,
}

impl Transaction {
    fn wrote(&mut self) {
        if *self == Self::Clean {
            *self = Self::Written;
        }
    }
}

// One object's SQLite database in write-ahead log mode, with automatic
// checkpoints off, so each commit's pages can be read from the log.
pub struct Database {
    connection: Connection,

    wal: PathBuf,

    page_size: u32,

    // The log offset after the last commit already read.
    shipped: u64,

    transaction: Transaction,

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
    pub fn create(path: &Path, storage_mib: u32) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let connection = Connection::open(path)?;
        connection.pragma_update(None, "page_size", PAGE_SIZE)?;
        let mut database = Self::configure(connection, path, storage_mib)?;
        database.begin()?;
        database.transaction.wrote();
        {
            let _trusted = database.trust();
            database.connection.execute_batch(SCHEMA)?;
        }
        Ok(database)
    }

    // The database already at `path`, with the commit it holds.
    pub fn open(path: &Path, storage_mib: u32) -> Result<(Self, Meta)> {
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let database = Self::configure(connection, path, storage_mib)?;
        let meta = {
            let _trusted = database.trust();
            database.connection.query_row(COMMITTED, [], |row| {
                Ok(Meta {
                    sequence: row.get(0)?,
                    generation: row.get(1)?,
                })
            })?
        };
        Ok((database, meta))
    }

    fn configure(connection: Connection, path: &Path, storage_mib: u32) -> Result<Self> {
        let mode: String =
            connection.pragma_update_and_check(None, "journal_mode", "wal", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::JournalMode(mode));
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
            transaction: Transaction::None,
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
    pub fn begin(&mut self) -> Result<bool> {
        if self.transaction != Transaction::None {
            return Ok(false);
        }

        {
            let _trusted = self.trust();
            self.connection.execute_batch("BEGIN")?;
        }

        self.transaction = Transaction::Clean;
        Ok(true)
    }

    // Runs one statement of user SQL and returns every row it yields. SQLite
    // asks `stop` as the statement runs, and ends it once that is true.
    pub fn sql(
        &mut self,
        query: &str,
        params: &[Value],
        stop: impl FnMut() -> bool + Send + 'static,
    ) -> Result<Rows> {
        self.connection
            .progress_handler(STOP_CHECK_INSTRUCTIONS, Some(stop))?;
        let result = self.run(query, params);
        self.connection.progress_handler(0, None::<fn() -> bool>)?;
        match result {
            Err(error) if error.is_interrupted() => Err(Error::Stopped),
            result => result,
        }
    }

    fn run(&mut self, query: &str, params: &[Value]) -> Result<Rows> {
        let mut statement = self.connection.prepare(query)?;
        if !statement.readonly() {
            self.transaction.wrote();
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

    // The JSON text that `query` finds under `name`.
    fn find(&self, query: &str, name: &str) -> Result<Option<String>> {
        let _trusted = self.trust();
        Ok(self
            .connection
            .prepare_cached(query)?
            .query_row([name], |row| row.get(0))
            .optional()?)
    }

    // Runs one of the runtime's own writes; true when it changed a row.
    fn change(&mut self, query: &str, params: impl Params) -> Result<bool> {
        let _trusted = self.trust();
        let changed = self.connection.prepare_cached(query)?.execute(params)?;
        if changed > 0 {
            self.transaction.wrote();
        }
        Ok(changed > 0)
    }

    pub fn get(&self, key: &str) -> Result<Option<String>> {
        self.find(VALUE, key)
    }

    pub fn put(&mut self, key: &str, value: &str) -> Result<()> {
        self.change(PUT_VALUE, [key, value])?;
        Ok(())
    }

    pub fn delete(&mut self, key: &str) -> Result<bool> {
        self.change(DELETE_VALUE, [key])
    }

    // The JSON result a step of this name recorded.
    pub fn step(&self, name: &str) -> Result<Option<String>> {
        self.find(STEP, name)
    }

    // The first result of a name counts.
    pub fn record_step(&mut self, name: &str, value: &str) -> Result<()> {
        self.change(RECORD_STEP, [name, value])?;
        Ok(())
    }

    pub fn delete_step(&mut self, name: &str) -> Result<bool> {
        self.change(DELETE_STEP, [name])
    }

    // The keys that start with `prefix`, in order, with their JSON values.
    pub fn list(&self, prefix: &str, limit: Option<usize>) -> Result<Vec<(String, String)>> {
        let _trusted = self.trust();
        let mut statement = self.connection.prepare_cached(VALUES_FROM)?;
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
    pub fn alarm(&self) -> Result<Option<UnixMillis>> {
        let _trusted = self.trust();
        let alarm: Option<u64> = self.connection.query_row(ALARM, [], |row| row.get(0))?;
        Ok(alarm.map(UnixMillis::from_ms))
    }

    // Sets or clears the object's alarm in the open transaction.
    pub fn set_alarm(&mut self, alarm: Option<UnixMillis>) -> Result<()> {
        self.change(SET_ALARM, [alarm.map(UnixMillis::as_ms)])?;
        Ok(())
    }

    // Ends the turn's transaction: commits it as commit `meta` when it wrote
    // and returns the pages it put in the log, or rolls it back.
    //
    // Ported in spirit from workerd's `ActorSqlite` implicit transaction
    // (`src/workerd/io/actor-sqlite.c++`, Apache-2.0): every write of one
    // turn of the event loop lands in one transaction, committed after it.
    pub fn finish(&mut self, meta: Meta) -> Result<Option<Frames>> {
        if self.transaction != Transaction::Written {
            self.rollback()?;
            return Ok(None);
        }

        self.transaction = Transaction::None;
        let _trusted = self.trust();
        self.connection
            .execute(SET_COMMITTED, (meta.sequence, meta.generation))?;
        self.connection.execute_batch("COMMIT")?;
        let frames = wal::read(&self.wal, self.shipped, self.page_size)?;
        self.shipped = frames.end;
        if frames.pages.is_empty() {
            return Ok(None);
        }

        let bytes = len_u64(frames.pages.len()).saturating_mul(u64::from(self.page_size));
        if bytes > MAX_COMMIT_BYTES {
            return Err(Error::TooLarge { bytes });
        }
        Ok(Some(frames))
    }

    pub fn rollback(&mut self) -> Result<()> {
        if self.transaction == Transaction::None {
            return Ok(());
        }

        self.transaction = Transaction::None;
        let _trusted = self.trust();
        self.connection.execute_batch("ROLLBACK")?;
        Ok(())
    }

    // Moves the log into the database file once it is long; call it only
    // when the worker holds every commit in the log.
    pub fn checkpoint(&mut self) -> Result<()> {
        let length = fs::metadata(&self.wal)
            .ignore_not_found()?
            .map_or(0, |metadata| metadata.len());
        if length <= CHECKPOINT_WAL_BYTES || self.transaction != Transaction::None {
            return Ok(());
        }

        let _trusted = self.trust();
        let busy: i64 = self
            .connection
            .query_row(CHECKPOINT, [], |row| row.get(0))?;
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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    const ENDLESS: &str =
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT max(i) FROM n";

    #[test]
    fn test_a_statement_ends_once_it_must_stop_and_the_next_one_runs() -> Result {
        let directory = tempfile::tempdir()?;
        let mut database = Database::create(&directory.path().join("object.db"), 1)?;
        let mut asked = 0;
        let stopped = database.sql(ENDLESS, &[], move || {
            asked += 1;
            asked == 3
        });
        assert!(matches!(stopped, Err(Error::Stopped)));

        let rows = database.sql("SELECT 7", &[], || false)?;
        assert_eq!(rows.rows, [[Value::Integer(7)]]);
        Ok(())
    }

    #[test]
    fn test_only_a_transaction_that_wrote_becomes_a_commit() -> Result {
        let directory = tempfile::tempdir()?;
        let mut database = Database::create(&directory.path().join("object.db"), 1)?;
        let meta = |sequence| Meta {
            sequence,
            generation: 1,
        };
        assert!(database.finish(meta(1))?.is_some());

        assert!(database.begin()?);
        assert!(!database.begin()?);
        assert_eq!(database.get("name")?, None);
        assert!(!database.delete("name")?);
        assert!(database.finish(meta(2))?.is_none());

        database.begin()?;
        database.put("name", "1")?;
        assert!(database.finish(meta(2))?.is_some());
        assert_eq!(database.get("name")?.as_deref(), Some("1"));
        Ok(())
    }
}
