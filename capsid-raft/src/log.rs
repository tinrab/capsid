use std::{
    fmt::Debug,
    future,
    ops::{Bound, RangeBounds},
    path::Path,
    result,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;
use openraft::{
    Entry, LogId, LogState, OptionalSend, RaftLogReader, StorageError, Vote,
    storage::{LogFlushed, RaftLogStorage},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::{MemberId, Result, TypeConfig, error::storage};

pub(crate) const PURGED: &str = "purged";

pub(crate) const VOTE: &str = "vote";

const SCHEMA: &str = "
    PRAGMA journal_mode=WAL;
    PRAGMA synchronous=FULL;
    PRAGMA secure_delete=ON;
    CREATE TABLE IF NOT EXISTS raft_log (position INTEGER PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);";

const META: &str = "SELECT value FROM raft_meta WHERE key=?1";

const PUT_META: &str = "
    INSERT INTO raft_meta(key, value) VALUES(?1, ?2)
    ON CONFLICT(key) DO UPDATE SET value=excluded.value";

const DELETE_META: &str = "DELETE FROM raft_meta WHERE key=?1";

const FIRST_POSITION: &str = "SELECT MIN(position) FROM raft_log";

const LAST_POSITION: &str = "SELECT MAX(position) FROM raft_log";

const LIST_ENTRIES: &str =
    "SELECT record FROM raft_log WHERE position>=?1 AND position<?2 ORDER BY position";

const PUT_ENTRY: &str = "INSERT OR REPLACE INTO raft_log(position, record) VALUES(?1, ?2)";

const DELETE_ENTRIES_THROUGH: &str = "DELETE FROM raft_log WHERE position<=?1";

const DELETE_ENTRIES_FROM: &str = "DELETE FROM raft_log WHERE position>=?1";

#[derive(Clone)]
pub struct LogStore {
    connection: Arc<Mutex<Connection>>,
}

pub(crate) fn connect(path: &Path) -> Result<Connection> {
    let connection = Connection::open(path)?;
    connection.execute_batch(SCHEMA)?;
    Ok(connection)
}

// The last position SQLite can hold. A read range's bound saturates at it,
// since an unbounded end is `u64::MAX`, past every position.
const MAX_POSITION: u64 = i64::MAX.unsigned_abs();

pub(crate) fn read_meta<T: DeserializeOwned>(
    connection: &Connection,
    key: &str,
) -> Result<Option<T>> {
    let value = connection
        .query_row(META, [key], |row| row.get::<_, String>(0))
        .optional()?;
    Ok(value
        .map(|value| serde_json::from_str(&value))
        .transpose()?)
}

pub(crate) fn write_meta<T: Serialize>(
    connection: &Connection,
    key: &str,
    value: &T,
) -> Result<()> {
    connection.execute(PUT_META, params![key, serde_json::to_string(value)?])?;
    Ok(())
}

pub(crate) fn first_index(connection: &Connection) -> Result<Option<u64>> {
    Ok(connection.query_row(FIRST_POSITION, [], |row| row.get(0))?)
}

pub(crate) fn last_index(connection: &Connection) -> Result<Option<u64>> {
    Ok(connection.query_row(LAST_POSITION, [], |row| row.get(0))?)
}

pub(crate) fn entries(
    connection: &Connection,
    start: u64,
    end: u64,
) -> Result<Vec<Entry<TypeConfig>>> {
    let mut statement = connection.prepare(LIST_ENTRIES)?;
    let records = statement
        .query_map(
            params![start.min(MAX_POSITION), end.min(MAX_POSITION)],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(records
        .iter()
        .map(|record| serde_json::from_str(record))
        .collect::<serde_json::Result<_>>()?)
}

fn label_key(key: &str) -> String {
    format!("label:{key}")
}

impl LogStore {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self {
            connection: Arc::new(Mutex::new(connect(path)?)),
        })
    }

    // Leaves the log of a stopped member as it is.
    pub fn read(path: &Path) -> Result<Self> {
        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    pub fn label(&self, key: &str) -> Result<Option<String>> {
        read_meta(&lock(&self.connection), &label_key(key))
    }

    pub fn remove_label(&self, key: &str) -> Result<()> {
        lock(&self.connection).execute(DELETE_META, [label_key(key)])?;
        Ok(())
    }

    pub fn put_label(&self, key: &str, value: &str) -> Result<()> {
        write_meta(&lock(&self.connection), &label_key(key), &value)
    }

    fn append_entries(&self, entries: impl IntoIterator<Item = Entry<TypeConfig>>) -> Result<()> {
        let mut connection = lock(&self.connection);
        let transaction = connection.transaction()?;
        for entry in entries {
            transaction.execute(
                PUT_ENTRY,
                params![entry.log_id.index, serde_json::to_string(&entry)?],
            )?;
        }

        transaction.commit()?;
        Ok(())
    }

    fn purge_through(&self, log_id: LogId<MemberId>) -> Result<()> {
        let mut connection = lock(&self.connection);
        let transaction = connection.transaction()?;
        write_meta(&transaction, PURGED, &log_id)?;
        transaction.execute(DELETE_ENTRIES_THROUGH, [log_id.index])?;
        transaction.commit()?;
        Ok(())
    }

    fn state(&self) -> Result<LogState<TypeConfig>> {
        let connection = lock(&self.connection);
        let last_purged_log_id: Option<LogId<MemberId>> = read_meta(&connection, PURGED)?;
        let last = match last_index(&connection)? {
            Some(index) => entries(&connection, index, index.saturating_add(1))?.pop(),
            None => None,
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id: last.map(|entry| entry.log_id).or(last_purged_log_id),
        })
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Future<Output = result::Result<Vec<Entry<TypeConfig>>, StorageError<MemberId>>> + Send
    {
        let start = match range.start_bound() {
            Bound::Included(index) => *index,
            Bound::Excluded(index) => index + 1,
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(index) => index.saturating_add(1),
            Bound::Excluded(index) => *index,
            Bound::Unbounded => u64::MAX,
        };
        future::ready(entries(&lock(&self.connection), start, end).map_err(storage))
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    fn get_log_state(
        &mut self,
    ) -> impl Future<Output = result::Result<LogState<TypeConfig>, StorageError<MemberId>>> + Send
    {
        future::ready(self.state().map_err(storage))
    }

    fn get_log_reader(&mut self) -> impl Future<Output = Self::LogReader> + Send {
        future::ready(self.clone())
    }

    fn save_vote(
        &mut self,
        vote: &Vote<MemberId>,
    ) -> impl Future<Output = result::Result<(), StorageError<MemberId>>> + Send {
        future::ready(write_meta(&lock(&self.connection), VOTE, vote).map_err(storage))
    }

    fn read_vote(
        &mut self,
    ) -> impl Future<Output = result::Result<Option<Vote<MemberId>>, StorageError<MemberId>>> + Send
    {
        future::ready(read_meta(&lock(&self.connection), VOTE).map_err(storage))
    }

    fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> impl Future<Output = result::Result<(), StorageError<MemberId>>> + Send
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let appended = self.append_entries(entries).map_err(storage);
        if appended.is_ok() {
            // The transaction committed with `synchronous=FULL`, so it is durable.
            callback.log_io_completed(Ok(()));
        }
        future::ready(appended)
    }

    fn truncate(
        &mut self,
        log_id: LogId<MemberId>,
    ) -> impl Future<Output = result::Result<(), StorageError<MemberId>>> + Send {
        future::ready(
            lock(&self.connection)
                .execute(DELETE_ENTRIES_FROM, [log_id.index])
                .map(|_| ())
                .map_err(storage),
        )
    }

    fn purge(
        &mut self,
        log_id: LogId<MemberId>,
    ) -> impl Future<Output = result::Result<(), StorageError<MemberId>>> + Send {
        future::ready(self.purge_through(log_id).map_err(storage))
    }
}
