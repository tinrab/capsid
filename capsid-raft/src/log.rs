use std::{
    fmt::Debug,
    ops::{Bound, RangeBounds},
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};

use openraft::{
    Entry, LogId, LogState, OptionalSend, RaftLogReader, StorageError, Vote,
    storage::{LogFlushed, RaftLogStorage},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::{NodeId, Result, TypeConfig, error::storage};

const PURGED: &str = "purged";

const VOTE: &str = "vote";

#[derive(Clone)]
pub struct LogStore {
    connection: Arc<Mutex<Connection>>,
}

pub(crate) fn connect(path: &Path) -> Result<Connection> {
    let connection = Connection::open(path)?;
    connection.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL;
         CREATE TABLE IF NOT EXISTS raft_log (position INTEGER PRIMARY KEY, record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
    )?;
    Ok(connection)
}

fn position(index: u64) -> i64 {
    i64::try_from(index).unwrap_or(i64::MAX)
}

pub(crate) fn read_meta<T: DeserializeOwned>(
    connection: &Connection,
    key: &str,
) -> Result<Option<T>> {
    let value = connection
        .query_row("SELECT value FROM raft_meta WHERE key=?1", [key], |row| {
            row.get::<_, String>(0)
        })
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
    connection.execute(
        "INSERT INTO raft_meta(key,value) VALUES(?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, serde_json::to_string(value)?],
    )?;
    Ok(())
}

pub(crate) fn first_index(connection: &Connection) -> Result<Option<u64>> {
    let first: Option<i64> =
        connection.query_row("SELECT MIN(position) FROM raft_log", [], |row| row.get(0))?;
    Ok(first.and_then(|first| u64::try_from(first).ok()))
}

pub(crate) fn last_index(connection: &Connection) -> Result<Option<u64>> {
    let last: Option<i64> =
        connection.query_row("SELECT MAX(position) FROM raft_log", [], |row| row.get(0))?;
    Ok(last.and_then(|last| u64::try_from(last).ok()))
}

pub(crate) fn entries(
    connection: &Connection,
    start: u64,
    end: u64,
) -> Result<Vec<Entry<TypeConfig>>> {
    let mut statement = connection.prepare(
        "SELECT record FROM raft_log WHERE position>=?1 AND position<?2 ORDER BY position",
    )?;
    let records = statement
        .query_map(params![position(start), position(end)], |row| {
            row.get::<_, String>(0)
        })?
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

    pub fn label(&self, key: &str) -> Result<Option<String>> {
        read_meta(&self.lock(), &label_key(key))
    }

    pub fn remove_label(&self, key: &str) -> Result<()> {
        self.lock()
            .execute("DELETE FROM raft_meta WHERE key=?1", [label_key(key)])?;
        Ok(())
    }

    pub fn set_label(&self, key: &str, value: &str) -> Result<()> {
        write_meta(&self.lock(), &label_key(key), &value)
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn append_entries(&self, entries: impl IntoIterator<Item = Entry<TypeConfig>>) -> Result<()> {
        let mut connection = self.lock();
        let transaction = connection.transaction()?;
        for entry in entries {
            transaction.execute(
                "INSERT OR REPLACE INTO raft_log(position,record) VALUES(?1,?2)",
                params![position(entry.log_id.index), serde_json::to_string(&entry)?],
            )?;
        }

        transaction.commit()?;
        Ok(())
    }

    fn purge_through(&self, log_id: LogId<NodeId>) -> Result<()> {
        let mut connection = self.lock();
        let transaction = connection.transaction()?;
        write_meta(&transaction, PURGED, &log_id)?;
        transaction.execute(
            "DELETE FROM raft_log WHERE position<=?1",
            [position(log_id.index)],
        )?;
        transaction.commit()?;
        Ok(())
    }

    fn state(&self) -> Result<LogState<TypeConfig>> {
        let connection = self.lock();
        let last_purged_log_id: Option<LogId<NodeId>> = read_meta(&connection, PURGED)?;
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
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<Entry<TypeConfig>>, StorageError<NodeId>> {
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
        entries(&self.lock(), start, end).map_err(storage)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(
        &mut self,
    ) -> std::result::Result<LogState<TypeConfig>, StorageError<NodeId>> {
        self.state().map_err(storage)
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(
        &mut self,
        vote: &Vote<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        write_meta(&self.lock(), VOTE, vote).map_err(storage)
    }

    async fn read_vote(
        &mut self,
    ) -> std::result::Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        read_meta(&self.lock(), VOTE).map_err(storage)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> std::result::Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.append_entries(entries).map_err(storage)?;
        // The transaction committed with `synchronous=FULL`, so it is durable.
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        self.lock()
            .execute(
                "DELETE FROM raft_log WHERE position>=?1",
                [position(log_id.index)],
            )
            .map_err(storage)?;
        Ok(())
    }

    async fn purge(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        self.purge_through(log_id).map_err(storage)
    }
}
