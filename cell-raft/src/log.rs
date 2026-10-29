//! Durable Raft log and vote in SQLite. Every write commits before returning.

use std::{
    fmt::Debug,
    io,
    ops::{Bound, RangeBounds},
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};

use openraft::{
    Entry, LogId, LogState, OptionalSend, RaftLogReader, StorageError, StorageIOError, Vote,
    storage::{LogFlushed, RaftLogStorage},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::{NodeId, TypeConfig};

/// The member's log. Clones share one connection.
#[derive(Clone)]
pub struct LogStore {
    connection: Arc<Mutex<Connection>>,
    // An in-memory machine replays the committed log on start, so it needs the
    // committed index. A database machine records its applied entry with its
    // state, so writing the index on every commit would only add an fsync.
    track_committed: bool,
}

pub(crate) fn connect(path: &Path) -> io::Result<Connection> {
    let connection = Connection::open(path).map_err(io::Error::other)?;
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS raft_log (position INTEGER PRIMARY KEY, record TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS raft_snapshot (id INTEGER PRIMARY KEY CHECK (id = 1),
                meta TEXT NOT NULL, data TEXT NOT NULL);",
        )
        .map_err(io::Error::other)?;
    Ok(connection)
}

fn failed(error: impl std::error::Error + 'static) -> StorageError<NodeId> {
    StorageIOError::write(&error).into()
}

fn position(index: u64) -> i64 {
    i64::try_from(index).unwrap_or(i64::MAX)
}

pub(crate) fn read_meta<T: DeserializeOwned>(
    connection: &Connection,
    key: &str,
) -> Result<Option<T>, StorageError<NodeId>> {
    connection
        .query_row("SELECT value FROM raft_meta WHERE key=?1", [key], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .map_err(failed)?
        .map(|value| serde_json::from_str(&value).map_err(failed))
        .transpose()
}

pub(crate) fn write_meta<T: Serialize>(
    connection: &Connection,
    key: &str,
    value: &T,
) -> Result<(), StorageError<NodeId>> {
    connection
        .execute(
            "INSERT INTO raft_meta(key,value) VALUES(?1,?2)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, serde_json::to_string(value).map_err(failed)?],
        )
        .map_err(failed)?;
    Ok(())
}

impl LogStore {
    /// Open or create the log in the member's database.
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            connection: Arc::new(Mutex::new(connect(path)?)),
            track_committed: true,
        })
    }

    pub(crate) fn without_committed(mut self) -> Self {
        self.track_committed = false;
        self
    }

    /// Index of the last retained or purged entry.
    pub fn last_index(&self) -> io::Result<Option<u64>> {
        let connection = self.lock();
        let last: Option<i64> = connection
            .query_row("SELECT MAX(position) FROM raft_log", [], |row| row.get(0))
            .map_err(io::Error::other)?;
        let purged: Option<LogId<NodeId>> = read_meta(&connection, "purged")
            .map_err(|error| io::Error::other(error.to_string()))?;
        Ok(last
            .and_then(|last| u64::try_from(last).ok())
            .or(purged.map(|log_id| log_id.index)))
    }

    /// Read an application label kept beside the log, such as a history identity.
    pub fn label(&self, key: &str) -> io::Result<Option<String>> {
        read_meta(&self.lock(), &format!("label:{key}"))
            .map_err(|error| io::Error::other(error.to_string()))
    }

    /// Remove an application label.
    pub fn remove_label(&self, key: &str) -> io::Result<()> {
        self.lock()
            .execute(
                "DELETE FROM raft_meta WHERE key=?1",
                [format!("label:{key}")],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    /// Write an application label kept beside the log.
    pub fn set_label(&self, key: &str, value: &str) -> io::Result<()> {
        write_meta(&self.lock(), &format!("label:{key}"), &value)
            .map_err(|error| io::Error::other(error.to_string()))
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<NodeId>> {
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
        let connection = self.lock();
        let mut statement = connection
            .prepare(
                "SELECT record FROM raft_log WHERE position>=?1 AND position<?2 ORDER BY position",
            )
            .map_err(failed)?;
        let records = statement
            .query_map(params![position(start), position(end)], |row| {
                row.get::<_, String>(0)
            })
            .map_err(failed)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(failed)?;
        records
            .iter()
            .map(|record| serde_json::from_str(record).map_err(failed))
            .collect()
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let connection = self.lock();
        let last_purged_log_id: Option<LogId<NodeId>> = read_meta(&connection, "purged")?;
        let last = connection
            .query_row(
                "SELECT record FROM raft_log ORDER BY position DESC LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(failed)?
            .map(|record| serde_json::from_str::<Entry<TypeConfig>>(&record).map_err(failed))
            .transpose()?;
        Ok(LogState {
            last_purged_log_id,
            last_log_id: last.map(|entry| entry.log_id).or(last_purged_log_id),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        write_meta(&self.lock(), "vote", vote)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        read_meta(&self.lock(), "vote")
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        if !self.track_committed {
            return Ok(());
        }
        write_meta(&self.lock(), "committed", &committed)
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(read_meta::<Option<LogId<NodeId>>>(&self.lock(), "committed")?.flatten())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut connection = self.lock();
            let transaction = connection.transaction().map_err(failed)?;
            for entry in entries {
                transaction
                    .execute(
                        "INSERT OR REPLACE INTO raft_log(position,record) VALUES(?1,?2)",
                        params![
                            position(entry.log_id.index),
                            serde_json::to_string(&entry).map_err(failed)?
                        ],
                    )
                    .map_err(failed)?;
            }
            transaction.commit().map_err(failed)?;
        }
        // The transaction committed with `synchronous=FULL`, so it is durable.
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.lock()
            .execute(
                "DELETE FROM raft_log WHERE position>=?1",
                [position(log_id.index)],
            )
            .map_err(failed)?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut connection = self.lock();
        let transaction = connection.transaction().map_err(failed)?;
        write_meta(&transaction, "purged", &log_id)?;
        transaction
            .execute(
                "DELETE FROM raft_log WHERE position<=?1",
                [position(log_id.index)],
            )
            .map_err(failed)?;
        transaction.commit().map_err(failed)?;
        Ok(())
    }
}
