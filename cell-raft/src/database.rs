//! A state machine made of named SQLite databases.
//!
//! Each command is a SQLite session changeset for one database. Every database
//! records the last entry it has applied, in the same transaction as the
//! changes, so each one is always exactly the state after its recorded entry.
//! Entries for other databases only advance that record. After a crash between
//! databases, Raft re-applies from the oldest record and each database skips
//! what it already has. Snapshots are copies of every database.

use std::{
    fs,
    io::{self, Cursor},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, storage::RaftStateMachine,
};
use rusqlite::{
    Connection, MAIN_DB, OptionalExtension, backup::Progress, params, session::ConflictAction,
};

use serde::{Deserialize, Serialize};

use crate::{
    BasicNode, NodeId, TypeConfig, base64,
    log::{connect, read_meta, write_meta},
};

#[cfg(test)]
mod tests;

/// Table recording, inside each database, the last entry applied to it.
pub const APPLIED_TABLE: &str = "raft_applied";
/// Log metadata recording the last entry applied to every database.
const PROGRESS: &str = "progress";

/// Index of the last entry applied to a machine database, read offline.
pub fn applied_index(database: &Connection) -> io::Result<Option<u64>> {
    let exists: bool = database
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
            [APPLIED_TABLE],
            |row| row.get(0),
        )
        .map_err(io::Error::other)?;
    if !exists {
        return Ok(None);
    }
    applied(database)
        .map(|(log_id, _)| log_id.map(|log_id| log_id.index))
        .map_err(|error| io::Error::other(error.to_string()))
}

/// Whether the database `name` has applied every logged entry that targets
/// it, read offline without changing either file.
pub fn caught_up(log: &Path, name: &str, database: &Connection) -> io::Result<bool> {
    let log = Connection::open_with_flags(log, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    let progress = read_meta::<Applied>(&log, PROGRESS)
        .map_err(|error| io::Error::other(error.to_string()))?
        .and_then(|(log_id, _)| log_id)
        .map_or(0, |log_id| log_id.index);
    let last: Option<i64> = log
        .query_row("SELECT MAX(position) FROM raft_log", [], |row| row.get(0))
        .map_err(io::Error::other)?;
    if last.is_some_and(|last| last as u64 > progress) {
        return Ok(false);
    }
    let from = applied_index(database)?.unwrap_or(0);
    let mut statement = log
        .prepare("SELECT record FROM raft_log WHERE position>?1 AND position<=?2")
        .map_err(io::Error::other)?;
    let records = statement
        .query_map(params![from as i64, progress as i64], |row| {
            row.get::<_, String>(0)
        })
        .map_err(io::Error::other)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    for record in records {
        let entry: Entry<TypeConfig> = serde_json::from_str(&record).map_err(io::Error::other)?;
        if let EntryPayload::Normal(command) = entry.payload
            && serde_json::from_str::<Command>(&command)
                .map_err(io::Error::other)?
                .database
                == name
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    database: String,
    changeset: String,
}

/// Encode a changeset for one named database as a command for [`DatabaseStore`].
pub fn changeset_command(database: &str, changeset: &[u8]) -> String {
    serde_json::to_string(&Command {
        database: database.to_owned(),
        changeset: base64::encode(changeset),
    })
    .unwrap_or_default()
}

fn failed(error: impl std::error::Error + 'static) -> StorageError<NodeId> {
    StorageIOError::write(&error).into()
}

type Applied = (Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>);

fn applied(connection: &Connection) -> Result<Applied, StorageError<NodeId>> {
    let record: Option<(String, String)> = connection
        .query_row(
            &format!("SELECT log_id, membership FROM {APPLIED_TABLE} WHERE id=1"),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(failed)?;
    match record {
        None => Ok((None, StoredMembership::default())),
        Some((log_id, membership)) => Ok((
            serde_json::from_str(&log_id).map_err(failed)?,
            serde_json::from_str(&membership).map_err(failed)?,
        )),
    }
}

fn record_applied(connection: &Connection, applied: &Applied) -> Result<(), StorageError<NodeId>> {
    connection
        .execute(
            &format!(
                "INSERT INTO {APPLIED_TABLE}(id,log_id,membership) VALUES(1,?1,?2)
                 ON CONFLICT(id) DO UPDATE SET log_id=excluded.log_id, membership=excluded.membership"
            ),
            params![
                serde_json::to_string(&applied.0).map_err(failed)?,
                serde_json::to_string(&applied.1).map_err(failed)?
            ],
        )
        .map_err(failed)?;
    Ok(())
}

struct Database {
    name: String,
    path: PathBuf,
    connection: Mutex<Connection>,
}

impl Database {
    /// Apply the entries that target this database and are newer than its
    /// record, then record the last one, in one transaction. Entries for other
    /// databases never touch this one, so a writer holding another database's
    /// lock cannot block this apply.
    fn apply(&self, entries: &[Entry<TypeConfig>]) -> Result<(), StorageError<NodeId>> {
        let mut targeted = Vec::new();
        for entry in entries {
            if let EntryPayload::Normal(command) = &entry.payload {
                let command: Command = serde_json::from_str(command).map_err(failed)?;
                if command.database == self.name {
                    targeted.push((entry.log_id, command));
                }
            }
        }
        if targeted.is_empty() {
            return Ok(());
        }
        let mut connection = self.lock();
        let transaction = connection.transaction().map_err(failed)?;
        let mut record = applied(&transaction)?;
        for (log_id, command) in targeted {
            if record
                .0
                .is_some_and(|applied| applied.index >= log_id.index)
            {
                continue;
            }
            let changeset = base64::decode(&command.changeset).map_err(failed)?;
            // Members apply the same changesets to the same states, so a
            // conflict means divergence; stop rather than guess.
            transaction
                .apply_strm(
                    &mut changeset.as_slice(),
                    None::<fn(&str) -> bool>,
                    |_, _| ConflictAction::SQLITE_CHANGESET_ABORT,
                )
                .map_err(failed)?;
            record.0 = Some(log_id);
        }
        record_applied(&transaction, &record)?;
        transaction.commit().map_err(failed)
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn scratch(&self) -> PathBuf {
        let mut name = self.path.as_os_str().to_owned();
        name.push(format!(".snapshot-{}", std::process::id()));
        PathBuf::from(name)
    }

    fn copy(&self) -> Result<Vec<u8>, StorageError<NodeId>> {
        let scratch = self.scratch();
        let _ = fs::remove_file(&scratch);
        self.lock()
            .backup(MAIN_DB, &scratch, None)
            .map_err(failed)?;
        let data = fs::read(&scratch).map_err(failed);
        let _ = fs::remove_file(&scratch);
        data
    }

    fn replace(&self, data: &[u8]) -> io::Result<()> {
        let scratch = self.scratch();
        fs::write(&scratch, data)?;
        let restored = self
            .lock()
            .restore(MAIN_DB, &scratch, None::<fn(Progress)>)
            .map_err(io::Error::other);
        let _ = fs::remove_file(&scratch);
        restored
    }
}

/// Snapshot data: every database's copy, in order.
fn encode_copies(copies: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut data = Vec::new();
    for (name, copy) in copies {
        data.extend_from_slice(&(name.len() as u32).to_be_bytes());
        data.extend_from_slice(name.as_bytes());
        data.extend_from_slice(&(copy.len() as u64).to_be_bytes());
        data.extend_from_slice(copy);
    }
    data
}

fn decode_copies(mut data: &[u8]) -> io::Result<Vec<(String, Vec<u8>)>> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid database snapshot");
    let take = |length: usize, data: &mut &[u8]| -> io::Result<Vec<u8>> {
        if data.len() < length {
            return Err(invalid());
        }
        let (head, tail) = data.split_at(length);
        *data = tail;
        Ok(head.to_vec())
    };
    let mut copies = Vec::new();
    while !data.is_empty() {
        let name_length =
            u32::from_be_bytes(take(4, &mut data)?.try_into().map_err(|_| invalid())?) as usize;
        let name = String::from_utf8(take(name_length, &mut data)?).map_err(|_| invalid())?;
        let copy_length =
            u64::from_be_bytes(take(8, &mut data)?.try_into().map_err(|_| invalid())?);
        let copy = take(
            usize::try_from(copy_length).map_err(|_| invalid())?,
            &mut data,
        )?;
        copies.push((name, copy));
    }
    Ok(copies)
}

/// The member's database state machine. Clones share the connections.
#[derive(Clone)]
pub struct DatabaseStore {
    databases: Arc<Vec<Database>>,
    log: Arc<Mutex<Connection>>,
}

impl DatabaseStore {
    /// Open the named machine databases. The first holds the group's
    /// membership. Snapshots are kept in the member's log database at `log`.
    pub fn open(databases: &[(&str, &Path)], log: &Path) -> io::Result<Self> {
        let mut opened = Vec::new();
        for (name, path) in databases {
            // The log is the durable record. A crash loses only whole
            // transactions with their applied entry, which Raft re-applies, so
            // `synchronous=NORMAL` avoids a second fsync.
            let connection = Connection::open(path).map_err(io::Error::other)?;
            connection
                .execute_batch(&format!(
                    "PRAGMA journal_mode=WAL;
                     PRAGMA synchronous=NORMAL;
                     CREATE TABLE IF NOT EXISTS {APPLIED_TABLE} (id INTEGER PRIMARY KEY CHECK (id = 1),
                        log_id TEXT NOT NULL, membership TEXT NOT NULL);"
                ))
                .map_err(io::Error::other)?;
            opened.push(Database {
                name: (*name).to_owned(),
                path: path.to_path_buf(),
                connection: Mutex::new(connection),
            });
        }
        if opened.is_empty() {
            return Err(io::Error::other("a database machine needs a database"));
        }
        let store = Self {
            databases: Arc::new(opened),
            log: Arc::new(Mutex::new(connect(log)?)),
        };
        store.catch_up()?;
        Ok(store)
    }

    fn log(&self) -> MutexGuard<'_, Connection> {
        self.log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Bring every database up to the recorded progress. A database restored
    /// from an old backup, deleted, or left behind by a crash re-applies its own
    /// entries from the log. When some of them were purged, it is first
    /// replaced by its copy in the snapshot.
    fn catch_up(&self) -> io::Result<()> {
        let (progress, _) = self
            .state()
            .map_err(|error| io::Error::other(error.to_string()))?;
        let Some(progress) = progress else {
            return Ok(());
        };
        let log = self.log();
        let first: Option<i64> = log
            .query_row("SELECT MIN(position) FROM raft_log", [], |row| row.get(0))
            .map_err(io::Error::other)?;
        let first = first.map_or(progress.index + 1, |first| first as u64);
        for database in self.databases.iter() {
            let mut from = applied(&database.lock())
                .map_err(|error| io::Error::other(error.to_string()))?
                .0
                .map_or(0, |log_id| log_id.index);
            if from >= progress.index {
                continue;
            }
            if from + 1 < first {
                let (meta, copies) = read_snapshot(&log)?
                    .ok_or_else(|| io::Error::other("purged entries have no snapshot"))?;
                let copy = copies
                    .iter()
                    .find(|(name, _)| *name == database.name)
                    .ok_or_else(|| io::Error::other("snapshot lacks a machine database"))?;
                database.replace(&copy.1)?;
                from = meta.last_log_id.map_or(0, |log_id| log_id.index);
            }
            let mut statement = log
                .prepare("SELECT record FROM raft_log WHERE position>?1 AND position<=?2 ORDER BY position")
                .map_err(io::Error::other)?;
            let entries = statement
                .query_map(params![from as i64, progress.index as i64], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(io::Error::other)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(io::Error::other)?
                .iter()
                .map(|record| serde_json::from_str::<Entry<TypeConfig>>(record))
                .collect::<Result<Vec<_>, _>>()
                .map_err(io::Error::other)?;
            database
                .apply(&entries)
                .map_err(|error| io::Error::other(error.to_string()))?;
        }
        Ok(())
    }

    fn state(&self) -> Result<Applied, StorageError<NodeId>> {
        Ok(read_meta(&self.log(), PROGRESS)?.unwrap_or_default())
    }

    /// Index of the last entry applied to every database.
    pub fn applied(&self) -> io::Result<Option<u64>> {
        self.state()
            .map(|(log_id, _)| log_id.map(|log_id| log_id.index))
            .map_err(|error| io::Error::other(error.to_string()))
    }

    fn save(
        &self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        data: &[u8],
    ) -> Result<(), StorageError<NodeId>> {
        self.log()
            .execute(
                "INSERT INTO raft_snapshot(id,meta,data) VALUES(1,?1,?2)
                 ON CONFLICT(id) DO UPDATE SET meta=excluded.meta, data=excluded.data",
                params![
                    serde_json::to_string(meta).map_err(failed)?,
                    base64::encode(data)
                ],
            )
            .map_err(failed)?;
        Ok(())
    }
}

type Copies = Vec<(String, Vec<u8>)>;

fn read_snapshot(
    log: &Connection,
) -> io::Result<Option<(SnapshotMeta<NodeId, BasicNode>, Copies)>> {
    let record: Option<(String, String)> = log
        .query_row(
            "SELECT meta, data FROM raft_snapshot WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(io::Error::other)?;
    record
        .map(|(meta, data)| {
            Ok((
                serde_json::from_str(&meta).map_err(io::Error::other)?,
                decode_copies(&base64::decode(&data)?)?,
            ))
        })
        .transpose()
}

impl RaftSnapshotBuilder<TypeConfig> for DatabaseStore {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        // Apply runs on the same task, so every database is at the same entry.
        let (last_log_id, last_membership) = self.state()?;
        let mut copies = Vec::new();
        for database in self.databases.iter() {
            copies.push((database.name.clone(), database.copy()?));
        }
        let data = encode_copies(&copies);
        let meta = SnapshotMeta {
            last_log_id,
            last_membership,
            snapshot_id: format!(
                "{}-{}",
                last_log_id.map_or(0, |log_id| log_id.index),
                uuid_like()
            ),
        };
        self.save(&meta, &data)?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

/// A unique suffix without a random number dependency.
fn uuid_like() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos())
}

impl RaftStateMachine<TypeConfig> for DatabaseStore {
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<Applied, StorageError<NodeId>> {
        self.state()
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<String>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        for database in self.databases.iter() {
            database.apply(&entries)?;
        }
        let mut progress = self.state()?;
        for entry in &entries {
            progress.0 = Some(entry.log_id);
            if let EntryPayload::Membership(membership) = &entry.payload {
                progress.1 = StoredMembership::new(Some(entry.log_id), membership.clone());
            }
        }
        // Written after the databases: a crash in between only re-applies
        // entries, which each database skips by its own record.
        write_meta(&self.log(), PROGRESS, &progress)?;
        Ok(vec![String::new(); entries.len()])
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let data = snapshot.into_inner();
        let copies = decode_copies(&data).map_err(failed)?;
        for database in self.databases.iter() {
            let copy = copies
                .iter()
                .find(|(name, _)| *name == database.name)
                .ok_or_else(|| failed(io::Error::other("snapshot lacks a machine database")))?;
            database.replace(&copy.1).map_err(failed)?;
        }
        write_meta(
            &self.log(),
            PROGRESS,
            &(meta.last_log_id, meta.last_membership.clone()),
        )?;
        self.save(meta, &data)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let record: Option<(String, String)> = self
            .log()
            .query_row(
                "SELECT meta, data FROM raft_snapshot WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(failed)?;
        record
            .map(|(meta, data)| {
                Ok(Snapshot {
                    meta: serde_json::from_str(&meta).map_err(failed)?,
                    snapshot: Box::new(Cursor::new(base64::decode(&data).map_err(failed)?)),
                })
            })
            .transpose()
    }
}
