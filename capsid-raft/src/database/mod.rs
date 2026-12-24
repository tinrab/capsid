mod backup;

use std::{
    collections::BTreeSet,
    fs::File,
    future,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    result, slice,
    sync::{Arc, Mutex},
};

pub use backup::{
    LogEnd, Restored, backup, backup_index, compact, log_end, restore, salvage, seed,
};
use capsid_core::{Scratch, frame, sync::lock};
use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StoredMembership, storage::RaftStateMachine,
};
use rusqlite::{
    Connection, Error as SqliteError, ErrorCode, MAIN_DB, OpenFlags, OptionalExtension,
    TransactionBehavior, backup::Progress, params, session::ConflictAction,
};
use serde::{Deserialize, Serialize};
use tokio::fs;

use crate::{
    BasicNode, Error, MemberId, Outcome, Result, TypeConfig,
    error::storage,
    log::{self, connect, first_index, last_index, read_meta, write_meta},
    snapshot::{self, Files},
};

const APPLIED_TABLE: &str = "raft_applied";

// Follows a database's name in the names of the copies that snapshots pass
// through.
const SCRATCH_SUFFIX: &str = ".snapshot-";

const SCHEMA: &str = "
    PRAGMA journal_mode=WAL;
    PRAGMA synchronous=NORMAL;
    PRAGMA secure_delete=ON;
    CREATE TABLE IF NOT EXISTS raft_applied (id INTEGER PRIMARY KEY CHECK (id = 1),
        log_id TEXT NOT NULL, membership TEXT NOT NULL);";

const HAS_TABLE: &str = "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)";

const LIST_OTHER_TABLES: &str = "
    SELECT name FROM sqlite_schema
    WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name<>?1";

const APPLIED: &str = "SELECT log_id, membership FROM raft_applied WHERE id=1";

const PUT_APPLIED: &str = "
    INSERT INTO raft_applied(id, log_id, membership) VALUES(1, ?1, ?2)
    ON CONFLICT(id) DO UPDATE SET log_id=excluded.log_id, membership=excluded.membership";

const PROGRESS: &str = "progress";

const MAX_NAME_BYTES: usize = 1024;

// The last entry that a database, or all of them, applied, with the membership
// then.
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Applied {
    log_id: Option<LogId<MemberId>>,

    membership: StoredMembership<MemberId, BasicNode>,
}

impl Applied {
    fn index(&self) -> u64 {
        self.log_id.map_or(0, |log_id| log_id.index)
    }
}

pub fn applied_index(database: &Connection) -> Result<Option<u64>> {
    let exists: bool = database.query_row(HAS_TABLE, [APPLIED_TABLE], |row| row.get(0))?;
    if !exists {
        return Ok(None);
    }
    Ok(applied(database)?.log_id.map(|log_id| log_id.index))
}

pub fn replicated_tables(database: &Connection) -> Result<Vec<String>> {
    let mut statement = database.prepare(LIST_OTHER_TABLES)?;
    let tables = statement
        .query_map([APPLIED_TABLE], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(tables)
}

pub fn caught_up(log: &Path, name: &str, database: &Connection) -> Result<bool> {
    let log = Connection::open_with_flags(log, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let progress = read_meta::<Applied>(&log, PROGRESS)?
        .unwrap_or_default()
        .index();
    if last_index(&log)?.is_some_and(|last| last > progress) {
        return Ok(false);
    }

    let from = applied_index(database)?.unwrap_or(0);
    let pending = log::entries(&log, from + 1, progress + 1)?;
    Ok(!pending.iter().any(
        |entry| matches!(&entry.payload, EntryPayload::Normal(command) if command.database == name),
    ))
}

fn applied(connection: &Connection) -> Result<Applied> {
    let record: Option<(String, String)> = connection
        .query_row(APPLIED, [], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    match record {
        None => Ok(Applied::default()),
        Some((log_id, membership)) => Ok(Applied {
            log_id: serde_json::from_str(&log_id)?,
            membership: serde_json::from_str(&membership)?,
        }),
    }
}

fn record_applied(connection: &Connection, applied: &Applied) -> Result<()> {
    connection.execute(
        PUT_APPLIED,
        params![
            serde_json::to_string(&applied.log_id)?,
            serde_json::to_string(&applied.membership)?
        ],
    )?;
    Ok(())
}

struct Database {
    name: String,

    path: PathBuf,

    connection: Mutex<Connection>,
}

impl Database {
    fn open(name: &str, path: &Path) -> Result<Self> {
        snapshot::remove_beside(path, SCRATCH_SUFFIX)?;
        // The log is the durable record. A crash loses only whole transactions
        // with their applied entry, which Raft re-applies, so
        // `synchronous=NORMAL` avoids a second fsync.
        let connection = Connection::open(path)?;
        connection.execute_batch(SCHEMA)?;
        Ok(Self {
            name: name.to_owned(),
            path: path.to_path_buf(),
            connection: Mutex::new(connection),
        })
    }

    fn apply(&self, entries: &[Entry<TypeConfig>]) -> Result<Vec<u64>> {
        let targeted: Vec<_> = entries
            .iter()
            .filter_map(|entry| match &entry.payload {
                EntryPayload::Normal(command) if command.database == self.name => {
                    Some((entry.log_id, command))
                }
                _ => None,
            })
            .collect();
        let mut rejected = Vec::new();
        if targeted.is_empty() {
            return Ok(rejected);
        }

        let mut connection = lock(&self.connection);
        // SQLite makes a transaction that writes from its start wait for another
        // writer, and refuses one that has read already.
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut record = applied(&transaction)?;
        for (log_id, command) in targeted {
            if record
                .log_id
                .is_some_and(|applied| applied.index >= log_id.index)
            {
                continue;
            }

            // An aborted apply rolls back its partial changes.
            match transaction.apply_strm(
                &mut command.changeset.as_slice(),
                None::<fn(&str) -> bool>,
                |_, _| ConflictAction::SQLITE_CHANGESET_ABORT,
            ) {
                Ok(()) => {}
                Err(SqliteError::SqliteFailure(error, _))
                    if error.code == ErrorCode::OperationAborted =>
                {
                    rejected.push(log_id.index);
                }
                Err(error) => return Err(error.into()),
            }

            record.log_id = Some(log_id);
        }

        record_applied(&transaction, &record)?;
        transaction.commit()?;
        Ok(rejected)
    }

    fn applied_index(&self) -> Result<u64> {
        Ok(applied(&lock(&self.connection))?.index())
    }

    fn scratch(&self) -> Scratch {
        let mut name = self.path.as_os_str().to_owned();
        name.push(format!("{SCRATCH_SUFFIX}{}", snapshot::unique()));
        Scratch::new(name)
    }

    fn copy_into(&self, out: &mut File) -> Result<()> {
        let scratch = self.scratch();
        lock(&self.connection).backup(MAIN_DB, scratch.path(), None)?;
        let mut copy = File::open(scratch.path())?;
        let size = copy.metadata()?.len();
        frame::write_prefixed(out, self.name.as_bytes(), MAX_NAME_BYTES)?;
        out.write_all(&size.to_be_bytes())?;
        if io::copy(&mut copy, out)? != size {
            return Err(Error::corrupt(
                "invalid snapshot: database copy changed while copying",
            ));
        }
        Ok(())
    }

    fn restore(&self, input: &mut impl Read, size: u64) -> Result<()> {
        let scratch = self.scratch();
        let mut file = File::create_new(scratch.path())?;
        if io::copy(&mut input.take(size), &mut file)? != size {
            return Err(Error::corrupt(
                "invalid snapshot: database copy is truncated",
            ));
        }

        drop(file);
        lock(&self.connection).restore(MAIN_DB, scratch.path(), None::<fn(Progress)>)?;
        Ok(())
    }
}

// Restores each of `databases` from its copy in a snapshot, whose metadata has
// been read; copies of other databases are passed over.
fn restore_all(databases: &[Database], input: &mut impl Read) -> Result<()> {
    let mut restored = BTreeSet::new();
    while let Some(name) = frame::read_prefixed_or_end(input, MAX_NAME_BYTES)? {
        let name = String::from_utf8(name).map_err(|error| {
            Error::corrupt("invalid snapshot: database name is not UTF-8").with_source(error)
        })?;
        let mut size = [0; 8];
        input.read_exact(&mut size)?;
        let size = u64::from_be_bytes(size);
        let mut copy = input.take(size);
        if let Some(database) = databases.iter().find(|database| database.name == name) {
            database.restore(&mut copy, size)?;
            restored.insert(name);
        }

        io::copy(&mut copy, &mut io::sink())?;
        if copy.limit() != 0 {
            return Err(Error::corrupt(
                "invalid snapshot: database copy is truncated",
            ));
        }
    }

    match databases
        .iter()
        .find(|database| !restored.contains(&database.name))
    {
        Some(missing) => Err(Error::corrupt(format!(
            "invalid snapshot: it lacks database {}",
            missing.name
        ))),
        None => Ok(()),
    }
}

#[derive(Clone)]
pub(crate) struct DatabaseStore {
    databases: Arc<Vec<Database>>,

    log: Arc<Mutex<Connection>>,

    snapshots: Files,
}

impl DatabaseStore {
    pub(crate) fn open(databases: &[(&str, &Path)], log: &Path) -> Result<Self> {
        let databases = databases
            .iter()
            .map(|(name, path)| Database::open(name, path))
            .collect::<Result<Vec<_>>>()?;
        if databases.is_empty() {
            return Err(Error::invalid(
                "a database store needs at least one database",
            ));
        }

        let snapshots = Files::new(log);
        snapshots.clean()?;
        let store = Self {
            databases: Arc::new(databases),
            log: Arc::new(Mutex::new(connect(log)?)),
            snapshots,
        };
        store.catch_up()?;
        Ok(store)
    }

    fn catch_up(&self) -> Result<()> {
        let progress = self.state()?.index();
        let log = lock(&self.log);
        let first = first_index(&log)?.unwrap_or(progress + 1);
        for database in self.databases.iter() {
            let mut from = database.applied_index()?;
            if from >= progress {
                continue;
            }

            if from + 1 < first {
                from = self.restore_from_snapshot(database)?;
            }

            let entries = log::entries(&log, from + 1, progress + 1)?;
            database.apply(&entries)?;
        }
        Ok(())
    }

    fn restore_from_snapshot(&self, database: &Database) -> Result<u64> {
        let (meta, mut file) = self
            .snapshots
            .current()?
            .ok_or_else(|| Error::corrupt("invalid snapshot: purged entries have no snapshot"))?;
        snapshot::read_meta(&mut file)?;
        restore_all(slice::from_ref(database), &mut file)?;
        Ok(meta.last_log_id.map_or(0, |log_id| log_id.index))
    }

    fn state(&self) -> Result<Applied> {
        Ok(read_meta(&lock(&self.log), PROGRESS)?.unwrap_or_default())
    }

    fn apply_entries(&self, entries: Vec<Entry<TypeConfig>>) -> Result<Vec<Outcome>> {
        let mut rejected = Vec::new();
        for database in self.databases.iter() {
            rejected.extend(database.apply(&entries)?);
        }

        let mut progress = self.state()?;
        for entry in &entries {
            progress.log_id = Some(entry.log_id);
            if let EntryPayload::Membership(membership) = &entry.payload {
                progress.membership = StoredMembership::new(Some(entry.log_id), membership.clone());
            }
        }

        // Written after the databases: a crash in between only re-applies
        // entries, which each database skips by its own record.
        write_meta(&lock(&self.log), PROGRESS, &progress)?;
        Ok(entries
            .iter()
            .map(|entry| {
                if rejected.contains(&entry.log_id.index) {
                    Outcome::Rejected
                } else {
                    Outcome::Applied
                }
            })
            .collect())
    }

    fn build(&self) -> Result<Snapshot<TypeConfig>> {
        // Apply runs on the same task, so every database is at the same entry.
        let progress = self.state()?;
        let meta = SnapshotMeta {
            snapshot_id: format!("{}-{}", progress.index(), snapshot::unique()),
            last_log_id: progress.log_id,
            last_membership: progress.membership,
        };
        let file = self.snapshots.build(&meta, |file| {
            self.databases
                .iter()
                .try_for_each(|database| database.copy_into(file))
        })?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(file),
        })
    }

    async fn install(
        &self,
        meta: &SnapshotMeta<MemberId, BasicNode>,
        snapshot: fs::File,
    ) -> Result<()> {
        let mut file = self.snapshots.install(meta, snapshot).await?;
        restore_all(&self.databases, &mut file)?;
        write_meta(
            &lock(&self.log),
            PROGRESS,
            &Applied {
                log_id: meta.last_log_id,
                membership: meta.last_membership.clone(),
            },
        )
    }

    fn current(&self) -> Result<Option<Snapshot<TypeConfig>>> {
        Ok(self.snapshots.current()?.map(|(meta, file)| Snapshot {
            meta,
            snapshot: Box::new(fs::File::from_std(file)),
        }))
    }
}

impl RaftSnapshotBuilder<TypeConfig> for DatabaseStore {
    fn build_snapshot(
        &mut self,
    ) -> impl Future<Output = result::Result<Snapshot<TypeConfig>, StorageError<MemberId>>> + Send
    {
        future::ready(self.build().map_err(storage))
    }
}

impl RaftStateMachine<TypeConfig> for DatabaseStore {
    type SnapshotBuilder = Self;

    fn applied_state(
        &mut self,
    ) -> impl Future<
        Output = result::Result<
            (
                Option<LogId<MemberId>>,
                StoredMembership<MemberId, BasicNode>,
            ),
            StorageError<MemberId>,
        >,
    > + Send {
        future::ready(
            self.state()
                .map(|applied| (applied.log_id, applied.membership))
                .map_err(storage),
        )
    }

    fn apply<I>(
        &mut self,
        entries: I,
    ) -> impl Future<Output = result::Result<Vec<Outcome>, StorageError<MemberId>>> + Send
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        future::ready(
            self.apply_entries(entries.into_iter().collect())
                .map_err(storage),
        )
    }

    fn get_snapshot_builder(&mut self) -> impl Future<Output = Self::SnapshotBuilder> + Send {
        future::ready(self.clone())
    }

    fn begin_receiving_snapshot(
        &mut self,
    ) -> impl Future<Output = result::Result<Box<fs::File>, StorageError<MemberId>>> + Send {
        future::ready(self.snapshots.receive().map(Box::new).map_err(storage))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<MemberId, BasicNode>,
        snapshot: Box<fs::File>,
    ) -> result::Result<(), StorageError<MemberId>> {
        self.install(meta, *snapshot).await.map_err(storage)
    }

    fn get_current_snapshot(
        &mut self,
    ) -> impl Future<Output = result::Result<Option<Snapshot<TypeConfig>>, StorageError<MemberId>>> + Send
    {
        future::ready(self.current().map_err(storage))
    }
}

#[cfg(test)]
mod tests;
