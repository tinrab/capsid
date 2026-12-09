mod backup;

use std::{
    fs::File,
    future,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    result,
    sync::{Arc, Mutex},
};

pub use backup::{Restored, backup, backup_index, restore, seed};
use capsid_core::{Scratch, frame, sync::lock};
use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StoredMembership, storage::RaftStateMachine,
};
use rusqlite::{
    Connection, Error as SqliteError, ErrorCode, MAIN_DB, OpenFlags, OptionalExtension,
    backup::Progress, params, session::ConflictAction,
};
use tokio::fs;

use crate::{
    BasicNode, Error, MemberId, Outcome, Result, TypeConfig,
    error::storage,
    log::{self, connect, first_index, last_index, read_meta, write_meta},
    snapshot::{self, Files},
};

const APPLIED_TABLE: &str = "raft_applied";

const PROGRESS: &str = "progress";

const MAX_NAME_BYTES: usize = 1024;

type Applied = (
    Option<LogId<MemberId>>,
    StoredMembership<MemberId, BasicNode>,
);

pub fn applied_index(database: &Connection) -> Result<Option<u64>> {
    let exists: bool = database.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [APPLIED_TABLE],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    Ok(applied(database)?.0.map(|log_id| log_id.index))
}

pub fn replicated_tables(database: &Connection) -> Result<Vec<String>> {
    let mut statement = database.prepare(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'
            AND name<>?1",
    )?;
    let tables = statement
        .query_map([APPLIED_TABLE], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(tables)
}

pub fn caught_up(log: &Path, name: &str, database: &Connection) -> Result<bool> {
    let log = Connection::open_with_flags(log, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let progress = read_meta::<Applied>(&log, PROGRESS)?
        .and_then(|(log_id, _)| log_id)
        .map_or(0, |log_id| log_id.index);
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
        .query_row(
            &format!("SELECT log_id, membership FROM {APPLIED_TABLE} WHERE id=1"),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match record {
        None => Ok((None, StoredMembership::default())),
        Some((log_id, membership)) => Ok((
            serde_json::from_str(&log_id)?,
            serde_json::from_str(&membership)?,
        )),
    }
}

fn record_applied(connection: &Connection, applied: &Applied) -> Result<()> {
    connection.execute(
        &format!(
            "INSERT INTO {APPLIED_TABLE}(id,log_id,membership) VALUES(1,?1,?2)
             ON CONFLICT(id) DO UPDATE SET log_id=excluded.log_id, membership=excluded.membership"
        ),
        params![
            serde_json::to_string(&applied.0)?,
            serde_json::to_string(&applied.1)?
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
        // The log is the durable record. A crash loses only whole transactions
        // with their applied entry, which Raft re-applies, so
        // `synchronous=NORMAL` avoids a second fsync.
        let connection = Connection::open(path)?;
        connection.execute_batch(&format!(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS {APPLIED_TABLE} (id INTEGER PRIMARY KEY CHECK (id = 1),
                log_id TEXT NOT NULL, membership TEXT NOT NULL);"
        ))?;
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
        let transaction = connection.transaction()?;
        let mut record = applied(&transaction)?;
        for (log_id, command) in targeted {
            if record
                .0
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

            record.0 = Some(log_id);
        }

        record_applied(&transaction, &record)?;
        transaction.commit()?;
        Ok(rejected)
    }

    fn applied_index(&self) -> Result<u64> {
        Ok(applied(&lock(&self.connection))?
            .0
            .map_or(0, |log_id| log_id.index))
    }

    fn scratch(&self) -> Scratch {
        let mut name = self.path.as_os_str().to_owned();
        name.push(format!(".snapshot-{}", snapshot::unique()));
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

    fn restore(&self, input: &mut dyn Read, size: u64) -> Result<()> {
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

fn read_copies(
    input: &mut impl Read,
    mut visit: impl FnMut(&str, u64, &mut dyn Read) -> Result<()>,
) -> Result<()> {
    while let Some(name) = frame::read_prefixed_or_end(input, MAX_NAME_BYTES)? {
        let name = String::from_utf8(name)
            .map_err(|_| Error::corrupt("invalid snapshot: database name is not UTF-8"))?;
        let mut size = [0; 8];
        input.read_exact(&mut size)?;
        let size = u64::from_be_bytes(size);
        let mut copy = input.take(size);
        visit(&name, size, &mut copy)?;
        io::copy(&mut copy, &mut io::sink())?;
        if copy.limit() != 0 {
            return Err(Error::corrupt(
                "invalid snapshot: database copy is truncated",
            ));
        }
    }
    Ok(())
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
        let Some(progress) = self.state()?.0 else {
            return Ok(());
        };
        let log = lock(&self.log);
        let first = first_index(&log)?.unwrap_or(progress.index + 1);
        for database in self.databases.iter() {
            let mut from = database.applied_index()?;
            if from >= progress.index {
                continue;
            }

            if from + 1 < first {
                from = self.restore_from_snapshot(database)?;
            }

            let entries = log::entries(&log, from + 1, progress.index + 1)?;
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
        let mut found = false;
        read_copies(&mut file, |name, size, copy| {
            if name == database.name {
                found = true;
                database.restore(copy, size)?;
            }
            Ok(())
        })?;
        if !found {
            return Err(Error::corrupt(format!(
                "snapshot lacks database {}",
                database.name
            )));
        }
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
            progress.0 = Some(entry.log_id);
            if let EntryPayload::Membership(membership) = &entry.payload {
                progress.1 = StoredMembership::new(Some(entry.log_id), membership.clone());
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
        let (last_log_id, last_membership) = self.state()?;
        let meta = SnapshotMeta {
            last_log_id,
            last_membership,
            snapshot_id: format!(
                "{}-{}",
                last_log_id.map_or(0, |log_id| log_id.index),
                snapshot::unique()
            ),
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
        let mut restored = Vec::new();
        read_copies(&mut file, |name, size, copy| {
            if let Some(database) = self.databases.iter().find(|database| database.name == name) {
                database.restore(copy, size)?;
                restored.push(name.to_owned());
            }
            Ok(())
        })?;
        if let Some(missing) = self
            .databases
            .iter()
            .find(|database| !restored.contains(&database.name))
        {
            return Err(Error::corrupt(format!(
                "snapshot lacks database {}",
                missing.name
            )));
        }
        write_meta(
            &lock(&self.log),
            PROGRESS,
            &(meta.last_log_id, meta.last_membership.clone()),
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
    ) -> impl Future<Output = result::Result<Applied, StorageError<MemberId>>> + Send {
        future::ready(self.state().map_err(storage))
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
