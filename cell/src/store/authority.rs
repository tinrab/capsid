//! Independent, write-before-commit authority for controller transactions.

use std::{
    fs::{self, File},
    io::{Read, Write},
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use rusqlite::{
    Connection as Sqlite, OptionalExtension, TransactionBehavior,
    backup::Backup,
    hooks::{AuthAction, AuthContext, Authorization},
    params,
    session::{ConflictAction, Session},
};
use sha2::{Digest, Sha256};

use super::{AuthorityEpoch, CONTROLLER_SCHEMA_VERSION, StoreError};

pub(super) fn check_bound_epoch(
    controller: &Path,
    expected: &AuthorityEpoch,
) -> Result<(), StoreError> {
    let path = journal_path(controller);
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(invalid(
                "bound controller authority journal is missing; restore its accepted history before starting this node",
            ));
        }
        Err(error) => return Err(error.into()),
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(invalid("bound controller authority is not a regular file"));
        }
        Ok(_) => {}
    }
    let connection = Sqlite::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let epoch: String =
        connection.query_row("SELECT epoch FROM authority WHERE id=1", [], |row| {
            row.get(0)
        })?;
    if AuthorityEpoch::from_record(&epoch)? != *expected {
        return Err(invalid(
            "bound controller authority differs from worker journal",
        ));
    }
    Ok(())
}

const FORMAT: u32 = 1;
const FIRST_AUTHORITY_SCHEMA: u32 = 25;
const CHECKPOINT_INTERVAL: i64 = 128;
const INITIAL_DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";
const CURSOR_TABLE: &str = "controller_authority_cursor";

/// Offline inspection must not grant quiescence from a rolled-back projection.
pub(crate) fn check_recovery_projection(
    source: &Sqlite,
    controller: &Path,
) -> Result<(), StoreError> {
    let schema: u32 = source.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if schema < FIRST_AUTHORITY_SCHEMA {
        return Ok(());
    }
    let path = journal_path(controller);
    crate::recovery::regular(&path)?;
    let connection = Sqlite::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let format: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let journal_schema: u32 =
        connection.query_row("SELECT schema FROM authority WHERE id=1", [], |row| {
            row.get(0)
        })?;
    if format != FORMAT || journal_schema != schema {
        return Err(invalid(
            "unsupported or mismatched recovery authority format",
        ));
    }
    let authority = Authority { connection, schema };
    authority.validate()?;
    if cursor(source)?.as_ref() != Some(&authority.head()?) {
        return Err(invalid(
            "controller projection does not match accepted history; replay it before offline recovery inspection",
        ));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Cursor {
    epoch: String,
    sequence: i64,
    digest: String,
}

fn invalid(reason: impl Into<String>) -> StoreError {
    StoreError::Authority(reason.into())
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn chain(schema: u32, cursor: &Cursor, payload: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"cell-controller-authority-v1\0");
    hash.update(cursor.epoch.as_bytes());
    hash.update(schema.to_le_bytes());
    hash.update((cursor.sequence + 1).to_le_bytes());
    hash.update(cursor.digest.as_bytes());
    hash.update((payload.len() as u64).to_le_bytes());
    hash.update(payload);
    format!("{:x}", hash.finalize())
}

fn cursor(connection: &Sqlite) -> Result<Option<Cursor>, StoreError> {
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [CURSOR_TABLE],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let value = connection.query_row(
        "SELECT epoch,sequence,digest FROM controller_authority_cursor WHERE id=1",
        [],
        |row| {
            Ok(Cursor {
                epoch: row.get(0)?,
                sequence: row.get(1)?,
                digest: row.get(2)?,
            })
        },
    )?;
    Ok(Some(value))
}

fn save_cursor(connection: &Sqlite, value: &Cursor) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS controller_authority_cursor(
            id INTEGER PRIMARY KEY CHECK(id=1), epoch TEXT NOT NULL,
            sequence INTEGER NOT NULL CHECK(sequence>=0), digest TEXT NOT NULL);",
    )?;
    connection.execute(
        "INSERT INTO controller_authority_cursor VALUES(1,?1,?2,?3)
         ON CONFLICT(id) DO UPDATE SET epoch=excluded.epoch,
             sequence=excluded.sequence,digest=excluded.digest",
        params![value.epoch, value.sequence, value.digest],
    )?;
    Ok(())
}

fn backup(source: &Sqlite, destination: &mut Sqlite) -> Result<(), StoreError> {
    Backup::new(source, destination)?.run_to_completion(256, Duration::from_millis(1), None)?;
    Ok(())
}

fn snapshot(source: &Sqlite, initial: Option<&Cursor>) -> Result<Vec<u8>, StoreError> {
    let mut file = tempfile::NamedTempFile::new()?;
    {
        let mut copy = Sqlite::open(file.path())?;
        backup(source, &mut copy)?;
        copy.pragma_update(None, "journal_mode", "DELETE")?;
        if let Some(initial) = initial {
            save_cursor(&copy, initial)?;
        }
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

struct Authority {
    connection: Sqlite,
    schema: u32,
}

impl Authority {
    fn head(&self) -> Result<Cursor, StoreError> {
        Ok(self.connection.query_row(
            "SELECT epoch,sequence,digest FROM authority WHERE id=1",
            [],
            |row| {
                Ok(Cursor {
                    epoch: row.get(0)?,
                    sequence: row.get(1)?,
                    digest: row.get(2)?,
                })
            },
        )?)
    }

    fn base(&self) -> Result<(i64, String), StoreError> {
        Ok(self.connection.query_row(
            "SELECT sequence,digest FROM snapshot WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
    }

    fn create(path: &Path, source: &Sqlite, schema: u32) -> Result<(), StoreError> {
        let initial = Cursor {
            epoch: uuid::Uuid::new_v4().to_string(),
            sequence: 0,
            digest: INITIAL_DIGEST.to_owned(),
        };
        let bytes = snapshot(source, Some(&initial))?;
        let parent = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let file = tempfile::NamedTempFile::new_in(parent)?;
        {
            let mut connection = Sqlite::open(file.path())?;
            connection.pragma_update(None, "synchronous", "FULL")?;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(
                "CREATE TABLE authority(id INTEGER PRIMARY KEY CHECK(id=1),
                    epoch TEXT NOT NULL,schema INTEGER NOT NULL,sequence INTEGER NOT NULL,digest TEXT NOT NULL);
                 CREATE TABLE snapshot(id INTEGER PRIMARY KEY CHECK(id=1),
                    sequence INTEGER NOT NULL,digest TEXT NOT NULL,sha256 TEXT NOT NULL,content BLOB NOT NULL);
                 CREATE TABLE accepted(sequence INTEGER PRIMARY KEY,previous TEXT NOT NULL,
                    digest TEXT NOT NULL,payload BLOB NOT NULL);",
            )?;
            tx.execute(
                "INSERT INTO authority VALUES(1,?1,?2,0,?3)",
                params![initial.epoch, schema, initial.digest],
            )?;
            tx.execute(
                "INSERT INTO snapshot VALUES(1,0,?1,?2,?3)",
                params![initial.digest, digest(&bytes), bytes],
            )?;
            tx.pragma_update(None, "user_version", FORMAT)?;
            tx.commit()?;
        }
        file.as_file().sync_all()?;
        file.persist_noclobber(path)
            .map_err(|error| StoreError::Io(error.error))?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn open(path: &Path, source: &mut Sqlite, maximum: u32) -> Result<Self, StoreError> {
        let connection =
            Sqlite::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        let format: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
        let schema: u32 =
            connection.query_row("SELECT schema FROM authority WHERE id=1", [], |row| {
                row.get(0)
            })?;
        if format != FORMAT || !(FIRST_AUTHORITY_SCHEMA..=maximum).contains(&schema) {
            return Err(invalid(format!(
                "unsupported journal format {format} or controller schema {schema}"
            )));
        }
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        let authority = Self { connection, schema };
        authority.validate()?;
        let head = authority.head()?;
        let base = authority.base()?;
        let current = cursor(source)?;
        if let Some(current) = &current
            && (current.epoch != head.epoch || current.sequence > head.sequence)
        {
            return Err(invalid("controller and journal histories differ"));
        }
        // An old projection can predate the compacted log, or the journal can
        // have been published just before a crash during initial bootstrap.
        let source_schema: u32 =
            source.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if current.is_none()
            || source_schema != schema
            || current
                .as_ref()
                .is_some_and(|current| current.sequence < base.0)
        {
            authority.restore_base(source)?;
        }
        authority.catch_up(source)?;
        Ok(authority)
    }

    fn validate(&self) -> Result<(), StoreError> {
        let head = self.head()?;
        let (sequence, previous) = self.base()?;
        if sequence < 0 || sequence > head.sequence || uuid::Uuid::parse_str(&head.epoch).is_err() {
            return Err(invalid("invalid checkpoint or history identity"));
        }
        let (bytes, checksum): (Vec<u8>, String) = self.connection.query_row(
            "SELECT content,sha256 FROM snapshot WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if digest(&bytes) != checksum {
            return Err(invalid("checkpoint checksum mismatch"));
        }
        let mut previous = Cursor {
            epoch: head.epoch.clone(),
            sequence,
            digest: previous,
        };
        let mut statement = self
            .connection
            .prepare("SELECT sequence,previous,digest,payload FROM accepted ORDER BY sequence")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let sequence: i64 = row.get(0)?;
            let saved_previous: String = row.get(1)?;
            let saved_digest: String = row.get(2)?;
            let payload: Vec<u8> = row.get(3)?;
            if previous.sequence.checked_add(1) != Some(sequence)
                || saved_previous != previous.digest
                || chain(self.schema, &previous, &payload) != saved_digest
            {
                return Err(invalid(
                    "accepted transaction sequence or checksum mismatch",
                ));
            }
            previous.sequence = sequence;
            previous.digest = saved_digest;
        }
        if previous != head {
            return Err(invalid("accepted transaction history is incomplete"));
        }
        Ok(())
    }

    fn restore_base(&self, source: &mut Sqlite) -> Result<(), StoreError> {
        let (bytes, expected): (Vec<u8>, String) = self.connection.query_row(
            "SELECT content,sha256 FROM snapshot WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if digest(&bytes) != expected {
            return Err(invalid("checkpoint checksum mismatch"));
        }
        let mut file = tempfile::NamedTempFile::new()?;
        file.write_all(&bytes)?;
        let copy =
            Sqlite::open_with_flags(file.path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let saved = cursor(&copy)?.ok_or_else(|| invalid("checkpoint has no cursor"))?;
        let head = self.head()?;
        let base = self.base()?;
        if saved.epoch != head.epoch || (saved.sequence, &saved.digest) != (base.0, &base.1) {
            return Err(invalid("checkpoint identity mismatch"));
        }
        backup(&copy, source)
    }

    fn catch_up(&self, source: &Sqlite) -> Result<(), StoreError> {
        let current = cursor(source)?.ok_or_else(|| invalid("controller has no cursor"))?;
        let head = self.head()?;
        let (base_sequence, base_digest) = self.base()?;
        if current.epoch != head.epoch
            || current.sequence < base_sequence
            || current.sequence > head.sequence
        {
            return Err(invalid("controller cursor is outside retained history"));
        }
        let expected = if current.sequence == base_sequence {
            Some(base_digest)
        } else {
            self.connection
                .query_row(
                    "SELECT digest FROM accepted WHERE sequence=?1",
                    [current.sequence],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
        };
        if expected.as_ref() != Some(&current.digest) {
            return Err(invalid("controller cursor checksum mismatch"));
        }
        let tx = rusqlite::Transaction::new_unchecked(source, TransactionBehavior::Immediate)?;
        let mut replayed = current;
        let mut statement = self.connection.prepare("SELECT sequence,previous,digest,payload FROM accepted WHERE sequence>?1 ORDER BY sequence")?;
        let mut rows = statement.query([replayed.sequence])?;
        while let Some(row) = rows.next()? {
            let sequence: i64 = row.get(0)?;
            let previous: String = row.get(1)?;
            let expected: String = row.get(2)?;
            let payload: Vec<u8> = row.get(3)?;
            if sequence != replayed.sequence + 1
                || previous != replayed.digest
                || chain(self.schema, &replayed, &payload) != expected
            {
                return Err(invalid(
                    "accepted transaction sequence or checksum mismatch",
                ));
            }
            tx.apply_strm(&mut payload.as_slice(), None::<fn(&str) -> bool>, |_, _| {
                ConflictAction::SQLITE_CHANGESET_ABORT
            })?;
            replayed.sequence = sequence;
            replayed.digest = expected;
        }
        if replayed != head {
            return Err(invalid("accepted transaction history is incomplete"));
        }
        save_cursor(&tx, &replayed)?;
        tx.commit()?;
        Ok(())
    }

    fn append(&self, previous: &Cursor, payload: &[u8]) -> Result<Cursor, StoreError> {
        let tx =
            rusqlite::Transaction::new_unchecked(&self.connection, TransactionBehavior::Immediate)?;
        if self.head()? != *previous {
            return Err(invalid(
                "projection must catch up before accepting more changes",
            ));
        }
        let next = Cursor {
            epoch: previous.epoch.clone(),
            sequence: previous
                .sequence
                .checked_add(1)
                .ok_or_else(|| invalid("sequence exhausted"))?,
            digest: chain(self.schema, previous, payload),
        };
        tx.execute(
            "INSERT INTO accepted VALUES(?1,?2,?3,?4)",
            params![next.sequence, previous.digest, next.digest, payload],
        )?;
        tx.execute(
            "UPDATE authority SET sequence=?1,digest=?2 WHERE id=1",
            params![next.sequence, next.digest],
        )?;
        tx.commit()?;
        Ok(next)
    }

    fn migrate(
        &mut self,
        source: &mut Sqlite,
        target: u32,
        migrate: impl FnOnce(&Sqlite) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.schema == target {
            return Ok(());
        }
        if self.schema > target {
            return Err(invalid("controller schema downgrade is not supported"));
        }
        let previous = self.head()?;
        if cursor(source)?.as_ref() != Some(&previous) {
            return Err(invalid("cannot migrate a stale controller"));
        }
        // DDL cannot be captured by SQLite changesets. Migrate a private copy,
        // then accept its complete checkpoint before touching the projection.
        let staging = tempfile::NamedTempFile::new()?;
        let mut copy = Sqlite::open(staging.path())?;
        backup(source, &mut copy)?;
        copy.pragma_update(None, "foreign_keys", true)?;
        migrate(&copy)?;
        let schema: u32 = copy.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if schema != target || cursor(&copy)?.as_ref() != Some(&previous) {
            return Err(invalid(
                "migration changed history identity or missed its target schema",
            ));
        }
        let content = snapshot(&copy, None)?;
        let payload = format!(
            "schema-migration:{}:{target}:{}",
            self.schema,
            digest(&content)
        );
        let next = Cursor {
            epoch: previous.epoch.clone(),
            sequence: previous
                .sequence
                .checked_add(1)
                .ok_or_else(|| invalid("sequence exhausted"))?,
            digest: chain(target, &previous, payload.as_bytes()),
        };
        save_cursor(&copy, &next)?;
        let bytes = snapshot(&copy, None)?;
        #[cfg(test)]
        migration_boundary("before_acceptance")?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (epoch, sequence, saved_digest, schema): (String, i64, String, u32) = tx.query_row(
            "SELECT epoch,sequence,digest,schema FROM authority WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        if (epoch, sequence, saved_digest, schema)
            != (
                previous.epoch,
                previous.sequence,
                previous.digest,
                self.schema,
            )
        {
            return Err(invalid("accepted history changed during schema migration"));
        }
        tx.execute(
            "UPDATE snapshot SET sequence=?1,digest=?2,sha256=?3,content=?4 WHERE id=1",
            params![next.sequence, next.digest, digest(&bytes), bytes],
        )?;
        tx.execute(
            "UPDATE authority SET schema=?1,sequence=?2,digest=?3 WHERE id=1",
            params![target, next.sequence, next.digest],
        )?;
        tx.execute("DELETE FROM accepted", [])?;
        tx.commit()?;
        self.schema = target;
        #[cfg(test)]
        migration_boundary("after_acceptance")?;
        self.restore_base(source)?;
        #[cfg(test)]
        migration_boundary("after_projection")?;
        Ok(())
    }

    fn checkpoint(&self, source: &Sqlite) -> Result<(), StoreError> {
        let head = self.head()?;
        let base = self.base()?;
        if head.sequence - base.0 < CHECKPOINT_INTERVAL {
            return Ok(());
        }
        if cursor(source)?.as_ref() != Some(&head) {
            return Err(invalid("cannot checkpoint a stale controller"));
        }
        let bytes = snapshot(source, None)?;
        let tx =
            rusqlite::Transaction::new_unchecked(&self.connection, TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE snapshot SET sequence=?1,digest=?2,sha256=?3,content=?4 WHERE id=1",
            params![head.sequence, head.digest, digest(&bytes), bytes],
        )?;
        tx.execute("DELETE FROM accepted WHERE sequence<=?1", [head.sequence])?;
        tx.commit()?;
        Ok(())
    }
}

/// Reads use the projection; every committed mutation first enters authority.
pub(super) struct Connection {
    projection: Sqlite,
    authority: Authority,
    _ephemeral: Option<tempfile::TempDir>,
    permit: Arc<AtomicBool>,
    poisoned: Arc<AtomicBool>,
}

impl Connection {
    pub(super) fn epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        AuthorityEpoch::from_record(&self.authority.head()?.epoch)
    }
    pub(super) fn open(projection: Sqlite, path: &Path) -> Result<Self, StoreError> {
        Self::open_schema(
            projection,
            path,
            CONTROLLER_SCHEMA_VERSION,
            super::migrate_controller,
        )
    }

    fn open_schema(
        mut projection: Sqlite,
        path: &Path,
        target: u32,
        migrate: impl FnOnce(&Sqlite) -> Result<(), StoreError>,
    ) -> Result<Self, StoreError> {
        let ephemeral = if path == Path::new(":memory:") {
            Some(tempfile::tempdir()?)
        } else {
            None
        };
        let path = ephemeral.as_ref().map_or_else(
            || journal_path(path),
            |directory| directory.path().join("authority.db"),
        );
        let missing = match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            Err(error) => return Err(error.into()),
            Ok(metadata) if !metadata.file_type().is_file() => {
                return Err(invalid("journal must be a regular file"));
            }
            Ok(_) => false,
        };
        let authority = if missing {
            if cursor(&projection)?.is_some() {
                return Err(invalid(
                    "journal is missing; refusing to replace accepted history",
                ));
            }
            migrate(&projection)?;
            let schema: u32 =
                projection.pragma_query_value(None, "user_version", |row| row.get(0))?;
            if schema != target {
                return Err(invalid(
                    "migration did not produce the target controller schema",
                ));
            }
            Authority::create(&path, &projection, target)?;
            Authority::open(&path, &mut projection, target)?
        } else {
            let mut authority = Authority::open(&path, &mut projection, target)?;
            authority.migrate(&mut projection, target, migrate)?;
            authority
        };
        let permit = Arc::new(AtomicBool::new(false));
        let poisoned = Arc::new(AtomicBool::new(false));
        let allowed = Arc::clone(&permit);
        let failed = Arc::clone(&poisoned);
        projection.authorizer(Some(move |context: AuthContext<'_>| {
            if failed.load(Ordering::Relaxed)
                || (!allowed.load(Ordering::Relaxed)
                    && matches!(
                        context.action,
                        AuthAction::Insert { .. }
                            | AuthAction::Update { .. }
                            | AuthAction::Delete { .. }
                    ))
            {
                Authorization::Deny
            } else {
                Authorization::Allow
            }
        }))?;
        Ok(Self {
            projection,
            authority,
            _ephemeral: ephemeral,
            permit,
            poisoned,
        })
    }

    pub(super) fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>, StoreError> {
        self.authority.checkpoint(&self.projection)?;
        let permit = MutationPermit::new(&self.permit);
        let mut session = Session::new(&self.projection)?;
        let tables=self.projection.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name<>?1")?
            .query_map([CURSOR_TABLE],|row|row.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
        for table in tables {
            session.attach(Some(table.as_str()))?;
        }
        let transaction = rusqlite::Transaction::new_unchecked(&self.projection, behavior)?;
        Ok(Transaction {
            transaction,
            session,
            authority: &self.authority,
            projection: &self.projection,
            _permit: permit,
            poisoned: &self.poisoned,
        })
    }

    #[cfg(test)]
    pub(super) fn transaction(&mut self) -> Result<Transaction<'_>, StoreError> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    // Legacy-schema and damaged-state fixtures deliberately bypass journaling.
    // These methods do not exist in a production build.
    #[cfg(test)]
    pub(super) fn execute<P: rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> rusqlite::Result<usize> {
        let _permit = MutationPermit::new(&self.permit);
        self.projection.execute(sql, params)
    }

    #[cfg(test)]
    pub(super) fn execute_batch(&self, sql: &str) -> rusqlite::Result<()> {
        let _permit = MutationPermit::new(&self.permit);
        self.projection.execute_batch(sql)
    }
}

struct MutationPermit {
    flag: Arc<AtomicBool>,
    previous: bool,
}

impl MutationPermit {
    fn new(flag: &Arc<AtomicBool>) -> Self {
        Self {
            previous: flag.swap(true, Ordering::Relaxed),
            flag: Arc::clone(flag),
        }
    }
}

impl Drop for MutationPermit {
    fn drop(&mut self) {
        self.flag.store(self.previous, Ordering::Relaxed);
    }
}

impl Deref for Connection {
    type Target = Sqlite;
    fn deref(&self) -> &Self::Target {
        &self.projection
    }
}

pub(super) fn journal_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".authority");
    PathBuf::from(name)
}

pub(super) struct Transaction<'a> {
    transaction: rusqlite::Transaction<'a>,
    session: Session<'a>,
    authority: &'a Authority,
    projection: &'a Sqlite,
    _permit: MutationPermit,
    poisoned: &'a AtomicBool,
}

impl Transaction<'_> {
    pub(super) fn commit(self) -> Result<(), StoreError> {
        let Self {
            transaction,
            mut session,
            authority,
            projection,
            _permit,
            poisoned,
        } = self;
        let mut payload = Vec::new();
        session.changeset_strm(&mut payload)?;
        drop(session);
        if payload.is_empty() {
            transaction.commit()?;
            return Ok(());
        }
        let previous = cursor(&transaction)?.ok_or_else(|| invalid("controller has no cursor"))?;
        let accepted = authority.append(&previous, &payload);
        let outcome = match accepted {
            Ok(next) => save_cursor(&transaction, &next)
                .and_then(|()| transaction.commit().map_err(StoreError::from)),
            Err(error) => {
                let _rollback = transaction.rollback();
                Err(error)
            }
        };
        if outcome.is_err() && authority.catch_up(projection).is_err() {
            // No caller, reconciliation loop, or helper may read stale intent
            // after an uncertain commit. Restart must validate authority again.
            poisoned.store(true, Ordering::Relaxed);
            projection.flush_prepared_statement_cache();
        }
        outcome
    }
}

impl<'a> Deref for Transaction<'a> {
    type Target = rusqlite::Transaction<'a>;
    fn deref(&self) -> &Self::Target {
        &self.transaction
    }
}

#[cfg(test)]
fn migration_boundary(boundary: &str) -> Result<(), StoreError> {
    let Some(path) = std::env::var_os("CELL_SCHEMA_TEST_PATH") else {
        return Ok(());
    };
    if std::env::var("CELL_SCHEMA_TEST_BOUNDARY").ok().as_deref() == Some(boundary) {
        fs::write(PathBuf::from(path).with_extension("ready"), b"ready")?;
        loop {
            std::thread::park();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{
            DesiredState, InstanceSpec, ObservedState, OperationKind, RequestId, ResourceLimits,
        },
        store::{ControllerStore, WorkerJournal, check_controller_binding},
    };
    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    fn spec(name: &str) -> InstanceSpec {
        InstanceSpec {
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            name: name.to_owned(),
            image: "image".to_owned(),
            argv: vec!["/app/hello".to_owned()],
            env: Default::default(),
            process: Default::default(),
            resources: ResourceLimits::default(),
        }
    }

    fn save_database(source: &Sqlite, path: &Path) -> std::result::Result<(), StoreError> {
        let mut destination = Sqlite::open(path)?;
        backup(source, &mut destination)
    }

    const NEXT_SCHEMA: u32 = CONTROLLER_SCHEMA_VERSION + 1;

    #[test]
    fn schema_35_history_migrates_to_encrypted_secret_tables_and_rejects_old_readers() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let connection = Connection::open_schema(Sqlite::open(&path)?, &path, 35, |copy| {
            super::super::migrate_controller(copy)?;
            copy.execute_batch(
                "DROP TABLE managed_secret_requests;
                 DROP TABLE managed_secret_revisions;
                 DROP TABLE managed_secrets;
                 DROP TABLE managed_secret_key;
                 PRAGMA user_version=35;",
            )?;
            Ok(())
        })?;
        let mut legacy = ControllerStore { connection };
        let created = legacy.create(RequestId::new(), spec("before-secret-migration"))?;
        drop(legacy);
        let store = ControllerStore::open(&path)?;
        assert_eq!(
            store.get("before-secret-migration")?.id,
            created.instance.id
        );
        for table in [
            "managed_secret_key",
            "managed_secrets",
            "managed_secret_revisions",
            "managed_secret_requests",
        ] {
            let count: i64 = store.connection.query_row(
                &format!("SELECT count(*) FROM {table}"),
                [],
                |row| row.get(0),
            )?;
            assert_eq!(count, 0);
        }
        drop(store);
        assert!(super::super::open_version(&path, 35).is_err());
        let store = ControllerStore::open(&path)?;
        assert_eq!(
            store.get("before-secret-migration")?.id,
            created.instance.id
        );
        Ok(())
    }

    fn next_schema(copy: &Sqlite) -> std::result::Result<(), StoreError> {
        copy.execute_batch(
            "BEGIN IMMEDIATE;
             CREATE TABLE migration_probe(id INTEGER PRIMARY KEY,value TEXT NOT NULL);
             INSERT INTO migration_probe VALUES(1,'migrated');",
        )?;
        copy.pragma_update(None, "user_version", NEXT_SCHEMA)?;
        copy.execute_batch("COMMIT")?;
        Ok(())
    }

    fn upgraded(path: &Path) -> std::result::Result<ControllerStore, StoreError> {
        let projection = super::super::open_version(path, NEXT_SCHEMA)?;
        let connection = Connection::open_schema(projection, path, NEXT_SCHEMA, next_schema)?;
        Ok(ControllerStore { connection })
    }

    #[test]
    fn schema_upgrade_replays_old_history_preserves_receipts_and_recovers_old_or_lost_projection()
    -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let old = root.path().join("old.db");
        let mut store = ControllerStore::open(&path)?;
        let epoch = store.authority_epoch()?;
        save_database(&store.connection, &old)?;
        let request = RequestId::new();
        let created = store.create(request, spec("retained"))?;
        let stop = RequestId::new();
        let stopped = store.request(created.instance.id, stop, OperationKind::Stop)?;
        let sequence = store.connection.authority.head()?.sequence;
        drop(store);
        backup(&Sqlite::open(&old)?, &mut Sqlite::open(&path)?)?;
        let projection = super::super::open_version(&path, NEXT_SCHEMA)?;
        let mut store = ControllerStore {
            connection: Connection::open_schema(projection, &path, NEXT_SCHEMA, |copy| {
                let state: String = copy.query_row(
                    "SELECT json_extract(record,'$.desired') FROM instances",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(state, "stopped", "replay must precede migration");
                next_schema(copy)
            })?,
        };
        assert_eq!(store.authority_epoch()?, epoch);
        assert_eq!(store.connection.authority.head()?.sequence, sequence + 1);
        assert_eq!(
            store.create(request, spec("retained"))?.operation.id,
            created.operation.id
        );
        assert_eq!(
            store
                .request(created.instance.id, stop, OperationKind::Stop)?
                .id,
            stopped.id
        );
        let newer = RequestId::new();
        let after = store.create(newer, spec("after-upgrade"))?;
        drop(store);
        // An older executable must reject the newer journal even if its local
        // projection still has the schema it understands.
        backup(&Sqlite::open(&old)?, &mut Sqlite::open(&path)?)?;
        assert!(matches!(
            ControllerStore::open(&path),
            Err(StoreError::Authority(_))
        ));
        let mut store = upgraded(&path)?;
        assert_eq!(store.get("retained")?.desired, DesiredState::Stopped);
        assert_eq!(
            store.create(newer, spec("after-upgrade"))?.instance.id,
            after.instance.id
        );
        assert_eq!(store.authority_epoch()?, epoch);
        drop(store);
        fs::remove_file(&path)?;
        let mut store = upgraded(&path)?;
        assert_eq!(
            store.create(request, spec("retained"))?.instance.id,
            created.instance.id
        );
        assert_eq!(
            store.create(newer, spec("after-upgrade"))?.operation.id,
            after.operation.id
        );
        assert_eq!(store.query_probe()?, "migrated");
        Ok(())
    }

    #[test]
    fn failed_schema_migration_or_checkpoint_write_preserves_the_original_history() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let created = store.create(RequestId::new(), spec("retained"))?;
        let head = store.connection.authority.head()?;
        drop(store);
        let projection = super::super::open_version(&path, NEXT_SCHEMA)?;
        assert!(
            Connection::open_schema(projection, &path, NEXT_SCHEMA, |copy| {
                copy.execute_batch("CREATE TABLE partial_schema(id INTEGER PRIMARY KEY)")?;
                Err(invalid("injected migration failure"))
            })
            .is_err()
        );
        let store = ControllerStore::open(&path)?;
        assert_eq!(store.connection.authority.head()?, head);
        let partial: bool = store.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='partial_schema')",
            [],
            |row| row.get(0),
        )?;
        assert!(!partial);
        drop(store);
        let mut projection = super::super::open_version(&path, NEXT_SCHEMA)?;
        let mut authority = Authority::open(&journal_path(&path), &mut projection, NEXT_SCHEMA)?;
        authority
            .connection
            .pragma_update(None, "query_only", true)?;
        assert!(
            authority
                .migrate(&mut projection, NEXT_SCHEMA, next_schema)
                .is_err()
        );
        assert_eq!(cursor(&projection)?, Some(head));
        assert_eq!(
            projection.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
            CONTROLLER_SCHEMA_VERSION
        );
        drop(authority);
        drop(projection);
        assert_eq!(
            ControllerStore::open(&path)?.get("retained")?.id,
            created.instance.id
        );
        assert_eq!(upgraded(&path)?.query_probe()?, "migrated");
        Ok(())
    }

    #[test]
    fn accepted_schema_upgrade_recovers_after_projection_installation_failure() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let request = RequestId::new();
        let created = store.create(request, spec("retained"))?;
        let previous = store.connection.authority.head()?;
        drop(store);
        let mut projection = super::super::open_version(&path, NEXT_SCHEMA)?;
        let mut authority = Authority::open(&journal_path(&path), &mut projection, NEXT_SCHEMA)?;
        drop(projection);
        let mut projection =
            Sqlite::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        assert!(
            authority
                .migrate(&mut projection, NEXT_SCHEMA, next_schema)
                .is_err()
        );
        assert_eq!(authority.schema, NEXT_SCHEMA);
        assert_eq!(authority.head()?.sequence, previous.sequence + 1);
        assert_eq!(cursor(&projection)?, Some(previous));
        drop(authority);
        drop(projection);
        let mut recovered = upgraded(&path)?;
        assert_eq!(
            recovered.create(request, spec("retained"))?.instance.id,
            created.instance.id
        );
        assert_eq!(recovered.query_probe()?, "migrated");
        Ok(())
    }

    impl ControllerStore {
        fn query_probe(&self) -> std::result::Result<String, rusqlite::Error> {
            self.connection
                .query_row("SELECT value FROM migration_probe WHERE id=1", [], |row| {
                    row.get(0)
                })
        }
    }

    #[test]
    fn schema_crash_child() -> Result {
        let Some(path) = std::env::var_os("CELL_SCHEMA_TEST_PATH") else {
            return Ok(());
        };
        let _store = upgraded(Path::new(&path))?;
        Err("migration checkpoint was not reached".into())
    }

    #[test]
    fn sigkill_during_schema_upgrade_recovers_the_accepted_checkpoint_once() -> Result {
        use std::{
            process::{Command, Stdio},
            time::Instant,
        };
        for boundary in ["before_acceptance", "after_acceptance", "after_projection"] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("controller.db");
            let mut original = ControllerStore::open(&path)?;
            let request = RequestId::new();
            let created = original.create(request, spec("retained"))?;
            let epoch = original.authority_epoch()?;
            let sequence = original.connection.authority.head()?.sequence;
            drop(original);
            let mut child = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "store::authority::tests::schema_crash_child",
                    "--nocapture",
                ])
                .env("CELL_SCHEMA_TEST_PATH", &path)
                .env("CELL_SCHEMA_TEST_BOUNDARY", boundary)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()?;
            let start = Instant::now();
            while !path.with_extension("ready").exists() {
                if let Some(status) = child.try_wait()? {
                    return Err(format!("child ended before {boundary}: {status}").into());
                }
                if start.elapsed() > Duration::from_secs(10) {
                    child.kill()?;
                    child.wait()?;
                    return Err(format!("migration checkpoint timed out: {boundary}").into());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            child.kill()?;
            child.wait()?;
            let mut raw = Sqlite::open(&path)?;
            let authority = Authority::open(&journal_path(&path), &mut raw, NEXT_SCHEMA)?;
            let accepted = boundary != "before_acceptance";
            assert_eq!(
                authority.schema,
                if accepted {
                    NEXT_SCHEMA
                } else {
                    CONTROLLER_SCHEMA_VERSION
                }
            );
            assert_eq!(authority.head()?.sequence, sequence + i64::from(accepted));
            drop(authority);
            drop(raw);
            let mut recovered = upgraded(&path)?;
            assert_eq!(recovered.authority_epoch()?, epoch);
            assert_eq!(
                recovered.connection.authority.head()?.sequence,
                sequence + 1
            );
            assert_eq!(
                recovered.create(request, spec("retained"))?.operation.id,
                created.operation.id
            );
            assert_eq!(recovered.query_probe()?, "migrated");
            drop(recovered);
            assert_eq!(
                upgraded(&path)?.connection.authority.head()?.sequence,
                sequence + 1
            );
        }
        Ok(())
    }

    #[test]
    fn bound_worker_refuses_a_missing_journal_even_with_a_legacy_controller_snapshot() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let old = root.path().join("legacy.db");
        let mut store = ControllerStore::open(&path)?;
        let mut worker = WorkerJournal::open(&root.path().join("worker.db"))?;
        worker.bind_authority(&store.authority_epoch()?)?;
        save_database(&store.connection, &old)?;
        let legacy = Sqlite::open(&old)?;
        legacy.execute_batch("DROP TABLE controller_authority_cursor; PRAGMA user_version=24;")?;
        store.create(RequestId::new(), spec("accepted"))?;
        drop(store);
        drop(worker);
        let mut source = Sqlite::open(&path)?;
        backup(&legacy, &mut source)?;
        drop(source);
        fs::remove_file(journal_path(&path))?;
        let before = fs::read(&path)?;
        assert!(matches!(
            check_controller_binding(root.path()),
            Err(StoreError::Authority(_))
        ));
        assert_eq!(before, fs::read(&path)?);
        assert!(!journal_path(&path).exists());
        Ok(())
    }

    #[test]
    fn worker_binding_is_repeatable_and_cannot_switch_controller_epochs() -> Result {
        let root = tempfile::tempdir()?;
        let first = ControllerStore::open(&root.path().join("first.db"))?;
        let second = ControllerStore::open(&root.path().join("second.db"))?;
        let path = root.path().join("worker.db");
        let mut worker = WorkerJournal::open(&path)?;
        worker.bind_authority(&first.authority_epoch()?)?;
        worker.bind_authority(&first.authority_epoch()?)?;
        assert!(matches!(
            worker.bind_authority(&second.authority_epoch()?),
            Err(StoreError::Authority(_))
        ));
        assert_eq!(
            super::super::worker_authority(&worker.connection)?,
            Some(first.authority_epoch()?)
        );
        Ok(())
    }

    #[test]
    fn legacy_worker_migration_preserves_execution_records_and_binds_before_reuse() -> Result {
        let root = tempfile::tempdir()?;
        let worker_path = root.path().join("worker.db");
        let original = crate::domain::WorkerRecord {
            instance: crate::domain::InstanceId::new(),
            attempt: crate::domain::AttemptId::new(),
            host_boot_id: "previous-boot".to_owned(),
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: crate::domain::CleanupState::TerminationConfirmed,
        };
        let legacy = Sqlite::open(&worker_path)?;
        legacy.execute_batch("CREATE TABLE attempts(id TEXT PRIMARY KEY,record TEXT NOT NULL); PRAGMA user_version=9;")?;
        legacy.execute(
            "INSERT INTO attempts VALUES(?1,?2)",
            params![
                original.attempt.to_string(),
                serde_json::to_string(&original)?
            ],
        )?;
        drop(legacy);
        check_controller_binding(root.path())?;
        assert!(!root.path().join("controller.db").exists());
        let store = ControllerStore::open(&root.path().join("controller.db"))?;
        let mut worker = WorkerJournal::open(&worker_path)?;
        assert_eq!(
            serde_json::to_value(worker.get(original.attempt)?)?,
            serde_json::to_value(Some(&original))?
        );
        worker.bind_authority(&store.authority_epoch()?)?;
        check_controller_binding(root.path())?;
        let version: u32 = worker
            .connection
            .pragma_query_value(None, "user_version", |row| row.get(0))?;
        assert_eq!(version, super::super::WORKER_SCHEMA_VERSION);
        Ok(())
    }

    #[test]
    fn another_roots_authority_is_rejected_before_controller_open() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let store = ControllerStore::open(&path)?;
        let mut worker = WorkerJournal::open(&root.path().join("worker.db"))?;
        worker.bind_authority(&store.authority_epoch()?)?;
        drop(store);
        drop(worker);
        let other = root.path().join("other.db");
        drop(ControllerStore::open(&other)?);
        fs::copy(journal_path(&other), journal_path(&path))?;
        assert!(matches!(
            check_controller_binding(root.path()),
            Err(StoreError::Authority(_))
        ));
        Ok(())
    }

    #[test]
    fn an_empty_staged_worker_database_is_not_modified_by_binding_preflight() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("worker.db");
        File::create(&path)?;
        check_controller_binding(root.path())?;
        assert_eq!(fs::metadata(path)?.len(), 0);
        assert!(!root.path().join("controller.db").exists());
        Ok(())
    }

    #[test]
    fn missing_worker_binding_is_not_treated_as_a_fresh_initialization() -> Result {
        for mutation in [
            "DELETE FROM controller_authority",
            "DROP TABLE controller_authority",
        ] {
            let root = tempfile::tempdir()?;
            let store = ControllerStore::open(&root.path().join("controller.db"))?;
            let mut worker = WorkerJournal::open(&root.path().join("worker.db"))?;
            worker.bind_authority(&store.authority_epoch()?)?;
            worker.connection.execute_batch(mutation)?;
            drop(worker);
            assert!(matches!(
                check_controller_binding(root.path()),
                Err(StoreError::Authority(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn lost_controller_replays_stop_receipts_and_an_accepted_uncommitted_start() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let saved = root.path().join("old.db");
        let mut store = ControllerStore::open(&path)?;
        let create = RequestId::new();
        let created = store.create(create, spec("recovery"))?;
        save_database(&store.connection, &saved)?;
        let stop = RequestId::new();
        let stopped = store.request(created.instance.id, stop, OperationKind::Stop)?;
        store.observe(
            created.instance.id,
            created.instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        drop(store);
        let old = Sqlite::open(&saved)?;
        let mut destination = Sqlite::open(&path)?;
        backup(&old, &mut destination)?;
        drop(destination);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.get("recovery")?.desired, DesiredState::Stopped);
        assert_eq!(
            store.create(create, spec("recovery"))?.operation.id,
            created.operation.id
        );
        assert_eq!(
            store
                .request(created.instance.id, stop, OperationKind::Stop)?
                .id,
            stopped.id
        );
        let start = RequestId::new();
        let mut tx = store.connection.transaction()?;
        let accepted = super::super::request_in_transaction(
            &tx,
            created.instance.id,
            start,
            OperationKind::Start,
            crate::restart::Origin::Operator,
        )?;
        let mut payload = Vec::new();
        tx.session.changeset_strm(&mut payload)?;
        tx.authority
            .append(&cursor(&tx)?.ok_or("missing cursor")?, &payload)?;
        drop(tx); // The acceptance survived; its projection did not.
        drop(store);
        let mut recovered = ControllerStore::open(&path)?;
        let replayed = recovered.request(created.instance.id, start, OperationKind::Start)?;
        assert_eq!(replayed.id, accepted.id);
        assert_eq!(replayed.attempt, accepted.attempt);
        assert_ne!(replayed.attempt, Some(created.instance.attempt));
        drop(recovered);
        let mut again = ControllerStore::open(&path)?;
        assert_eq!(
            again
                .request(created.instance.id, start, OperationKind::Start)?
                .id,
            accepted.id
        );
        Ok(())
    }

    #[test]
    fn missing_projection_is_rebuilt_but_missing_authority_is_not_replaced() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let created = store.create(RequestId::new(), spec("retained"))?;
        drop(store);
        fs::remove_file(&path)?;
        let store = ControllerStore::open(&path)?;
        assert_eq!(store.get("retained")?.id, created.instance.id);
        drop(store);
        fs::remove_file(journal_path(&path))?;
        assert!(matches!(
            ControllerStore::open(&path),
            Err(StoreError::Authority(_))
        ));
        assert!(!journal_path(&path).exists());
        Ok(())
    }

    #[test]
    fn invalid_authority_is_rejected_before_schema_or_data_migration() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        store.create(RequestId::new(), spec("accepted"))?;
        drop(store);
        let raw = Sqlite::open(&path)?;
        raw.execute_batch("PRAGMA user_version=24; DROP INDEX instances_current_attempt;")?;
        drop(raw);
        let journal = Sqlite::open(journal_path(&path))?;
        journal.execute("DELETE FROM accepted", [])?;
        drop(journal);
        assert!(matches!(
            ControllerStore::open(&path),
            Err(StoreError::Authority(_))
        ));
        let raw = Sqlite::open(&path)?;
        let version: u32 = raw.pragma_query_value(None, "user_version", |row| row.get(0))?;
        assert_eq!(
            version, 24,
            "invalid history must be refused before migration"
        );
        let index: bool = raw.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='instances_current_attempt')",
            [],
            |row| row.get(0),
        )?;
        assert!(!index);
        Ok(())
    }

    #[test]
    fn invalid_history_is_rejected_even_when_the_projection_is_current() -> Result {
        for mutation in [
            "UPDATE accepted SET payload=X'00' WHERE sequence=1",
            "DELETE FROM accepted WHERE sequence=1",
            "UPDATE snapshot SET content=X'00' WHERE id=1",
            "UPDATE authority SET epoch='invalid' WHERE id=1",
        ] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("controller.db");
            let mut store = ControllerStore::open(&path)?;
            store.create(RequestId::new(), spec("retained"))?;
            drop(store);
            let journal = Sqlite::open(journal_path(&path))?;
            journal.execute_batch(mutation)?;
            drop(journal);
            assert!(
                matches!(ControllerStore::open(&path), Err(StoreError::Authority(_))),
                "{mutation}"
            );
        }
        Ok(())
    }

    #[test]
    fn another_nodes_journal_is_rejected() -> Result {
        let root = tempfile::tempdir()?;
        let first = root.path().join("first.db");
        let second = root.path().join("second.db");
        drop(ControllerStore::open(&first)?);
        drop(ControllerStore::open(&second)?);
        fs::copy(journal_path(&first), journal_path(&second))?;
        assert!(matches!(
            ControllerStore::open(&second),
            Err(StoreError::Authority(_))
        ));
        Ok(())
    }

    #[test]
    fn journal_write_failure_cannot_accept_a_creation() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let request = RequestId::new();
        store
            .connection
            .authority
            .connection
            .pragma_update(None, "query_only", true)?;
        assert!(store.create(request, spec("not-accepted")).is_err());
        assert!(store.list()?.is_empty());
        store
            .connection
            .authority
            .connection
            .pragma_update(None, "query_only", false)?;
        store.create(request, spec("not-accepted"))?;
        assert_eq!(store.list()?.len(), 1);
        Ok(())
    }

    #[test]
    fn unrecoverable_projection_failure_fences_reads_until_restart() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        store.connection.execute_batch("CREATE TRIGGER deny_cursor BEFORE UPDATE ON controller_authority_cursor BEGIN SELECT RAISE(ABORT,'injected failure'); END;")?;
        let request = RequestId::new();
        assert!(store.create(request, spec("accepted")).is_err());
        assert!(store.list().is_err());
        drop(store);
        let raw = Sqlite::open(&path)?;
        raw.execute_batch("DROP TRIGGER deny_cursor")?;
        drop(raw);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(
            store.create(request, spec("accepted"))?.instance.id,
            store.get("accepted")?.id
        );
        Ok(())
    }

    fn probe(path: &Path) -> std::result::Result<Connection, StoreError> {
        let raw = super::super::open_version(path, CONTROLLER_SCHEMA_VERSION)?;
        raw.execute_batch(
            "CREATE TABLE IF NOT EXISTS probe(id INTEGER PRIMARY KEY,value TEXT NOT NULL)",
        )?;
        raw.pragma_update(None, "user_version", CONTROLLER_SCHEMA_VERSION)?;
        Connection::open(raw, path)
    }

    #[test]
    fn checkpoint_compaction_rebuilds_a_projection_older_than_retained_deltas() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let saved = root.path().join("old.db");
        let mut store = probe(&path)?;
        save_database(&store, &saved)?;
        for id in 0..260 {
            let tx = store.transaction()?;
            tx.execute("INSERT INTO probe VALUES(?1,'retained')", [id])?;
            tx.commit()?;
        }
        let rows: i64 =
            store
                .authority
                .connection
                .query_row("SELECT count(*) FROM accepted", [], |row| row.get(0))?;
        assert!(rows < CHECKPOINT_INTERVAL);
        drop(store);
        let mut raw = Sqlite::open(&path)?;
        backup(&Sqlite::open(saved)?, &mut raw)?;
        drop(raw);
        let store = probe(&path)?;
        assert_eq!(
            store.query_row("SELECT count(*) FROM probe", [], |row| row.get::<_, i64>(0))?,
            260
        );
        Ok(())
    }

    #[test]
    fn unjournaled_writes_are_rejected_and_rolled_back_savepoints_stay_absent() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = probe(&path)?;
        assert!(
            store
                .projection
                .execute("INSERT INTO probe VALUES(99,'unrecorded')", [])
                .is_err()
        );
        let tx = store.transaction()?;
        tx.execute_batch("INSERT INTO probe VALUES(1,'retained'); SAVEPOINT discarded; INSERT INTO probe VALUES(2,'discarded'); ROLLBACK TO discarded; RELEASE discarded;")?;
        tx.commit()?;
        drop(store);
        fs::remove_file(&path)?;
        let store = probe(&path)?;
        assert_eq!(
            store.query_row("SELECT count(*) FROM probe", [], |row| row.get::<_, i64>(0))?,
            1
        );
        Ok(())
    }

    #[test]
    fn crash_child() -> Result {
        let Some(path) = std::env::var_os("CELL_AUTHORITY_TEST_PATH") else {
            return Ok(());
        };
        let path = PathBuf::from(path);
        let boundary = std::env::var("CELL_AUTHORITY_TEST_BOUNDARY")?;
        let mut store = probe(&path)?;
        let mut tx = store.transaction()?;
        tx.execute("INSERT INTO probe VALUES(1,'accepted')", [])?;
        if boundary != "before_acceptance" {
            let mut payload = Vec::new();
            tx.session.changeset_strm(&mut payload)?;
            let next = tx
                .authority
                .append(&cursor(&tx)?.ok_or("missing cursor")?, &payload)?;
            if boundary == "after_projection" {
                save_cursor(&tx, &next)?;
                tx.transaction.commit()?;
            }
        }
        fs::write(path.with_extension("ready"), b"ready")?;
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn sigkill_at_acceptance_boundaries_replays_only_accepted_changes() -> Result {
        use std::{
            process::{Command, Stdio},
            time::Instant,
        };
        for boundary in ["before_acceptance", "after_acceptance", "after_projection"] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("controller.db");
            drop(probe(&path)?);
            let mut child = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "store::authority::tests::crash_child",
                    "--nocapture",
                ])
                .env("CELL_AUTHORITY_TEST_PATH", &path)
                .env("CELL_AUTHORITY_TEST_BOUNDARY", boundary)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()?;
            let started = Instant::now();
            while !path.with_extension("ready").exists() {
                if let Some(status) = child.try_wait()? {
                    return Err(format!("child ended before {boundary}: {status}").into());
                }
                if started.elapsed() > Duration::from_secs(10) {
                    child.kill()?;
                    child.wait()?;
                    return Err(format!("child did not reach {boundary}").into());
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            child.kill()?;
            let status = child.wait()?;
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(9));
            for _ in 0..2 {
                let store = probe(&path)?;
                assert_eq!(
                    store
                        .query_row("SELECT count(*) FROM probe", [], |row| row.get::<_, i64>(0))?,
                    i64::from(boundary != "before_acceptance")
                );
            }
        }
        Ok(())
    }
}
