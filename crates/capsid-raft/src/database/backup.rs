use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_core::sync::lock;
use openraft::{LogId, Membership, SnapshotMeta, StoredMembership, Vote};
use rusqlite::{Connection, MAIN_DB, OpenFlags, backup::Progress};

use crate::{
    BasicNode, Error, MemberId, Raft, Result,
    database::{Applied, Database, DatabaseStore, PROGRESS, record_applied, restore_all},
    log::{self, PURGED, VOTE, connect, last_index, read_meta, write_meta},
    snapshot::{self, Files},
};

const BACKUP_TIMEOUT: Duration = Duration::from_secs(120);

// The leader keeps the entries that it is sending to another member.
const PURGE_TIMEOUT: Duration = Duration::from_secs(10);

// Writes wait meanwhile, for up to the 5 seconds that `rusqlite` sets.
const JOURNAL_TIMEOUT: Duration = Duration::from_secs(1);

// Whether a reader or a writer was in the way comes first.
const EMPTY_JOURNAL: &str = "PRAGMA wal_checkpoint(TRUNCATE)";

// Where `salvage` keeps its copy of the log while it applies the entries.
const SALVAGED_LOG: &str = "salvaged-log";

// Builds a snapshot of every database at the member's applied entry, as it
// does for a peer, and opens it.
pub async fn backup(raft: &Raft, log: &Path) -> Result<File> {
    let applied = raft.metrics().borrow().last_applied;
    raft.trigger()
        .snapshot()
        .await
        .map_err(|error| Error::Fatal(Box::new(error)))?;
    raft.wait(Some(BACKUP_TIMEOUT))
        .metrics(|metrics| metrics.snapshot >= applied, "snapshot")
        .await
        .map_err(Error::Wait)?;
    let (_, file) = Files::new(log)
        .current()?
        .ok_or_else(|| Error::corrupt("invalid snapshot: the member published no snapshot"))?;
    Ok(file)
}

// Takes what was deleted or overwritten in the databases out of the member's
// files: out of the log, which a snapshot replaces, and out of the journals.
pub async fn compact(raft: &Raft, log: &Path, databases: &[PathBuf]) -> Result<()> {
    backup(raft, log).await?;
    let snapshot = raft.metrics().borrow().snapshot;
    raft.wait(Some(PURGE_TIMEOUT))
        .metrics(|metrics| metrics.purged >= snapshot, "purge")
        .await
        .map_err(Error::Wait)?;
    for path in databases.iter().map(PathBuf::as_path).chain([log]) {
        let connection = Connection::open(path)?;
        connection.busy_timeout(JOURNAL_TIMEOUT)?;
        let busy: bool = connection.query_row(EMPTY_JOURNAL, [], |row| row.get(0))?;
        if busy {
            return Err(Error::JournalInUse);
        }
    }
    Ok(())
}

// The entry a backup holds, read from its start.
pub fn backup_index(backup: &mut impl Read) -> Result<u64> {
    Ok(snapshot::read_meta(backup)?
        .last_log_id
        .map_or(0, |log_id| log_id.index))
}

// Databases written from a backup or a member that stopped, waiting for `seed`
// to start their log.
pub struct Restored {
    last_log_id: LogId<MemberId>,

    nodes: BTreeMap<MemberId, BasicNode>,
}

impl Restored {
    pub fn index(&self) -> u64 {
        self.last_log_id.index
    }
}

// Writes each named database from a backup into a new file.
pub fn restore(databases: &[(&str, &Path)], backup: &mut impl Read) -> Result<Restored> {
    let meta = snapshot::read_meta(backup)?;
    let last_log_id = meta
        .last_log_id
        .ok_or_else(|| Error::corrupt("invalid snapshot: the backup holds no entry"))?;
    for (_, path) in databases {
        require_new(path)?;
    }

    let opened = databases
        .iter()
        .map(|(name, path)| Database::open(name, path))
        .collect::<Result<Vec<_>>>()?;
    restore_all(&opened, backup)?;
    Ok(Restored {
        last_log_id,
        nodes: nodes(&meta.last_membership),
    })
}

// How far the log of a stopped member goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogEnd {
    pub term: u64,

    pub index: u64,

    // The last entry that the member knew to be committed.
    pub applied: u64,
}

// `None` for a member that never received an entry.
pub fn log_end(log: &Path) -> Result<Option<LogEnd>> {
    let connection = Connection::open_with_flags(log, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let last = match last_index(&connection)? {
        Some(index) => log::entries(&connection, index, index.saturating_add(1))?
            .pop()
            .map(|entry| entry.log_id),
        None => read_meta::<LogId<MemberId>>(&connection, PURGED)?,
    };
    let applied = read_meta::<Applied>(&connection, PROGRESS)?.unwrap_or_default();
    Ok(last.map(|last| LogEnd {
        term: last.leader_id.get_term(),
        index: last.index,
        applied: applied.index(),
    }))
}

fn copy_database(from: &Path, to: &Path) -> Result<()> {
    require_new(to)?;
    let source = Connection::open_with_flags(from, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    source.backup(MAIN_DB, to, None::<fn(Progress)>)?;
    Ok(())
}

fn within(directory: &Path, path: &Path) -> Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| Error::invalid("a database has no file name"))?;
    Ok(directory.join(name))
}

// Copies the databases of a stopped member into `directory`, under the names they
// have, and applies the rest of its log to them, also the entries that it doesn't
// know to be committed. The member's own files stay as they are.
pub fn salvage(log: &Path, databases: &[(&str, &Path)], directory: &Path) -> Result<Restored> {
    let scratch = directory.join(SALVAGED_LOG);
    fs::create_dir(&scratch)?;
    let copied = within(&scratch, log)?;
    copy_database(log, &copied)?;
    Files::new(log).link(&Files::new(&copied))?;
    let copies = databases
        .iter()
        .map(|(name, path)| {
            let copy = within(directory, path)?;
            copy_database(path, &copy)?;
            Ok((*name, copy))
        })
        .collect::<Result<Vec<_>>>()?;
    let named: Vec<(&str, &Path)> = copies
        .iter()
        .map(|(name, path)| (*name, path.as_path()))
        .collect();
    let store = DatabaseStore::open(&named, &copied)?;
    let applied = store.state()?.index();
    let rest = log::entries(&lock(&store.log), applied + 1, u64::MAX)?;
    for (entry, index) in rest.iter().zip(applied + 1..) {
        if entry.log_id.index != index {
            return Err(Error::corrupt(format!(
                "the log lacks entry {index}, though it has entry {}",
                entry.log_id.index
            )));
        }
    }

    store.apply_entries(rest)?;
    let state = store.state()?;
    let last_log_id = state
        .log_id
        .ok_or_else(|| Error::corrupt("the log holds no entry"))?;
    let nodes = nodes(&state.membership);
    drop(store);
    fs::remove_dir_all(&scratch)?;
    Ok(Restored { last_log_id, nodes })
}

fn nodes(membership: &StoredMembership<MemberId, BasicNode>) -> BTreeMap<MemberId, BasicNode> {
    membership
        .membership()
        .nodes()
        .map(|(member, node)| (*member, node.clone()))
        .collect()
}

fn require_new(path: &Path) -> Result<()> {
    if path.try_exists()? {
        return Err(Error::conflict(format!(
            "a restore writes only new files; {} exists",
            path.display()
        )));
    }
    Ok(())
}

// Starts a new log at the restored entry with `member` as the only voter,
// and publishes a snapshot of the databases as they are now, so members that
// join later start from them.
pub fn seed(
    log: &Path,
    databases: &[(&str, &Path)],
    restored: &Restored,
    member: MemberId,
) -> Result<()> {
    require_new(log)?;
    let last = restored.last_log_id;
    let node = restored
        .nodes
        .get(&member)
        .cloned()
        .unwrap_or_else(|| BasicNode::new("local"));
    let membership = StoredMembership::new(
        Some(last),
        Membership::new(
            vec![BTreeSet::from([member])],
            BTreeMap::from([(member, node)]),
        ),
    );
    let applied = Applied {
        log_id: Some(last),
        membership: membership.clone(),
    };
    let opened = databases
        .iter()
        .map(|(name, path)| Database::open(name, path))
        .collect::<Result<Vec<_>>>()?;
    for database in &opened {
        record_applied(&lock(&database.connection), &applied)?;
    }

    let meta = SnapshotMeta {
        last_log_id: Some(last),
        last_membership: membership,
        snapshot_id: format!("{}-{}", last.index, snapshot::unique()),
    };
    Files::new(log).build(&meta, |file: &mut File| {
        opened
            .iter()
            .try_for_each(|database| database.copy_into(file))
    })?;
    let connection = connect(log)?;
    write_meta(&connection, PROGRESS, &applied)?;
    write_meta(&connection, PURGED, &last)?;
    write_meta(
        &connection,
        VOTE,
        &Vote::new(last.leader_id.get_term(), member),
    )?;
    Ok(())
}
