use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    path::Path,
    time::Duration,
};

use capsid_core::sync::lock;
use openraft::{LogId, Membership, SnapshotMeta, StoredMembership, Vote};

use crate::{
    BasicNode, Error, MemberId, Raft, Result,
    database::{Applied, Database, PROGRESS, record_applied, restore_all},
    log::{PURGED, VOTE, connect, write_meta},
    snapshot::{self, Files},
};

const BACKUP_TIMEOUT: Duration = Duration::from_secs(120);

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

// The entry a backup holds, read from its start.
pub fn backup_index(backup: &mut impl Read) -> Result<u64> {
    Ok(snapshot::read_meta(backup)?
        .last_log_id
        .map_or(0, |log_id| log_id.index))
}

// Databases written from a backup, waiting for `seed` to start their log.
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
    let nodes = meta
        .last_membership
        .membership()
        .nodes()
        .map(|(member, node)| (*member, node.clone()))
        .collect();
    Ok(Restored { last_log_id, nodes })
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
