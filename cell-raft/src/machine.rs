//! The application state machine and its persistent snapshot.
//!
//! The machine lives in memory. Durability comes from the latest snapshot plus
//! the committed log after it, which openraft re-applies on start.

use std::{
    io::{self, Cursor},
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};

use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, storage::RaftStateMachine,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{BasicNode, NodeId, TypeConfig, log::connect};

/// Deterministic application state. Every member applies the same commands in
/// the same order, so `apply` must depend only on its inputs and current state.
pub trait Machine: Send + Sync + 'static {
    /// Apply one committed command and return the proposer's reply.
    fn apply(&mut self, index: u64, command: &str) -> String;
    /// Serialize the complete state.
    fn snapshot(&self) -> String;
    /// Replace the complete state with a snapshot.
    fn restore(&mut self, snapshot: &str) -> io::Result<()>;
}

struct Inner<M> {
    machine: M,
    applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, BasicNode>,
    built: u64,
}

/// The member's state machine. Clones share it.
pub struct MachineStore<M> {
    inner: Arc<Mutex<Inner<M>>>,
    connection: Arc<Mutex<Connection>>,
}

impl<M> Clone for MachineStore<M> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            connection: Arc::clone(&self.connection),
        }
    }
}

fn failed(error: impl std::error::Error + 'static) -> StorageError<NodeId> {
    StorageIOError::write(&error).into()
}

type StoredSnapshot = (SnapshotMeta<NodeId, BasicNode>, String);

fn load(connection: &Connection) -> io::Result<Option<StoredSnapshot>> {
    connection
        .query_row(
            "SELECT meta, data FROM raft_snapshot WHERE id=1",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()
        .map_err(io::Error::other)?
        .map(|(meta, data)| Ok((serde_json::from_str(&meta).map_err(io::Error::other)?, data)))
        .transpose()
}

fn persist(
    connection: &Connection,
    meta: &SnapshotMeta<NodeId, BasicNode>,
    data: &str,
) -> Result<(), StorageError<NodeId>> {
    connection
        .execute(
            "INSERT INTO raft_snapshot(id,meta,data) VALUES(1,?1,?2)
             ON CONFLICT(id) DO UPDATE SET meta=excluded.meta, data=excluded.data",
            params![serde_json::to_string(meta).map_err(failed)?, data],
        )
        .map_err(failed)?;
    Ok(())
}

impl<M: Machine> MachineStore<M> {
    /// Restore the machine from the member's latest snapshot, if any.
    pub fn open(path: &Path, mut machine: M) -> io::Result<Self> {
        let connection = connect(path)?;
        let mut applied = None;
        let mut membership = StoredMembership::default();
        if let Some((meta, data)) = load(&connection)? {
            machine.restore(&data)?;
            applied = meta.last_log_id;
            membership = meta.last_membership;
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner {
                machine,
                applied,
                membership,
                built: 0,
            })),
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner<M>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn connection(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Read the applied state. Call `Raft::ensure_linearizable` first when the
    /// read must reflect every write committed before it started.
    pub fn read<R>(&self, read: impl FnOnce(&M) -> R) -> R {
        read(&self.lock().machine)
    }

    /// Index of the last applied entry.
    pub fn applied(&self) -> Option<u64> {
        self.lock().applied.map(|log_id| log_id.index)
    }
}

impl<M: Machine> RaftSnapshotBuilder<TypeConfig> for MachineStore<M> {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let (meta, data) = {
            let mut inner = self.lock();
            inner.built += 1;
            let meta = SnapshotMeta {
                last_log_id: inner.applied,
                last_membership: inner.membership.clone(),
                snapshot_id: format!(
                    "{}-{}",
                    inner.applied.map_or(0, |log_id| log_id.index),
                    inner.built
                ),
            };
            (meta, inner.machine.snapshot())
        };
        persist(&self.connection(), &meta, &data)?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data.into_bytes())),
        })
    }
}

impl<M: Machine> RaftStateMachine<TypeConfig> for MachineStore<M> {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), StorageError<NodeId>>
    {
        let inner = self.lock();
        Ok((inner.applied, inner.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<String>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = self.lock();
        let mut replies = Vec::new();
        for entry in entries {
            inner.applied = Some(entry.log_id);
            replies.push(match entry.payload {
                EntryPayload::Blank => String::new(),
                EntryPayload::Normal(command) => inner.machine.apply(entry.log_id.index, &command),
                EntryPayload::Membership(membership) => {
                    inner.membership = StoredMembership::new(Some(entry.log_id), membership);
                    String::new()
                }
            });
        }
        Ok(replies)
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
        let data = String::from_utf8(snapshot.into_inner()).map_err(failed)?;
        {
            let mut inner = self.lock();
            inner.machine.restore(&data).map_err(failed)?;
            inner.applied = meta.last_log_id;
            inner.membership = meta.last_membership.clone();
        }
        persist(&self.connection(), meta, &data)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        Ok(load(&self.connection())
            .map_err(failed)?
            .map(|(meta, data)| Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(data.into_bytes())),
            }))
    }
}
