use std::{
    error::Error,
    io::{self, Read, Write},
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};

use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, storage::RaftStateMachine,
};

use crate::{
    BasicNode, NodeId, TypeConfig,
    log::connect,
    snapshot::{self, Files},
};

pub trait Machine: Send + Sync + 'static {
    fn apply(&mut self, index: u64, command: &str) -> String;

    fn snapshot(&self) -> String;

    fn restore(&mut self, snapshot: &str) -> io::Result<()>;
}

struct Inner<M> {
    machine: M,
    applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, BasicNode>,
    built: u64,
}

pub struct MachineStore<M> {
    inner: Arc<Mutex<Inner<M>>>,
    snapshots: Files,
}

impl<M> Clone for MachineStore<M> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            snapshots: self.snapshots.clone(),
        }
    }
}

fn failed(error: impl Error + 'static) -> StorageError<NodeId> {
    StorageIOError::write(&error).into()
}

fn payload(file: &mut impl Read) -> io::Result<String> {
    let mut data = String::new();
    file.read_to_string(&mut data)?;
    Ok(data)
}

impl<M: Machine> MachineStore<M> {
    pub fn open(path: &Path, mut machine: M) -> io::Result<Self> {
        // The log database holds the entries after the snapshot.
        connect(path)?;
        let snapshots = Files::new(path);
        snapshots.clean()?;
        let mut applied = None;
        let mut membership = StoredMembership::default();
        if let Some((meta, mut file)) = snapshots.current()? {
            snapshot::read_meta(&mut file)?;
            machine.restore(&payload(&mut file)?)?;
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
            snapshots,
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner<M>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn read<R>(&self, read: impl FnOnce(&M) -> R) -> R {
        read(&self.lock().machine)
    }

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
        let file = self
            .snapshots
            .build(&meta, |file| file.write_all(data.as_bytes()))
            .map_err(failed)?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(file),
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
    ) -> Result<Box<tokio::fs::File>, StorageError<NodeId>> {
        Ok(Box::new(self.snapshots.receive().map_err(failed)?))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<tokio::fs::File>,
    ) -> Result<(), StorageError<NodeId>> {
        let mut file = self
            .snapshots
            .install(meta, *snapshot)
            .await
            .map_err(failed)?;
        let data = payload(&mut file).map_err(failed)?;
        let mut inner = self.lock();
        inner.machine.restore(&data).map_err(failed)?;
        inner.applied = meta.last_log_id;
        inner.membership = meta.last_membership.clone();
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        Ok(self
            .snapshots
            .current()
            .map_err(failed)?
            .map(|(meta, file)| Snapshot {
                meta,
                snapshot: Box::new(tokio::fs::File::from_std(file)),
            }))
    }
}
