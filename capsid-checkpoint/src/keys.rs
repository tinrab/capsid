use std::{
    fs::{self, File},
    path::Path,
};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{FileBinding, KeyDirectory, SealingKey, open_file, seal_file},
};
use capsid_model::{AttemptId, CheckpointId, InstanceId};
use capsid_runtime::firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY};

// The binding of the first volume's file; the others follow it.
const VOLUMES: u8 = 4;

// A checkpoint's key, asked for by the worker for the attempt that captures
// or restores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyRequest {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub checkpoint: CheckpointId,
}

pub enum Lookup {
    Ready(SealingKey),

    Waiting,

    // Why the leader gave no key, such as a sealed keyring.
    Refused(String),
}

// Where a worker gets checkpoint keys from the leader without holding up
// its reconcile loop: the first lookup asks, and a later one answers.
pub trait Keys: Send + Sync {
    fn lookup(&self, request: KeyRequest) -> Lookup;
}

// A worker that reaches no leader, such as one in a unit test.
pub struct NoKeys;

impl Keys for NoKeys {
    fn lookup(&self, _request: KeyRequest) -> Lookup {
        Lookup::Refused("this worker has no controller to give checkpoint keys".into())
    }
}

// The host's key for snapshots taken after an application's setup, which
// the worker makes on start and a host boot ends with the snapshots.
const HOST_KEY: &str = "host.key";

// Makes the host key when the key directory is in memory; elsewhere the host
// keeps no setup snapshots.
pub fn ensure_host_key(root: &StateRoot) -> Result<()> {
    if KeyDirectory::memory_backed()? {
        KeyDirectory::of(root).ensure(HOST_KEY)?;
    }
    Ok(())
}

pub fn host_key(root: &StateRoot) -> Result<Option<SealingKey>> {
    Ok(KeyDirectory::of(root).read(HOST_KEY)?)
}

fn name(attempt: AttemptId, checkpoint: CheckpointId) -> String {
    format!("checkpoint-{attempt}-{checkpoint}.key")
}

// Leaves the key in the host's key directory for the supervisor of
// `attempt`, which seals or opens the checkpoint with it.
pub fn hand_over(
    root: &StateRoot,
    attempt: AttemptId,
    checkpoint: CheckpointId,
    key: &SealingKey,
) -> Result<()> {
    Ok(KeyDirectory::of(root).write(&name(attempt, checkpoint), key)?)
}

pub fn is_handed_over(
    root: &StateRoot,
    attempt: AttemptId,
    checkpoint: CheckpointId,
) -> Result<bool> {
    Ok(KeyDirectory::of(root)
        .path()
        .join(name(attempt, checkpoint))
        .try_exists()?)
}

pub(crate) fn handed_over(
    root: &StateRoot,
    attempt: AttemptId,
    checkpoint: CheckpointId,
) -> Result<SealingKey> {
    KeyDirectory::of(root)
        .read(&name(attempt, checkpoint))?
        .ok_or_else(|| Error::invalid("the worker did not hand over the checkpoint's key"))
}

pub(crate) fn forget(root: &StateRoot, attempt: AttemptId, checkpoint: CheckpointId) -> Result<()> {
    Ok(KeyDirectory::of(root).remove(&name(attempt, checkpoint))?)
}

// Removes the keys handed over for `attempt` that its supervisor left.
pub fn discard(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    let directory = KeyDirectory::of(root);
    let prefix = format!("checkpoint-{attempt}-");
    let Some(entries) = fs::read_dir(directory.path()).ignore_not_found()? else {
        return Ok(());
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(&prefix) {
            fs::remove_file(entry.path()).ignore_not_found()?;
        }
    }
    Ok(())
}

// Each file of a checkpoint is sealed for its place, so files can't be
// swapped within a checkpoint or between checkpoints.
pub fn binding(checkpoint: CheckpointId, file: &str) -> Result<FileBinding> {
    let file = match file {
        SNAPSHOT_MEMORY => 1,
        SNAPSHOT_MACHINE => 2,
        PRIVATE_DISK => 3,
        _ => file
            .strip_prefix("volume-")
            .and_then(|file| file.strip_suffix(".ext4"))
            .and_then(|index| index.parse::<u8>().ok())
            .and_then(|index| index.checked_add(VOLUMES))
            .ok_or_else(|| Error::internal("not a checkpoint file"))?,
    };
    Ok(FileBinding {
        artifact: checkpoint.as_uuid(),
        file,
    })
}

// Seals `source` into a new private file at `target`.
pub fn seal(key: &SealingKey, binding: FileBinding, source: &Path, target: &Path) -> Result<()> {
    let file = capsid_host::create_private(target)?;
    seal_file(key, binding, &File::open(source)?, &file)?;
    file.sync_all()?;
    Ok(())
}

// Opens the sealed file `source` into a new private file at `target`.
pub fn open(key: &SealingKey, binding: FileBinding, source: &Path, target: &Path) -> Result<File> {
    let file = capsid_host::create_private(target)?;
    open_file(key, binding, File::open(source)?, &file)?;
    file.sync_all()?;
    Ok(file)
}
