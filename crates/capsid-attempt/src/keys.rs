use std::{ffi::OsStr, fs};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{KeyDirectory, SealingKey},
};
use capsid_model::{AttemptId, CheckpointId, InstanceId, VolumeId};

// What a key from the leader opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Sealed {
    Checkpoint(CheckpointId),

    Volume(VolumeId),
}

impl Sealed {
    fn file(self, attempt: AttemptId) -> String {
        match self {
            Self::Checkpoint(checkpoint) => format!("checkpoint-{attempt}-{checkpoint}.key"),
            Self::Volume(volume) => format!("volume-{attempt}-{volume}.key"),
        }
    }
}

// A key the worker asks the leader for, as the instance's attempt: the one
// that captures or restores a checkpoint, or that mounts a volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyRequest {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub sealed: Sealed,
}

pub enum Lookup {
    Ready(SealingKey),

    Waiting,

    // Why the leader gave no key, such as a sealed keyring.
    Refused(String),
}

// Where a worker gets keys from the leader without holding up its reconcile
// loop: the first lookup asks, and a later one answers.
pub trait Keys: Send + Sync {
    fn lookup(&self, request: KeyRequest) -> Lookup;
}

// A worker that reaches no leader, such as one in a unit test.
pub struct NoKeys;

impl Keys for NoKeys {
    fn lookup(&self, _request: KeyRequest) -> Lookup {
        Lookup::Refused("this worker has no controller to give keys".into())
    }
}

// Leaves the key in the host's key directory for the supervisor of
// `attempt`.
pub fn hand_over(
    root: &StateRoot,
    attempt: AttemptId,
    sealed: Sealed,
    key: &SealingKey,
) -> Result<()> {
    Ok(KeyDirectory::of(root).write(&sealed.file(attempt), key)?)
}

pub fn is_handed_over(root: &StateRoot, attempt: AttemptId, sealed: Sealed) -> Result<bool> {
    Ok(KeyDirectory::of(root)
        .path()
        .join(sealed.file(attempt))
        .try_exists()?)
}

pub fn handed_over(root: &StateRoot, attempt: AttemptId, sealed: Sealed) -> Result<SealingKey> {
    KeyDirectory::of(root)
        .read(&sealed.file(attempt))?
        .ok_or_else(|| Error::invalid("the worker did not hand over the key"))
}

pub fn forget(root: &StateRoot, attempt: AttemptId, sealed: Sealed) -> Result<()> {
    Ok(KeyDirectory::of(root).remove(&sealed.file(attempt))?)
}

// Removes the keys handed over for `attempt` that its supervisor left.
pub fn discard(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    let directory = KeyDirectory::of(root);
    let prefixes = [
        format!("checkpoint-{attempt}-"),
        format!("volume-{attempt}-"),
    ];
    for path in capsid_host::sorted_entries(directory.path())? {
        let name = path.file_name().and_then(OsStr::to_str).unwrap_or_default();
        if prefixes.iter().any(|prefix| name.starts_with(prefix)) {
            fs::remove_file(path).ignore_not_found()?;
        }
    }
    Ok(())
}
