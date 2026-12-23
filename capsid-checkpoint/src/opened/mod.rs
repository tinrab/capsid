use std::{
    fs::{self, Metadata},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use capsid_core::{IgnoreNotFound, Scratch, files};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, MANIFEST, StateRoot, secret::SealingKey};
use capsid_model::{CheckpointId, RuntimeMode, checkpoint::Manifest};
use capsid_runtime::firecracker::{
    PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
};

use crate::{keys, ledger, manifest::files};

// How long an opened copy that no sandbox maps is kept for the next restore
// or fork, such as the forks that follow a capture.
pub const IDLE_TTL: Duration = Duration::from_mins(10);

// The files a VM maps; a link from a VM directory is a use of the copy.
const MAPPED: [&str; 2] = [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE];

// The plaintext of `checkpoint` on this host, which restores link.
pub fn directory(root: &StateRoot, checkpoint: CheckpointId) -> PathBuf {
    root.opened().join(checkpoint.to_string())
}

fn staging(root: &StateRoot, checkpoint: CheckpointId) -> PathBuf {
    root.opened().join(format!(".{checkpoint}.opening"))
}

fn lock_path(root: &StateRoot, checkpoint: CheckpointId) -> PathBuf {
    root.opened().join(format!("{checkpoint}.lock"))
}

// Held while a copy is made, linked, or removed, so the sweep never removes
// a copy between a restore's check and its links.
pub(crate) fn lock(root: &StateRoot, checkpoint: CheckpointId) -> Result<FileLock> {
    files::private_directory(&root.opened())?;
    Ok(capsid_host::lock_file(&lock_path(root, checkpoint))?)
}

fn try_lock(root: &StateRoot, checkpoint: CheckpointId) -> Result<Option<FileLock>> {
    Ok(capsid_host::try_lock_file(&lock_path(root, checkpoint))?)
}

// The opened copy of the checkpoint `manifest` describes, made from its
// sealed files with `key` unless it exists. The caller holds `lock`.
pub(crate) fn ensure(
    root: &StateRoot,
    manifest: &Manifest,
    key: &SealingKey,
    _lock: &FileLock,
) -> Result<PathBuf> {
    let target = directory(root, manifest.id);
    if target.try_exists()? {
        return Ok(target);
    }

    let stage = staging(root, manifest.id);
    capsid_host::remove_tree(&stage)?;
    // The sealed files hold at least as many bytes as their plaintext has data.
    let _reserved = ledger::reserve(
        root,
        manifest.project,
        manifest.size_bytes(),
        vec![stage.clone(), target.clone()],
    )?;
    let names: Vec<String> = files(manifest).into_iter().map(|(name, _)| name).collect();
    open(
        &root.checkpoint(manifest.id),
        &stage,
        manifest.id,
        &names,
        key,
        manifest.mode,
    )?;
    publish(&stage, &target, manifest)?;
    Ok(target)
}

// Opens the sealed files `names` of `checkpoint` in the directory `sealed`
// into `stage`, which must not exist, for VMs to map.
pub fn open<N: AsRef<str>>(
    sealed: &Path,
    stage: &Path,
    checkpoint: CheckpointId,
    names: &[N],
    key: &SealingKey,
    mode: RuntimeMode,
) -> Result<()> {
    files::private_directory(stage)?;
    for name in names {
        let name = name.as_ref();
        keys::open(
            key,
            keys::binding(checkpoint, name)?,
            &sealed.join(name),
            &stage.join(name),
        )?;
    }
    protect(stage, mode)
}

// Firecracker maps the files privately and needs them unchanged for as long
// as a VM runs; a jailed one reads them as nobody.
fn protect(stage: &Path, mode: RuntimeMode) -> Result<()> {
    for name in MAPPED {
        let path = stage.join(name);
        if mode == RuntimeMode::Jailed {
            capsid_host::chown_nobody(&path)?;
        }

        fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
    }
    Ok(())
}

// Keeps the plaintext a capture left in `stage` as its checkpoint's opened
// copy, so restores and forks right after the capture decrypt nothing.
pub(crate) fn keep(root: &StateRoot, manifest: &Manifest, stage: &Path) -> Result<()> {
    let _lock = lock(root, manifest.id)?;
    let target = directory(root, manifest.id);
    if target.try_exists()? {
        return Err(Error::conflict("the checkpoint already has an opened copy"));
    }

    let opening = staging(root, manifest.id);
    capsid_host::remove_tree(&opening)?;
    files::private_directory(&opening)?;
    for (name, _) in files(manifest) {
        fs::rename(stage.join(&name), opening.join(&name))?;
    }

    protect(&opening, manifest.mode)?;
    publish(&opening, &target, manifest)
}

fn publish(stage: &Path, target: &Path, manifest: &Manifest) -> Result<()> {
    capsid_host::atomic_json(&stage.join(MANIFEST), manifest)?;
    capsid_host::sync_directory(stage)?;
    capsid_host::rename_durable(stage, target)?;
    Ok(())
}

// Links the memory and machine state of `copy` into `vm` as a restore's files,
// and clones its disk to `disk`. The caller holds the lock on the copy.
pub fn link(copy: &Path, vm: &Path, disk: &Path, mode: RuntimeMode) -> Result<()> {
    for (name, restore) in [
        (SNAPSHOT_MEMORY, RESTORE_MEMORY),
        (SNAPSHOT_MACHINE, RESTORE_MACHINE),
    ] {
        fs::remove_file(vm.join(restore)).ignore_not_found()?;
        fs::hard_link(copy.join(name), vm.join(restore))?;
    }
    clone_disk(
        &copy.join(PRIVATE_DISK),
        disk,
        None,
        mode == RuntimeMode::Jailed,
    )
}

// Clones a captured disk to `disk`, so that a crash leaves the whole clone or
// none. With `bytes`, a source of another size fails.
pub fn clone_disk(source: &Path, disk: &Path, bytes: Option<u64>, nobody: bool) -> Result<()> {
    let staging = Scratch::new(disk.with_extension("clone.tmp"));
    fs::remove_file(staging.path()).ignore_not_found()?;
    let clone = capsid_host::clone_private(source, staging.path(), bytes)?;
    if nobody {
        capsid_host::fchown_nobody(&clone)?;
    }

    clone.sync_all()?;
    Ok(capsid_host::rename_durable(staging.path(), disk)?)
}

// Removes the opened copy of a checkpoint that is gone. Sandboxes that link
// its files keep them until they stop.
pub fn remove(root: &StateRoot, checkpoint: CheckpointId) -> Result<()> {
    if !root.opened().try_exists()? {
        return Ok(());
    }

    let _lock = lock(root, checkpoint)?;
    capsid_host::remove_tree(&directory(root, checkpoint))?;
    Ok(capsid_host::remove_tree(&staging(root, checkpoint))?)
}

// Removes opened copies whose checkpoint is gone or that no sandbox has
// linked for `IDLE_TTL`, and what a dead restore left half made.
pub fn sweep(root: &StateRoot) -> Result<()> {
    sweep_where(root, |checkpoint, copy| {
        Ok(!root.checkpoint(checkpoint).try_exists()? || unused_for(copy, IDLE_TTL)?)
    })
}

// Removes every opened copy that no sandbox maps, to make room for a capture
// or a transfer.
pub(crate) fn evict_unused(root: &StateRoot) -> Result<()> {
    sweep_where(root, |_, copy| unused_for(copy, Duration::ZERO))
}

fn sweep_where(
    root: &StateRoot,
    mut remove: impl FnMut(CheckpointId, &Path) -> Result<bool>,
) -> Result<()> {
    for path in capsid_host::sorted_entries(&root.opened())? {
        let Some(name) = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
        else {
            continue;
        };
        if let Some(checkpoint) = name
            .strip_prefix('.')
            .and_then(|name| name.strip_suffix(".opening"))
        {
            // A restore that holds the lock is still opening it.
            if let Ok(checkpoint) = checkpoint.parse()
                && try_lock(root, checkpoint)?.is_some()
            {
                capsid_host::remove_tree(&path)?;
            }

            continue;
        }

        if let Some(checkpoint) = name.strip_suffix(".lock") {
            let Ok(checkpoint) = checkpoint.parse() else {
                continue;
            };
            if !directory(root, checkpoint).try_exists()?
                && !root.checkpoint(checkpoint).try_exists()?
                && let Some(_lock) = try_lock(root, checkpoint)?
            {
                fs::remove_file(&path).ignore_not_found()?;
            }

            continue;
        }

        let Ok(checkpoint) = name.parse() else {
            continue;
        };
        if !remove(checkpoint, &path)? {
            continue;
        }

        if let Some(_lock) = try_lock(root, checkpoint)?
            && remove(checkpoint, &path)?
        {
            capsid_host::remove_tree(&path)?;
        }
    }
    Ok(())
}

// Whether no VM has linked the copy's files for `idle`: a link or an unlink
// changes a file's change time, and every VM that maps a file links it.
pub fn unused_for(copy: &Path, idle: Duration) -> Result<bool> {
    for name in MAPPED {
        let Some(metadata) = fs::symlink_metadata(copy.join(name)).ignore_not_found()? else {
            continue;
        };
        if metadata.nlink() > 1 || changed_within(&metadata, idle) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn changed_within(metadata: &Metadata, idle: Duration) -> bool {
    // A clock before 1970 counts as changed just now, which keeps the copy.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let changed = metadata.ctime().max(0).unsigned_abs();
    now.saturating_sub(changed) < idle.as_secs()
}

#[cfg(test)]
mod tests;
