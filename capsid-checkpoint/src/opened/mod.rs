use std::{
    fs::{self, Metadata},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use capsid_core::{IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, MANIFEST, StateRoot, secret::SealingKey};
use capsid_model::{CheckpointId, RuntimeMode, checkpoint::Manifest};
use capsid_runtime::firecracker::{
    PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
};

use crate::{keys, ledger};

// How long an opened copy that no sandbox maps is kept for the next restore
// or fork, such as the forks that follow a capture.
pub const IDLE: Duration = Duration::from_mins(10);

const FILES: [&str; 3] = [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK];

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
    remove_tree(&stage)?;
    // The sealed files hold at least as many bytes as their plaintext has data.
    let bytes = manifest
        .memory
        .size_bytes
        .saturating_add(manifest.machine_state.size_bytes)
        .saturating_add(manifest.private_disk.size_bytes);
    let _reserved = ledger::reserve(
        root,
        manifest.project,
        bytes,
        vec![stage.clone(), target.clone()],
    )?;
    files::private_directory(&stage)?;
    let sealed = root.checkpoint(manifest.id);
    for name in FILES {
        keys::open(
            key,
            keys::binding(manifest.id, name)?,
            &sealed.join(name),
            &stage.join(name),
        )?;
    }

    publish(&stage, &target, manifest)?;
    Ok(target)
}

// Keeps the plaintext a capture left in `stage` as its checkpoint's opened
// copy, so restores and forks right after the capture decrypt nothing.
pub(crate) fn keep(root: &StateRoot, manifest: &Manifest, stage: &Path) -> Result<()> {
    let lock = lock(root, manifest.id)?;
    let target = directory(root, manifest.id);
    if target.try_exists()? {
        return Err(Error::conflict("the checkpoint already has an opened copy"));
    }

    let opening = staging(root, manifest.id);
    remove_tree(&opening)?;
    files::private_directory(&opening)?;
    for name in FILES {
        fs::rename(stage.join(name), opening.join(name))?;
    }

    publish(&opening, &target, manifest)?;
    drop(lock);
    Ok(())
}

fn publish(stage: &Path, target: &Path, manifest: &Manifest) -> Result<()> {
    for name in MAPPED {
        let path = stage.join(name);
        // Firecracker maps the files privately and needs them unchanged for
        // as long as a VM runs; a jailed one reads them as nobody.
        if manifest.mode == RuntimeMode::Jailed {
            capsid_host::chown_nobody(&path)?;
        }

        fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
    }

    capsid_host::atomic_json(&stage.join(MANIFEST), manifest)?;
    capsid_host::sync_directory(stage)?;
    capsid_host::rename_durable(stage, target)?;
    Ok(())
}

// Links the copy's memory and machine state into `vm` as a restore's files,
// and clones its disk to `disk`. The caller holds `lock`.
pub(crate) fn link(
    copy: &Path,
    vm: &Path,
    disk: &Path,
    mode: RuntimeMode,
    _lock: &FileLock,
) -> Result<()> {
    for (name, restore) in [
        (SNAPSHOT_MEMORY, RESTORE_MEMORY),
        (SNAPSHOT_MACHINE, RESTORE_MACHINE),
    ] {
        fs::remove_file(vm.join(restore)).ignore_not_found()?;
        fs::hard_link(copy.join(name), vm.join(restore))?;
    }

    fs::remove_file(disk).ignore_not_found()?;
    let file = capsid_host::clone_private(&copy.join(PRIVATE_DISK), disk, None)?;
    if mode == RuntimeMode::Jailed {
        capsid_host::fchown_nobody(&file)?;
    }

    file.sync_all()?;
    Ok(())
}

// Removes the opened copy of a checkpoint that is gone. Sandboxes that link
// its files keep them until they stop.
pub fn remove(root: &StateRoot, checkpoint: CheckpointId) -> Result<()> {
    if !root.opened().try_exists()? {
        return Ok(());
    }

    let _lock = lock(root, checkpoint)?;
    remove_tree(&directory(root, checkpoint))?;
    remove_tree(&staging(root, checkpoint))
}

// Removes opened copies whose checkpoint is gone or that no sandbox has
// linked for `IDLE`, and what a dead restore left half made.
pub fn sweep(root: &StateRoot) -> Result<()> {
    sweep_where(root, |checkpoint, copy| {
        Ok(!root.checkpoint(checkpoint).try_exists()? || unused_for(copy, IDLE)?)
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
                remove_tree(&path)?;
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
            remove_tree(&path)?;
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

fn remove_tree(path: &Path) -> Result<()> {
    fs::remove_dir_all(path).ignore_not_found()?;
    Ok(())
}

#[cfg(test)]
mod tests;
