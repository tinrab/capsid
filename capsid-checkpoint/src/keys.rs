use std::{fs::File, path::Path};

use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{Earlier, FileBinding, KeyDirectory, SealedHeader, SealingKey, open_file, seal_file},
};
use capsid_model::CheckpointId;
use capsid_runtime::{
    firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY},
    gvisor::{KERNEL, PAGE_INDEX, PAGES},
};

// The binding of the first volume's file; the others follow it.
const VOLUMES: u8 = 5;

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

// Each file of a checkpoint is sealed for its place, so files can't be
// swapped within a checkpoint or between checkpoints.
pub fn binding(checkpoint: CheckpointId, file: &str) -> Result<FileBinding> {
    let file = match file {
        SNAPSHOT_MEMORY | PAGES => 1,
        SNAPSHOT_MACHINE | KERNEL => 2,
        PAGE_INDEX => 3,
        PRIVATE_DISK => 4,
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

// Seals `source` into a new private file at `target`, which shares what is as it
// was in `earlier`.
pub fn seal(
    key: &SealingKey,
    binding: FileBinding,
    source: &Path,
    target: &Path,
    earlier: Option<Earlier<'_>>,
) -> Result<SealedHeader> {
    let file = capsid_host::create_private(target)?;
    let header = seal_file(key, binding, &File::open(source)?, &file, earlier)?;
    file.sync_all()?;
    Ok(header)
}

// Opens the sealed file `source` into a new private file at `target`, which
// isn't synced.
pub fn open(key: &SealingKey, binding: FileBinding, source: &Path, target: &Path) -> Result<File> {
    let file = capsid_host::create_private(target)?;
    open_file(key, binding, File::open(source)?, &file)?;
    Ok(file)
}
