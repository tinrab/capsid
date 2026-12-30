use std::{
    fs::{self, File, FileTimes},
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    time::SystemTime,
};

use capsid_core::{IgnoreNotFound, Scratch, files};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::dataset::Manifest;

use crate::{
    Key, erofs,
    files::{object, read_manifest},
};

const DISK_MODE: u32 = 0o444;

// A version as a read-only disk for VMs, made once per host and shared by every
// VM there that mounts it. The host never mounts it.
pub fn disk(root: &StateRoot, key: &Key) -> Result<PathBuf> {
    let path = root.dataset_disk(key.project, &key.manifest);
    if path.is_file() {
        // The cache removes what was used longest ago.
        File::open(&path)?.set_times(FileTimes::new().set_modified(SystemTime::now()))?;
        return Ok(path);
    }

    let manifest = Manifest::decode(&read_manifest(root, key)?)?;
    files::private_directory(&key.directory(root).trees())?;
    let staging = Scratch::new(path.with_extension("erofs.tmp"));
    let disk = File::create(staging.path())?;
    erofs::write(&disk, &manifest, |digest| {
        Ok(File::open(object(root, key.project, digest))?)
    })?;
    disk.sync_all()?;
    // A jailed VMM reads it as `nobody`.
    disk.set_permissions(fs::Permissions::from_mode(DISK_MODE))?;
    staging.persist(&path)?;
    capsid_host::sync_directory(key.directory(root).trees())?;
    Ok(path)
}

pub(crate) fn remove_disk(root: &StateRoot, key: &Key) -> Result<()> {
    fs::remove_file(root.dataset_disk(key.project, &key.manifest)).ignore_not_found()?;
    Ok(())
}
