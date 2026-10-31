//! Count logical file sizes, including restore copies and unfinished capture staging.

use super::{DISK_HEADROOM, STORAGE_BUDGET, invalid, open_file};
use crate::{
    host,
    supervisor::{self, SupervisorConfig},
};
use std::{fs, io, path::Path};

pub(crate) fn reserve(root: &Path, additional: u64) -> io::Result<()> {
    let directory = root.join("checkpoints");
    supervisor::private_directory(&directory)?;
    let used = used(root)?;
    let space = rustix::fs::statvfs(root)?;
    let available = space.f_bavail.saturating_mul(space.f_frsize);
    if used.saturating_add(additional) > STORAGE_BUDGET
        || available.saturating_sub(additional) < DISK_HEADROOM
    {
        return Err(io::Error::new(
            io::ErrorKind::StorageFull,
            "checkpoint would exceed its logical storage budget or host disk headroom",
        ));
    }
    Ok(())
}

fn length(path: &Path) -> io::Result<u64> {
    match open_file(path) {
        Ok(file) => Ok(file.metadata()?.len()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

pub(crate) fn used(root: &Path) -> io::Result<u64> {
    let mut used: u64 = 0;
    let checkpoints = root.join("checkpoints");
    if checkpoints.try_exists()? {
        for entry in fs::read_dir(&checkpoints)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                return Err(invalid("unexpected checkpoint catalog entry"));
            }
            for file in fs::read_dir(entry.path())? {
                used = used.saturating_add(length(&file?.path())?);
            }
        }
    }
    let attempts = root.join("attempts");
    if attempts.try_exists()? {
        for attempt in fs::read_dir(attempts)? {
            let attempt = attempt?;
            if !attempt.file_type()?.is_dir() {
                return Err(invalid("unexpected attempt directory entry"));
            }
            let config: SupervisorConfig =
                match host::read_json(&attempt.path().join("supervisor.json")) {
                    Ok(config) => config,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
            let vm = supervisor::runtime_dir(root, &config);
            for name in [
                "checkpoint-stage/memory",
                "checkpoint-stage/machine",
                "restore-memory",
                "restore-machine",
                "restore-private",
            ] {
                used = used.saturating_add(length(&vm.join(name))?);
            }
            if config.restore.is_some() {
                used = used.saturating_add(length(&vm.join("private.ext4"))?);
            }
        }
    }
    Ok(used)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sparse_checkpoint_is_charged_by_logical_size_before_admission() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let directory = root
            .path()
            .join("checkpoints")
            .join(uuid::Uuid::new_v4().to_string());
        supervisor::private_directory(&directory)?;
        let file = fs::File::create(directory.join("memory"))?;
        file.set_len(STORAGE_BUDGET)?;
        assert_eq!(used(root.path())?, STORAGE_BUDGET);
        assert_eq!(
            reserve(root.path(), 1).err().map(|error| error.kind()),
            Some(io::ErrorKind::StorageFull)
        );
        Ok(())
    }
}
