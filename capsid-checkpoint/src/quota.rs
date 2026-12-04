use std::{fs, path::Path};

use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::Category;

use super::{DISK_HEADROOM, STORAGE_BUDGET, open_file};

pub fn reserve(root: &Path, additional: u64) -> Result<()> {
    let directory = root.join("checkpoints");
    capsid_host::private_directory(&directory)?;
    let used = used(root)?;
    let space = rustix::fs::statvfs(root)?;
    let available = space.f_bavail.saturating_mul(space.f_frsize);
    if used.saturating_add(additional) > STORAGE_BUDGET
        || available.saturating_sub(additional) < DISK_HEADROOM
    {
        return Err(Error::new(
            Category::StorageFull,
            "checkpoint would exceed its logical storage budget or host disk headroom",
        ));
    }
    Ok(())
}

fn length(path: &Path) -> Result<u64> {
    open_file(path)
        .ignore_not_found()?
        .map_or(Ok(0), |file| Ok(file.metadata()?.len()))
}

pub fn used(root: &Path) -> Result<u64> {
    let mut used: u64 = 0;
    let checkpoints = root.join("checkpoints");
    if checkpoints.try_exists()? {
        for entry in fs::read_dir(&checkpoints)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                return Err(Error::invalid("unexpected checkpoint catalog entry"));
            }
            for file in fs::read_dir(entry.path())? {
                used = used.saturating_add(length(&file?.path())?);
            }
        }
    }

    let attempts = root.attempts();
    if attempts.try_exists()? {
        for attempt in fs::read_dir(attempts)? {
            let attempt = attempt?;
            if !attempt.file_type()?.is_dir() {
                return Err(Error::invalid("unexpected attempt directory entry"));
            }

            let Some(config): Option<SupervisorConfig> =
                capsid_host::read_json_optional(&attempt.path().join("supervisor.json"))?
            else {
                continue;
            };
            let vm = capsid_runtime::directory(root, &config.launch());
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

    type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_sparse_checkpoint_is_charged_by_logical_size_before_admission() -> Result {
        let root = tempfile::tempdir()?;
        let directory = root
            .path()
            .join("checkpoints")
            .join(uuid::Uuid::new_v4().to_string());
        capsid_host::private_directory(&directory)?;
        let file = fs::File::create(directory.join("memory"))?;
        file.set_len(STORAGE_BUDGET)?;
        assert_eq!(used(root.path())?, STORAGE_BUDGET);
        assert_eq!(
            reserve(root.path(), 1).err().map(|error| error.category()),
            Some(Category::StorageFull)
        );
        Ok(())
    }
}
