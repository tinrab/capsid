use std::{fs, path::Path};

use capsid_attempt::SupervisorConfig;
use capsid_core::{Category, IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::AttemptId;
use capsid_runtime::firecracker::{
    CHECKPOINT_STAGE, PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY, RESTORE_PRIVATE,
    SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
};
use capsid_transfer::open_file;

pub(crate) const STORAGE_BUDGET: u64 = 4 * 1024 * 1024 * 1024;

pub fn reserve(root: &StateRoot, additional: u64) -> Result<()> {
    files::private_directory(&root.checkpoints())?;
    if used(root)?.saturating_add(additional) > STORAGE_BUDGET
        || !capsid_host::keeps_disk_headroom(root, additional)?
    {
        return Err(Error::failure(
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

pub(crate) fn used(root: &StateRoot) -> Result<u64> {
    let mut used: u64 = 0;
    let checkpoints = root.checkpoints();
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

            let Some(id) = attempt
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<AttemptId>().ok())
            else {
                continue;
            };
            let Some(config): Option<SupervisorConfig> =
                capsid_host::read_json_optional(&root.attempt(id).supervisor())?
            else {
                continue;
            };
            let vm = capsid_runtime::directory(root, &config.launch());
            let stage = vm.join(CHECKPOINT_STAGE);
            for path in [
                stage.join(SNAPSHOT_MEMORY),
                stage.join(SNAPSHOT_MACHINE),
                vm.join(RESTORE_MEMORY),
                vm.join(RESTORE_MACHINE),
                vm.join(RESTORE_PRIVATE),
            ] {
                used = used.saturating_add(length(&path)?);
            }
            if config.restore.is_some() {
                used = used.saturating_add(length(&vm.join(PRIVATE_DISK))?);
            }
        }
    }
    Ok(used)
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use capsid_core::{Category, files, testing::Result};
    use capsid_host::StateRoot;
    use capsid_model::CheckpointId;
    use capsid_runtime::firecracker::SNAPSHOT_MEMORY;

    use crate::quota::{STORAGE_BUDGET, reserve, used};

    #[test]
    fn test_sparse_checkpoint_is_charged_by_logical_size_before_admission() -> Result {
        let root = tempfile::tempdir()?;
        let directory = StateRoot::new(root.path()).checkpoint(CheckpointId::new());
        files::private_directory(&directory)?;
        let file = File::create(directory.join(SNAPSHOT_MEMORY))?;
        file.set_len(STORAGE_BUDGET)?;
        assert_eq!(used(&StateRoot::new(root.path()))?, STORAGE_BUDGET);
        assert_eq!(
            reserve(&StateRoot::new(root.path()), 1)
                .err()
                .map(|error| error.category()),
            Some(Category::StorageFull)
        );
        Ok(())
    }
}
