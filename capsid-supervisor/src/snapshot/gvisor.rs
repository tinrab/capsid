use std::{collections::BTreeMap, fs, os::unix::fs::symlink, path::Path};

use capsid_attempt::SupervisorConfig;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot};
use capsid_model::RuntimeMode;
use capsid_runtime::{
    RuntimeConfig,
    gvisor::{Sandbox, SaveResult},
};

use crate::snapshot::LOCK;

// The directory in a snapshot that `runsc` and the launcher wrote for a sandbox
// that has no disk of its own.
const SAVED: &str = "saved";

// Whether the sandboxes of a snapshot read it where it is: the guest chose the
// modes of the files in it, so it moves only as a whole.
pub(crate) fn shares(config: &SupervisorConfig) -> bool {
    config.mode == RuntimeMode::Confined && matches!(config.runtime, RuntimeConfig::Gvisor(_))
}

// Links the snapshot in `source` to where the launcher restores a sandbox from,
// and returns what keeps it there.
pub(crate) fn share(
    state: &StateRoot,
    config: &SupervisorConfig,
    source: &Path,
) -> Result<FileLock> {
    let sandbox = Sandbox::of(state, &config.launch(), config.runtime.gvisor()?);
    let hold = capsid_host::try_lock_file_shared(&source.join(LOCK))?;
    // Who has the lock alone removes the snapshot.
    let saved = source.join(SAVED);
    let hold = hold
        .filter(|_| saved.is_dir())
        .ok_or_else(|| Error::not_found("the snapshot is being removed"))?;
    files::private_directory(&sandbox.directory)?;
    symlink(saved, sandbox.restored())?;
    Ok(hold)
}

// Moves what was saved in `stage` to the snapshot in `staging`, and returns its
// size.
pub(crate) fn keep(
    state: &StateRoot,
    config: &SupervisorConfig,
    stage: &Path,
    staging: &Path,
) -> Result<BTreeMap<String, u64>> {
    let sandbox = Sandbox::of(state, &config.launch(), config.runtime.gvisor()?);
    let saved: SaveResult = capsid_host::read_json(&sandbox.save_result())?;
    fs::rename(stage, staging.join(SAVED))?;
    Ok([(SAVED.to_owned(), saved.bytes)].into())
}
