use std::{
    fs,
    path::Path,
    time::{Duration, Instant},
};

use capsid_attempt::SupervisorConfig;
use capsid_core::{IgnoreNotFound as _, poll_until};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::checkpoint::RestoreSource;
use capsid_protocol::{CheckpointId, checkpoint::Action};
use capsid_runtime::{
    firecracker::{RESTORE_PRIVATE, RESTORE_VOLUME},
    gvisor::{STATE_FILES, Sandbox, SaveResult},
    host::remove_root,
};

use crate::{
    barrier,
    capture::{Saved, Source},
    gate::Gate,
    layout::Layout,
    restore::rebind,
};

// How long `runsc` may take to start a sandbox from its state. The memory follows
// while the sandbox runs.
const LOAD_TIMEOUT: Duration = Duration::from_mins(1);

const SAVE_TIMEOUT: Duration = Duration::from_mins(5);

const POLL_INTERVAL: Duration = Duration::from_millis(10);

// Has the launcher save the sandbox and freeze its disks.
pub(crate) fn save(
    source: &mut Source<'_>,
    stage: &Path,
    checkpoint: CheckpointId,
    prepare: Action,
) -> Result<Saved> {
    let (root, config) = (source.root, source.config);
    let sandbox = Sandbox::of(root, &config.launch(), config.runtime.gvisor()?);
    fs::remove_file(sandbox.save_result()).ignore_not_found()?;
    barrier::begin(root, config, checkpoint, prepare, source.gate)?;
    source.process.save()?;
    let result: SaveResult = poll_until(SAVE_TIMEOUT, POLL_INTERVAL, || {
        if source.process.try_wait()?.is_some() {
            return Err(Error::internal("the sandbox ended while it was saved"));
        }
        Ok(capsid_host::read_json_optional(&sandbox.save_result())?)
    })?
    .ok_or_else(|| Error::timed_out("saving the sandbox took too long"))?;
    if let Some(error) = result.error {
        return Err(Error::internal(error));
    }
    Ok(Saved {
        files: STATE_FILES
            .map(|name| (stage.join(name), name.to_owned()))
            .into(),
        ..Saved::default()
    })
}

// Binds the sandbox that the launcher started from its state to this attempt,
// and releases the tasks its barrier stopped.
pub(crate) fn load(
    root: &StateRoot,
    config: &SupervisorConfig,
    restore: &RestoreSource,
    gate: &Gate,
) -> Result<()> {
    rebind(root, config, restore, Instant::now() + LOAD_TIMEOUT, gate)?;
    // `runsc` opened them before the sandbox ran, and reads on from there.
    Ok(Layout::of(root, config)?.discard_loaded()?)
}

pub(crate) fn release_inputs(layout: &Layout) -> Result<()> {
    remove_root(&layout.stage)?;
    layout.discard_loaded()?;
    for name in [RESTORE_PRIVATE, RESTORE_VOLUME] {
        fs::remove_file(layout.directory.join(name)).ignore_not_found()?;
    }
    Ok(())
}
