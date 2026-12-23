use std::{fs::File, path::Path, process::Stdio};

use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::AttemptId;
use capsid_runtime::host;
use capsid_task::{AttemptTask, Invocation};
use rustix::fs;

// Has `task` unpack an image into `staging`, inside a user namespace, and moves
// the image's root to `target`.
pub(crate) fn unpack_image(
    state: &StateRoot,
    task: AttemptTask,
    attempt: AttemptId,
    staging: &Path,
    target: &Path,
) -> Result<()> {
    host::remove_root(staging)?;
    files::private_directory(staging)?;
    let output = Invocation::of_attempt(state, task, attempt)
        .reexec()
        .stdin(Stdio::null())
        .output()?;
    if !output.status.success() {
        host::remove_root(staging)?;
        return Err(Error::internal(format!(
            "unpacking the image failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }

    // Once the root has its name nothing checks it again, so its files have to
    // be on the disk first.
    fs::syncfs(File::open(staging)?)?;
    capsid_host::rename_durable(&host::unpacked(staging), target)?;
    Ok(host::remove_root(staging)?)
}
