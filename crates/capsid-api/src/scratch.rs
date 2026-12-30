use std::fs;

use capsid_core::{IgnoreNotFound, Scratch, files};
use capsid_error::Result;
use capsid_host::StateRoot;
use uuid::Uuid;

// Removes what requests left when their daemon stopped.
pub(crate) fn sweep(root: &StateRoot) -> Result<()> {
    fs::remove_dir_all(root.scratch()).ignore_not_found()?;
    Ok(())
}

// The working directory of a push or a pull, removed when the request ends
// however it ends.
pub(crate) fn create(root: &StateRoot, kind: &str) -> Result<Scratch> {
    let name = format!("{kind}-{}", Uuid::new_v4().simple());
    let scratch = Scratch::new(root.scratch().join(name));
    files::private_directory(scratch.path())?;
    Ok(scratch)
}
