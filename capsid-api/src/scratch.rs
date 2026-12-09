use std::{fs, path::Path};

use capsid_core::{IgnoreNotFound, Scratch};
use capsid_error::Result;
use capsid_host::StateLayout;
use uuid::Uuid;

// Removes what requests left when their daemon stopped.
pub(crate) fn sweep(root: &Path) -> Result<()> {
    fs::remove_dir_all(root.imports()).ignore_not_found()?;
    Ok(())
}

// The working directory of a commit or a push under the state's imports,
// removed when the request ends however it ends.
pub(crate) fn create(root: &Path, kind: &str) -> Result<Scratch> {
    let name = format!("{kind}-{}", Uuid::new_v4().simple());
    let scratch = Scratch::new(root.imports().join(name));
    capsid_host::private_directory(scratch.path())?;
    Ok(scratch)
}
