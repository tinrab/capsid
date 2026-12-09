use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_error::Result;
use capsid_host::{IgnoreNotFound, StateLayout, diagnostic};
use capsid_protocol::ErrorReport;
use uuid::Uuid;

// The working directory of a commit or a push under the state's imports,
// removed when the request ends however it ends.
pub(crate) struct Scratch(PathBuf);

// Removes what requests left when their daemon stopped.
pub(crate) fn sweep(root: &Path) -> Result<()> {
    fs::remove_dir_all(root.imports()).ignore_not_found()?;
    Ok(())
}

impl Scratch {
    pub(crate) fn create(root: &Path, kind: &str) -> Result<Self> {
        let path = root
            .imports()
            .join(format!("{kind}-{}", Uuid::new_v4().simple()));
        capsid_host::private_directory(&path)?;
        Ok(Self(path))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            diagnostic::warning!(
                "scratch cleanup of {}: {}",
                self.0.display(),
                error.report()
            );
        }
    }
}
