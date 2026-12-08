use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_error::Result;
use capsid_host::{IgnoreNotFound, StateLayout, diagnostic};

// The working directory of a commit or a push under the state's imports,
// removed when the request ends however it ends.
pub(crate) struct Scratch(PathBuf);

impl Scratch {
    pub(crate) fn create(root: &Path, name: &str) -> Result<Self> {
        let path = root.imports().join(name);
        // A request with this name that stopped with its daemon left it.
        if fs::symlink_metadata(&path).ignore_not_found()?.is_some() {
            fs::remove_dir_all(&path)?;
        }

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
            diagnostic::warning!("scratch cleanup of {}: {error}", self.0.display());
        }
    }
}
