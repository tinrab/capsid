mod history;
mod inventory;
mod remote;

use std::{fs, path::Path};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;

pub use crate::{
    history::check_worker_history,
    inventory::{Blocker, Inventory, inspect},
    remote::{RemoteInstance, RemoteVolume},
};

pub fn check(root: &Path) -> Result<()> {
    if fs::symlink_metadata(root.recovery_marker())
        .ignore_not_found()?
        .is_some()
    {
        return Err(Error::internal(
            "state recovery is incomplete: verify restored content and worker ownership before removing recovery.json",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
