use std::fs;

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;

pub fn check(root: &StateRoot) -> Result<()> {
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
