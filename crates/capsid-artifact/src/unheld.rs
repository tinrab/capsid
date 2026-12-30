use std::collections::BTreeSet;

use capsid_core::{IgnoreNotFound, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_protocol::ContentDigest;

// Nearly every file of the cluster may be nowhere after a restore, which is more
// than other state has room for.
const MAX_BYTES: u64 = 64 * MIB;

// Writes down what no controller has a copy of, as this one found out when it
// asked the others.
pub fn note(root: &StateRoot, unheld: &BTreeSet<ContentDigest>) -> Result<()> {
    if *unheld != noted(root)? {
        capsid_host::atomic_json(&root.unheld(), unheld)?;
    }
    Ok(())
}

pub fn contains(root: &StateRoot, digest: &ContentDigest) -> Result<bool> {
    Ok(noted(root)?.contains(digest))
}

// Why this controller can't give out `what` with the digest: it's nowhere, or
// still on its way from another one, such as after a change of the leader.
pub(crate) fn absent(root: &StateRoot, digest: &ContentDigest, what: &str) -> Error {
    match contains(root, digest) {
        Ok(true) => Error::not_found(format!("no controller has {what} {digest}")),
        Ok(false) => Error::busy(format!(
            "this controller is still copying {what} {digest}; try again in a moment"
        )),
        Err(error) => error,
    }
}

fn noted(root: &StateRoot) -> Result<BTreeSet<ContentDigest>> {
    let noted: Option<BTreeSet<_>> =
        capsid_host::read_json_within(&root.unheld(), MAX_BYTES).ignore_not_found()?;
    Ok(noted.unwrap_or_default())
}
