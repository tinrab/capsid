use std::{sync::Arc, time::Duration};

use capsid_authority::Authority;
use capsid_cluster_registry::Registry;
use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, Repeated},
};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{ControllerCredentials, Identity};
use capsid_model::time::UnixMillis;
use tokio::time;

use crate::transport::Operations;

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(2);

// Gives this controller new certificates when those it has end soon, or name
// another address than others reach it at.
pub(crate) fn renew(
    root: &StateRoot,
    authority: &Authority,
    identity: &Arc<Identity>,
    now: UnixMillis,
) -> Result<()> {
    let held = ControllerCredentials::load_if_present(root)?;
    if held.is_some_and(|held| !held.due(identity.endpoint, now)) {
        return Ok(());
    }

    let ca = Registry::open_existing(authority, Arc::clone(identity))?
        .ok_or_else(|| Error::busy("this controller doesn't have the cluster's registry yet"))?
        .certificate_authority()?;
    let credentials = ControllerCredentials::issue(&ca, identity.node, identity.endpoint, now)?;
    credentials.save(root)?;
    Ok(authority.signatory().install(credentials)?)
}

// The certificates that a controller starts with. One whose keyring is sealed
// can't renew them, and serves with what it has.
pub(crate) fn ensure(
    root: &StateRoot,
    authority: &Authority,
    identity: &Arc<Identity>,
) -> Result<()> {
    let Some(held) = ControllerCredentials::load_if_present(root)? else {
        return renew(root, authority, identity, UnixMillis::now());
    };
    Ok(authority.signatory().install(held)?)
}

// Seals the CA's key once there is a keyring, and takes the plain one out of
// this controller's files.
fn seal(authority: &Authority, identity: &Arc<Identity>, compacted: bool) -> Result<bool> {
    let Some(mut registry) = Registry::open_existing(authority, Arc::clone(identity))? else {
        return Ok(false);
    };
    if !registry.ca_key_sealed()? {
        if authority.keyring().is_sealed() || !registry.connection.leader() {
            return Ok(false);
        }

        registry.seal_ca_key()?;
    }

    if !compacted {
        authority.compact()?;
    }
    Ok(true)
}

pub(crate) async fn maintain(
    root: StateRoot,
    authority: Authority,
    identity: Arc<Identity>,
    operations: Operations,
) {
    let mut failure = Repeated::at(Level::Error);
    let mut compacted = false;
    loop {
        let (root, authority, identity) = (root.clone(), authority.clone(), Arc::clone(&identity));
        let maintained = operations
            .run(move || {
                renew(&root, &authority, &identity, UnixMillis::now())?;
                seal(&authority, &identity, compacted)
            })
            .await;
        compacted |= matches!(maintained, Ok(true));
        failure.update(
            "controller certificate",
            maintained.err().map(|error| error.report().to_string()),
        );
        time::sleep(MAINTENANCE_INTERVAL).await;
    }
}
