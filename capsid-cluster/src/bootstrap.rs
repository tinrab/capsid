use std::sync::Arc;

use capsid_authority::Authority;
use capsid_cluster_registry::Registry;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot, try_lock_file};
use capsid_identity::{ControlTransport, Identity};
use capsid_membership::p2p;
use capsid_model::{NodeId, cluster::Endpoint, time::UnixMillis};

use crate::controllers::certificate;

fn lock(root: &StateRoot) -> Result<FileLock> {
    files::private_directory(&root.cluster())?;
    try_lock_file(&root.cluster().bootstrap_lock())?
        .ok_or_else(|| Error::busy("cluster bootstrap is already in progress; try again"))
}

// The identity of this controller's cluster, which its first start creates.
// Other hosts can't reach it until `open` gives it an address.
pub(crate) fn initialize(
    root: &StateRoot,
    authority: &Authority,
    node: NodeId,
) -> Result<Identity> {
    let _lock = lock(root)?;
    let held = Identity::load_if_present(root)?;
    let created = held.is_none();
    let identity = Arc::new(match held {
        Some(identity) => identity,
        None => Registry::found(authority, node, UnixMillis::now())?,
    });
    if identity.node != node {
        return Err(Error::conflict(
            "the cluster identity in this state directory belongs to another node",
        ));
    }

    certificate::ensure(root, authority, &identity)?;
    if created {
        capsid_host::atomic_json(&root.cluster().identity(), &*identity)?;
    }
    Ok(Arc::unwrap_or_clone(identity))
}

// Opens the cluster to other hosts at `endpoint`, which is final: members hold
// it. The registry learns it first, so a retry after a crash finishes the rest.
pub(crate) fn open(
    root: &StateRoot,
    authority: &Authority,
    endpoint: Endpoint,
    control_transport: ControlTransport,
) -> Result<Identity> {
    let _lock = lock(root)?;
    let mut identity = Identity::load(root)?;
    if let Some(current) = identity.endpoint {
        if current != endpoint || identity.info.control_transport != control_transport {
            return Err(Error::conflict(
                "cluster is already open at a different endpoint or control transport",
            ));
        }
        return Ok(identity);
    }

    if p2p::configured(root)? {
        identity.info.libp2p = Some(capsid_p2p::Identity::load(&root.peer())?.peer_id());
    } else if control_transport == ControlTransport::Libp2p {
        return Err(Error::invalid("libp2p control requires a peer profile"));
    }

    identity.endpoint = Some(endpoint);
    identity.info.controllers = vec![endpoint];
    identity.info.control_transport = control_transport;
    identity.info.validate()?;
    let identity = Arc::new(identity);
    let mut registry = Registry::open(authority, Arc::clone(&identity))?;
    // The certificate has to name the endpoint, so a sealed keyring refuses this
    // before anything changes.
    registry.certificate_authority()?;
    registry.set_endpoint(endpoint)?;
    certificate::renew(root, authority, &identity, UnixMillis::now())?;
    capsid_host::atomic_json(&root.cluster().identity(), &*identity)?;
    Ok(Arc::unwrap_or_clone(identity))
}
