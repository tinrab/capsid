use std::fs;

use capsid_authority::Authority;
use capsid_cluster_registry as registry;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot, present, try_lock_file};
use capsid_identity::{ControlTransport, Identity, private_read};
use capsid_membership::p2p;
use capsid_model::{NodeId, cluster::Endpoint, time::UnixMillis};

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
    let committed = root.cluster().identity();
    let pending = root.cluster().bootstrap();
    if present(&committed)? {
        let identity = Identity::load(root)?;
        if identity.node != node {
            return Err(Error::conflict(
                "the cluster identity in this state directory belongs to another node",
            ));
        }

        // A joining controller has no registry until the leader sends it.
        registry::Registry::initialize(authority, &identity)?;
        return Ok(identity);
    }

    let identity = if present(&pending)? {
        private_read::<Identity>(&pending)?
    } else {
        if registry::Registry::initialized(root)? {
            return Err(Error::conflict(
                "cluster signing identity is missing; restore it before restarting this controller",
            ));
        }

        let identity = capsid_identity::bootstrap(node, None, UnixMillis::now())?;
        capsid_host::atomic_json(&pending, &identity)?;
        identity
    };
    identity.info.validate()?;
    if identity.node != node {
        return Err(Error::conflict(
            "resume bootstrap with its original node identity",
        ));
    }

    registry::Registry::initialize(authority, &identity)?;
    capsid_host::atomic_json(&committed, &identity)?;
    fs::remove_file(pending)?;
    capsid_host::sync_directory(root.cluster())?;
    Ok(identity)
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
    registry::Registry::open(authority, identity.clone())?.set_endpoint(endpoint)?;
    capsid_host::atomic_json(&root.cluster().identity(), &identity)?;
    Ok(identity)
}
