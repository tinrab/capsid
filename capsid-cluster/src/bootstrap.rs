use std::fs;

use capsid_authority::Authority;
use capsid_cluster_registry as registry;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, present, try_lock_file};
use capsid_identity::{ControlTransport, Identity, private_read};
use capsid_membership::p2p;
use capsid_model::{NodeId, cluster::Endpoint, time::UnixMillis};

pub fn check_standalone(root: &StateRoot) -> Result<()> {
    if capsid_worker_journal::cluster_worker(root)?
        || present(&root.membership())?
        || present(&root.enrollment_pending())?
    {
        return Err(Error::conflict(
            "state is enrolled or enrolling as a cluster worker; standalone daemon startup is forbidden",
        ));
    }
    Ok(())
}

pub(crate) fn initialize(
    root: &StateRoot,
    authority: &Authority,
    node: NodeId,
    endpoint: Endpoint,
    control_transport: ControlTransport,
) -> Result<Identity> {
    if control_transport == ControlTransport::Libp2p && !p2p::configured(root)? {
        return Err(Error::invalid("libp2p control requires a peer profile"));
    }

    let directory = root.cluster();
    files::private_directory(&directory)?;
    let _lock = try_lock_file(&root.cluster().bootstrap_lock())?.ok_or_else(|| {
        Error::busy("cluster bootstrap is already in progress; retry its original endpoint")
    })?;
    let committed = root.cluster().identity();
    let pending = root.cluster().bootstrap();
    if present(&committed)? {
        let identity = Identity::load(root)?;
        if !same_identity(&identity, node, &endpoint, control_transport) {
            return Err(Error::conflict(
                "cluster already belongs to a different node, endpoint, or control transport",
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
                "cluster registry exists without its retained signing identity",
            ));
        }

        let mut identity = capsid_identity::bootstrap(node, endpoint, UnixMillis::now())?;
        identity.info.control_transport = control_transport;
        if p2p::configured(root)? {
            identity.info.libp2p = Some(capsid_p2p::Identity::load(&root.peer())?.peer_id());
        }

        capsid_host::atomic_json(&pending, &identity)?;
        identity
    };
    identity.info.validate()?;
    if !same_identity(&identity, node, &endpoint, control_transport) {
        return Err(Error::conflict(
            "resume bootstrap with its original node, endpoint, and control transport",
        ));
    }

    registry::Registry::initialize(authority, &identity)?;
    capsid_host::atomic_json(&committed, &identity)?;
    fs::remove_file(pending)?;
    capsid_host::sync_directory(directory)?;
    Ok(identity)
}

// Whether a retained identity is the one this bootstrap asks for.
fn same_identity(
    identity: &Identity,
    node: NodeId,
    endpoint: &Endpoint,
    control_transport: ControlTransport,
) -> bool {
    identity.node == node
        && identity.endpoint == *endpoint
        && identity.info.control_transport == control_transport
}
