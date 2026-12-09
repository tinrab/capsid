pub mod artifacts;
mod connections;
pub mod keyring;

use std::{net::SocketAddr, path::Path, sync::Arc};

use capsid_authority::{Authority, ReplicatedConnection, prepare_join};
use capsid_cluster_protocol::Route;
use capsid_cluster_registry::Registry;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, present};
use capsid_identity::{ControlTransport, Identity, Info, private_read};
use capsid_model::{
    NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;
pub use connections::{ControllerConnections, RaftPeers};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinRequest {
    token: String,
    node: NodeId,
    address: SocketAddr,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    api: Option<SocketAddr>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinReply {
    member: u64,
    epoch: String,
    identity: Identity,
}

fn controller_address(address: &str) -> Result<SocketAddr> {
    address
        .parse()
        .map_err(|_| Error::busy("controller address is unset"))
}

fn peer_info(identity: &Identity, address: SocketAddr) -> Result<Info> {
    let mut info = identity.info.clone();
    info.controllers = vec![Endpoint::try_from(address)?];
    info.control_transport = ControlTransport::Tcp;
    Ok(info)
}

pub fn authorize(identity: &Identity, der: &[u8]) -> Result<NodeId> {
    capsid_identity::member_node(identity.info.id, Role::Controller, der)
        .map_err(|_| Error::denied("not a controller of this cluster"))
}

pub fn check_removed(authority: &Authority, identity: &Arc<Identity>, node: NodeId) -> Result<()> {
    // A joining controller serves the leader's raft requests before its
    // registry replicates; nothing can have removed it yet.
    let Some(registry) = Registry::open_existing(authority, Arc::clone(identity))? else {
        return Ok(());
    };
    if registry.controller_revoked(node)? {
        return Err(Error::denied("controller was removed from the group"));
    }
    Ok(())
}

pub fn remove(root: &StateRoot, store: &ControllerStore, member: u64) -> Result<()> {
    store.remove_controller(member)?;
    Registry::load(root, store)?.remove_controller(member)
}

pub fn join(
    authority: &Authority,
    identity: &Arc<Identity>,
    request: &JoinRequest,
) -> Result<JoinReply> {
    Endpoint::try_from(request.address)?;
    let controller = ReplicatedConnection::open_registry(authority)?;
    if !controller.leader() {
        return Err(Error::not_leader(None));
    }

    // Controllers reach each other over TCP, which libp2p control disables.
    if identity.info.control_transport != ControlTransport::Tcp {
        return Err(Error::unsupported(
            "controllers can join only a cluster that uses the TCP control transport",
        ));
    }

    // Another leader could not reach instances on this controller's host.
    if ControllerStore::open(authority)?.has_local_instances()? {
        return Err(Error::invalid(
            "remove local instances before adding a controller; run them on enrolled workers",
        ));
    }

    let mut registry = Registry::open(authority, Arc::clone(identity))?;
    let member = registry.join_controller(
        &request.token,
        request.node,
        request.address,
        request.api,
        UnixMillis::now(),
    )?;
    registry
        .connection
        .add_learner(member, &request.address.to_string())?;
    let mut joined = Identity::clone(identity);
    joined.node = request.node;
    joined.endpoint = Endpoint::try_from(request.address)?;
    Ok(JoinReply {
        member,
        epoch: registry.connection.epoch().to_string(),
        identity: joined,
    })
}

pub async fn join_controller(
    root: &StateRoot,
    enrollment_file: &Path,
    address: SocketAddr,
    api: Option<SocketAddr>,
) -> Result<u64> {
    let grant: capsid_cluster_protocol::Grant = private_read(enrollment_file)?;
    grant.cluster.validate()?;
    files::private_directory(root)?;
    let node = WorkerJournal::open(&root.worker_db()).and_then(|journal| journal.node_id())?;
    join_cluster(root, &grant, node, address, api).await
}

async fn join_cluster(
    root: &StateRoot,
    grant: &capsid_cluster_protocol::Grant,
    node: NodeId,
    address: SocketAddr,
    api: Option<SocketAddr>,
) -> Result<u64> {
    if grant.role != Role::Controller {
        return Err(Error::invalid("joining requires a controller credential"));
    }

    if present(&root.cluster().identity())? {
        return Err(Error::conflict("this node already belongs to a cluster"));
    }

    let bytes = capsid_cluster_protocol::request_bytes(
        root,
        &grant.cluster,
        None,
        Route::JoinController,
        &JoinRequest {
            token: grant.token.clone(),
            node,
            address,
            api,
        },
    )
    .await?;
    let reply: JoinReply = serde_json::from_slice(&bytes)?;
    if reply.identity.info.id != grant.cluster.id
        || reply.identity.info.ca_certificate != grant.cluster.ca_certificate
    {
        return Err(Error::conflict("join reply belongs to another cluster"));
    }

    files::private_directory(&root.cluster())?;
    prepare_join(&root.controller_db(), reply.member, &reply.epoch.parse()?)?;
    capsid_host::atomic_json(&root.cluster().identity(), &reply.identity)?;
    Ok(reply.member)
}

#[cfg(test)]
mod tests;
