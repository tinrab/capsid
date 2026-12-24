pub(crate) mod artifacts;
mod connections;
pub(crate) mod keyring;

use std::{net::SocketAddr, sync::Arc};

use capsid_authority::{Authority, ReplicatedConnection, prepare_join};
use capsid_cluster_protocol::{Call, Grant, Route};
use capsid_cluster_registry::Registry;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, present};
use capsid_identity::{ControlTransport, Identity, Info};
use capsid_model::{
    AuthorityEpoch, NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;
pub(crate) use connections::controller_credentials;
pub use connections::{ControllerConnections, RaftPeers};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinRequest {
    token: String,

    node: NodeId,

    address: SocketAddr,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    api: Option<SocketAddr>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinReply {
    member: u64,

    epoch: AuthorityEpoch,

    identity: Identity,
}

impl Call for JoinRequest {
    type Reply = JoinReply;

    fn route(&self) -> Route {
        Route::JoinController
    }
}

fn controller_address(address: &str) -> Result<SocketAddr> {
    if address.is_empty() {
        return Err(Error::busy("controller address is unset"));
    }
    address.parse().map_err(|error| {
        Error::corrupt(format!("invalid controller address {address:?}")).with_source(error)
    })
}

fn peer_info(identity: &Identity, address: SocketAddr) -> Result<Info> {
    let mut info = identity.info.clone();
    info.controllers = vec![Endpoint::try_from(address)?];
    info.control_transport = ControlTransport::Tcp;
    Ok(info)
}

pub(crate) fn authorize(identity: &Identity, der: &[u8]) -> Result<NodeId> {
    capsid_identity::member_node(identity.info.id, Role::Controller, der)
        .map_err(|error| Error::denied("not a controller of this cluster").with_source(error))
}

pub(crate) fn check_removed(
    authority: &Authority,
    identity: &Arc<Identity>,
    node: NodeId,
) -> Result<()> {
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

pub fn remove_controller(root: &StateRoot, store: &ControllerStore, member: u64) -> Result<()> {
    store.remove_controller(member)?;
    Registry::load(root, store)?.remove_controller(member, UnixMillis::now())
}

pub(crate) fn join(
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
    joined.endpoint = Some(Endpoint::try_from(request.address)?);
    Ok(JoinReply {
        member,
        epoch: registry.connection.epoch(),
        identity: joined,
    })
}

pub async fn join_controller(
    root: &StateRoot,
    grant: &Grant,
    address: SocketAddr,
    api: Option<SocketAddr>,
) -> Result<u64> {
    grant.cluster.validate()?;
    files::private_directory(root)?;
    let node = WorkerJournal::open(&root.worker_db()).and_then(|journal| journal.node_id())?;
    join_cluster(root, grant, node, address, api).await
}

async fn join_cluster(
    root: &StateRoot,
    grant: &Grant,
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

    let reply = capsid_cluster_protocol::call(
        root,
        &grant.cluster,
        None,
        &JoinRequest {
            token: grant.token.clone(),
            node,
            address,
            api,
        },
    )
    .await?;
    if reply.identity.info.id != grant.cluster.id
        || reply.identity.info.ca_certificate != grant.cluster.ca_certificate
    {
        return Err(Error::conflict("join reply belongs to another cluster"));
    }

    files::private_directory(&root.cluster())?;
    prepare_join(&root.controller_db(), reply.member, reply.epoch)?;
    capsid_host::atomic_json(&root.cluster().identity(), &reply.identity)?;
    Ok(reply.member)
}

#[cfg(test)]
mod tests;
