pub(crate) mod artifacts;
mod connections;

use std::{net::SocketAddr, path::Path, sync::Arc};

use cell_host::StateLayout;
use cell_model::{
    NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use cell_raft::Request;
pub(crate) use connections::{ControllerConnections, RaftPeers};
use serde::{Deserialize, Serialize};
use x509_parser::extensions::GeneralName;

use super::{ControlTransport, Identity, present, private_read, registry::Registry, transport};
use crate::{
    cluster::transport::Route,
    error::{Error, Result},
    store::{
        ControllerStore, ReplicatedConnection, WorkerJournal, has_local_instances, prepare_join,
    },
};

pub(crate) const BODY_LIMIT: usize = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinRequest {
    token: String,
    node: NodeId,
    address: SocketAddr,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinReply {
    member: u64,
    epoch: String,
    identity: Identity,
}

fn controller_address(address: &str) -> Result<SocketAddr> {
    address
        .parse()
        .map_err(|_| Error::busy("controller address is unset"))
}

fn peer_info(identity: &Identity, address: SocketAddr) -> Result<super::Info> {
    let mut info = identity.info.clone();
    info.controllers = vec![Endpoint::try_from(address)?];
    info.control_transport = ControlTransport::Tcp;
    Ok(info)
}

pub(crate) fn authorize(identity: &Identity, der: &[u8]) -> Result<NodeId> {
    let denied = || Error::denied("not a controller of this cluster");
    let (_, certificate) = x509_parser::parse_x509_certificate(der).map_err(|_| denied())?;
    let names = certificate
        .subject_alternative_name()
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    let prefix = format!("spiffe://cell/{}/controller/", identity.info.id);
    names
        .value
        .general_names
        .iter()
        .find_map(|name| match name {
            GeneralName::URI(uri) => uri.strip_prefix(&prefix),
            _ => None,
        })
        .and_then(|node| node.parse::<NodeId>().ok())
        .ok_or_else(denied)
}

pub(crate) fn check_removed(root: &Path, identity: &Arc<Identity>, node: NodeId) -> Result<()> {
    let Ok(registry) = Registry::open(root, Arc::clone(identity)) else {
        return Ok(());
    };
    if registry.controller_revoked(node)? {
        return Err(Error::denied("controller was removed from the group"));
    }
    Ok(())
}

pub(crate) fn remove(root: &Path, store: &ControllerStore, member: u64) -> Result<()> {
    store.remove_controller(member)?;
    Registry::load(root)?.remove_controller(member)
}

pub(crate) async fn serve(root: &Path, body: &[u8]) -> Result<Vec<u8>> {
    let request: Request =
        serde_json::from_slice(body).map_err(|_| Error::invalid("invalid raft request"))?;
    let response = crate::store::serve_raft(&root.controller_db(), request).await?;
    Ok(serde_json::to_vec(&response)?)
}

pub(crate) fn join(root: &Path, identity: &Arc<Identity>, body: &[u8]) -> Result<Vec<u8>> {
    let request: JoinRequest =
        serde_json::from_slice(body).map_err(|_| Error::invalid("invalid join request"))?;
    Endpoint::try_from(request.address)?;
    let controller = ReplicatedConnection::open_registry(&root.controller_db())?;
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
    let state = ReplicatedConnection::open_controller(&root.controller_db())?;
    if has_local_instances(&state)? {
        return Err(Error::invalid(
            "remove local instances before adding a controller; run them on enrolled workers",
        ));
    }

    let mut registry = Registry::open(root, Arc::clone(identity))?;
    let member = registry.join_controller(
        &request.token,
        request.node,
        request.address,
        UnixMillis::now(),
    )?;
    registry
        .connection
        .add_learner(member, &request.address.to_string())?;
    let mut joined = Identity::clone(identity);
    joined.node = request.node;
    joined.endpoint = Endpoint::try_from(request.address)?;
    Ok(serde_json::to_vec(&JoinReply {
        member,
        epoch: registry.connection.epoch()?.to_string(),
        identity: joined,
    })?)
}

pub async fn join_controller(
    root: &Path,
    enrollment_file: &Path,
    address: SocketAddr,
) -> Result<u64> {
    let grant: super::Grant = private_read(enrollment_file)?;
    grant.cluster.validate()?;
    let node = WorkerJournal::open(&root.worker_db()).and_then(|journal| journal.node_id())?;
    join_cluster(root, &grant, node, address).await
}

async fn join_cluster(
    root: &Path,
    grant: &super::Grant,
    node: NodeId,
    address: SocketAddr,
) -> Result<u64> {
    if grant.role != Role::Controller {
        return Err(Error::invalid("joining requires a controller credential"));
    }

    if present(&root.cluster_identity())? {
        return Err(Error::conflict("this node already belongs to a cluster"));
    }

    let bytes = transport::request_bytes(
        &grant.cluster,
        None,
        Route::JoinController,
        &JoinRequest {
            token: grant.token.clone(),
            node,
            address,
        },
    )
    .await?;
    let reply: JoinReply = serde_json::from_slice(&bytes)?;
    if reply.identity.info.id != grant.cluster.id
        || reply.identity.info.ca_certificate != grant.cluster.ca_certificate
    {
        return Err(Error::conflict("join reply belongs to another cluster"));
    }

    cell_host::private_directory(&root.cluster_directory())?;
    prepare_join(&root.controller_db(), reply.member, &reply.epoch.parse()?)?;
    cell_host::atomic_json(&root.cluster_identity(), &reply.identity)?;
    Ok(reply.member)
}

#[cfg(test)]
mod tests;
