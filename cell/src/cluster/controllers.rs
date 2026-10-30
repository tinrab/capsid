//! Controller-to-controller Raft traffic and controller join, over the
//! cluster's mutual TLS.
//!
//! Every controller holds the cluster CA key, so it issues its own short-lived
//! controller certificate. A peer is authorized by that certificate's
//! controller identity and by the replicated registry, not by a stored
//! certificate.

use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Mutex,
};

use axum::http::Method;
use cell_raft::{Request, Response};
use rcgen::KeyPair;
use serde::{Deserialize, Serialize};
use x509_parser::extensions::GeneralName;

use super::{
    ControlTransport, Endpoint, Identity, Role, now, pki, private_read, registry::Registry,
    transport,
};
use crate::{
    domain::NodeId,
    host,
    store::{
        ControllerStore, NOT_LEADER, Replicated, WorkerJournal, has_local_instances, prepare_join,
    },
    supervisor,
};

pub(super) mod artifacts;
mod connections;
#[cfg(test)]
mod tests;

/// Raft requests between controllers.
pub(super) const RAFT_PATH: &str = "/controller/v1/raft";
/// Unauthenticated join exchange, authorized by a single-use controller token.
pub(super) const JOIN_PATH: &str = "/cluster/v1/join-controller";
/// Raft requests carry log entries and snapshot chunks.
pub(super) const BODY_LIMIT: usize = 64 * 1024 * 1024;

/// A controller asks to join the group.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JoinRequest {
    token: String,
    node: NodeId,
    address: SocketAddr,
}

/// The leader's answer: the joiner's member identity, the group's history,
/// and the cluster identity including its CA key.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JoinReply {
    member: u64,
    epoch: String,
    identity: Identity,
}

type Credentials = (i64, String, String);
static CREDENTIALS: Mutex<BTreeMap<PathBuf, Credentials>> = Mutex::new(BTreeMap::new());

/// This controller's client certificate and key, renewed before expiry.
fn credentials(root: &Path, identity: &Identity) -> io::Result<(String, String)> {
    let current = now()?;
    let mut cache = CREDENTIALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((expires, certificate, key)) = cache.get(root)
        && *expires > current + 60
    {
        return Ok((certificate.clone(), key.clone()));
    }
    let key = KeyPair::generate().map_err(io::Error::other)?;
    let certificate = pki::sign(
        identity,
        identity.node,
        Role::Controller,
        &pki::csr(&key)?,
        current,
    )?;
    let value = (
        certificate.member.expires_at,
        certificate.certificate,
        key.serialize_pem(),
    );
    cache.insert(root.to_owned(), value.clone());
    Ok((value.1, value.2))
}

/// Trust information for one specific peer, with no other controllers to
/// fall back to.
fn peer_info(identity: &Identity, address: SocketAddr) -> io::Result<super::Info> {
    let mut info = identity.info.clone();
    info.controllers = vec![Endpoint::try_from(address)?];
    info.control_transport = ControlTransport::Tcp;
    Ok(info)
}

/// Send one Raft request to the controller at `address`.
pub(crate) async fn raft(root: &Path, address: &str, request: Request) -> io::Result<Response> {
    let address: SocketAddr = address
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "controller address is unset"))?;
    let identity: Identity = private_read(&root.join("cluster/identity.json"))?;
    let bytes = connections::request(root, &identity, address, RAFT_PATH, &request).await?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

/// The controller node named by a peer's certificate. TLS has already
/// verified the chain to the cluster CA. Only controllers hold the CA key, so a
/// CA-signed controller identity is controller authority; a registry check
/// would add nothing, and a joining controller has no registry yet.
pub(super) fn authorize(identity: &Identity, der: &[u8]) -> io::Result<NodeId> {
    let denied = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "not a controller of this cluster",
        )
    };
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

/// Refuse a controller that was removed from the group. It still holds the
/// CA key, so this stops reuse of its identity, not a deliberate forgery.
/// A joining controller has no registry yet, and refuses no one.
pub(super) fn check_removed(root: &Path, identity: &Identity, node: NodeId) -> io::Result<()> {
    let Ok(registry) = Registry::open(&root.join("cluster"), identity) else {
        return Ok(());
    };
    if registry.controller_revoked(node)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "controller was removed from the group",
        ));
    }
    Ok(())
}

/// Remove controller `member` from the group, then forget it in the registry.
/// Leader only; repeating it after an interruption completes the removal.
pub(crate) fn remove(root: &Path, store: &ControllerStore, member: u64) -> io::Result<()> {
    store.remove_controller(member).map_err(io::Error::other)?;
    let identity: Identity = private_read(&root.join("cluster/identity.json"))?;
    Registry::open(&root.join("cluster"), &identity)?.remove_controller(member)
}

/// Serve one Raft request from an authorized controller.
pub(super) async fn serve(root: &Path, body: &[u8]) -> io::Result<Vec<u8>> {
    let request: Request = serde_json::from_slice(body)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid raft request"))?;
    let response = crate::store::serve_raft(&root.join("controller.db"), request).await?;
    serde_json::to_vec(&response).map_err(io::Error::other)
}

/// Register a joining controller and add it as a learner. Leader only.
pub(super) fn join(root: &Path, identity: &Identity, body: &[u8]) -> io::Result<Vec<u8>> {
    let request: JoinRequest = serde_json::from_slice(body)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid join request"))?;
    Endpoint::try_from(request.address)?;
    let controller =
        Replicated::open_registry(&root.join("controller.db")).map_err(io::Error::other)?;
    if !controller.leader() {
        return Err(io::Error::new(io::ErrorKind::WouldBlock, NOT_LEADER));
    }
    // Controllers reach each other over TCP, which libp2p control disables.
    if identity.info.control_transport != ControlTransport::Tcp {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "controllers can join only a cluster that uses the TCP control transport",
        ));
    }
    // Another leader could not reach instances on this controller's host.
    let state =
        Replicated::open_controller(&root.join("controller.db")).map_err(io::Error::other)?;
    if has_local_instances(&state).map_err(io::Error::other)? {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "remove local instances before adding a controller; run them on enrolled workers",
        ));
    }
    let mut registry = Registry::open(&root.join("cluster"), identity)?;
    let member = registry.join_controller(&request.token, request.node, request.address, now()?)?;
    registry
        .connection
        .add_learner(member, &request.address.to_string())
        .map_err(io::Error::other)?;
    let mut joined = identity.clone();
    joined.node = request.node;
    joined.endpoint = Endpoint::try_from(request.address)?;
    serde_json::to_vec(&JoinReply {
        member,
        epoch: registry
            .connection
            .epoch()
            .map_err(io::Error::other)?
            .to_string(),
        identity: joined,
    })
    .map_err(io::Error::other)
}

/// Join an existing cluster as a new controller listening at `address`, using
/// a controller enrollment file. The state directory must hold no controller
/// state, and no daemon may run on it. Start the daemon afterwards; it receives
/// controller state from the leader. Returns the new member identity.
pub async fn join_controller(
    root: &Path,
    enrollment_file: &Path,
    address: SocketAddr,
) -> io::Result<u64> {
    let grant: super::Grant = private_read(enrollment_file)?;
    grant.cluster.validate()?;
    let node = WorkerJournal::open(&root.join("worker.db"))
        .and_then(|journal| journal.node_id())
        .map_err(io::Error::other)?;
    join_cluster(root, &grant, node, address).await
}

async fn join_cluster(
    root: &Path,
    grant: &super::Grant,
    node: NodeId,
    address: SocketAddr,
) -> io::Result<u64> {
    if grant.role != Role::Controller {
        return Err(io::Error::other("joining requires a controller credential"));
    }
    let directory = root.join("cluster");
    if super::present(&directory.join("identity.json"))? {
        return Err(io::Error::other("this node already belongs to a cluster"));
    }
    let bytes = transport::request_bytes(
        &grant.cluster,
        None,
        Method::POST,
        JOIN_PATH,
        &JoinRequest {
            token: grant.token.clone(),
            node,
            address,
        },
    )
    .await?;
    let reply: JoinReply = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    if reply.identity.info.id != grant.cluster.id
        || reply.identity.info.ca_certificate != grant.cluster.ca_certificate
    {
        return Err(io::Error::other("join reply belongs to another cluster"));
    }
    supervisor::private_directory(&directory)?;
    prepare_join(
        &root.join("controller.db"),
        reply.member,
        &reply.epoch.parse().map_err(io::Error::other)?,
    )
    .map_err(io::Error::other)?;
    host::atomic_json(&directory.join("identity.json"), &reply.identity)?;
    Ok(reply.member)
}
