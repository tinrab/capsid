pub(crate) mod artifacts;
pub(crate) mod certificate;
mod connections;
pub(crate) mod keyring;
pub(crate) mod replacement;
pub(crate) mod revocation;
mod snapshot;
pub(crate) mod succession;

use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use capsid_authority::{Authority, Joining, ReplicatedConnection, prepare_join};
use capsid_cluster_protocol::{Call, Grant, Route};
use capsid_cluster_registry::Registry;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{
    ControlTransport, ControllerCertificates, ControllerCredentials, Identity, Info, SigningRequest,
};
use capsid_model::{
    NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;
pub use connections::{ControllerConnections, RaftPeers};
use serde::{Deserialize, Serialize};
pub use snapshot::SnapshotSource;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinRequest {
    token: String,

    node: NodeId,

    address: SocketAddr,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    api: Option<SocketAddr>,

    #[serde(with = "capsid_core::encoding")]
    csr: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinReply {
    joining: Joining,

    identity: Identity,

    certificates: ControllerCertificates,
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
    let ca = registry.certificate_authority()?;
    let now = UnixMillis::now();
    let member = registry.join_controller(
        &request.token,
        request.node,
        request.address,
        request.api,
        now,
    )?;
    // A voter's log counts toward the majority, and joining again would move it
    // aside.
    if registry.connection.votes(member) {
        return Err(Error::conflict(format!(
            "controller {member} already joined with this credential"
        )));
    }

    registry
        .connection
        .add_learner(member, &request.address.to_string())?;
    let mut joined = Identity::clone(identity);
    joined.node = request.node;
    joined.endpoint = Some(Endpoint::try_from(request.address)?);
    let certificates = ca.certify_controller(joined.node, joined.endpoint, &request.csr, now)?;
    Ok(JoinReply {
        joining: Joining {
            member,
            epoch: registry.connection.epoch(),
            era: authority.era(),
        },
        identity: joined,
        certificates,
    })
}

pub async fn join_controller(
    root: &StateRoot,
    grant: &Grant,
    address: SocketAddr,
    api: Option<SocketAddr>,
    replace: bool,
) -> Result<Joined> {
    grant.cluster.validate()?;
    let _lock = succession::lock(root)?;
    replacement::finish(root)?;
    let journal = WorkerJournal::open(&root.worker_db())?;
    succession::check_host(&journal, &grant.cluster)?;
    join_cluster(root, grant, journal.node_id()?, address, api, replace).await
}

#[derive(Debug, Serialize)]
pub struct Joined {
    pub member: u64,

    // Where the files of the controller that was here are.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replaced: Option<PathBuf>,
}

async fn join_cluster(
    root: &StateRoot,
    grant: &Grant,
    node: NodeId,
    address: SocketAddr,
    api: Option<SocketAddr>,
    replace: bool,
) -> Result<Joined> {
    if grant.role != Role::Controller {
        return Err(Error::invalid("joining requires a controller credential"));
    }

    succession::check_controller(root, replace)?;
    // The files of another cluster stay, whatever `replace` says.
    if let Some(identity) = Identity::load_if_present(root)?
        && identity.info.ca_certificate != grant.cluster.ca_certificate
    {
        return Err(succession::other_cluster(
            identity.info.id,
            grant.cluster.id,
        ));
    }

    let SigningRequest { csr, key } = SigningRequest::generate()?;
    let reply = capsid_cluster_protocol::call(
        root,
        &grant.cluster,
        None,
        &JoinRequest {
            token: grant.token.clone(),
            node,
            address,
            api,
            csr,
        },
    )
    .await?;
    if reply.identity.info.id != grant.cluster.id
        || reply.identity.info.ca_certificate != grant.cluster.ca_certificate
    {
        return Err(Error::conflict("join reply belongs to another cluster"));
    }

    let staging = replacement::stage(root)?;
    prepare_join(&staging.controller_db(), reply.joining)?;
    capsid_host::atomic_json(&staging.cluster().identity(), &reply.identity)?;
    let credentials = ControllerCredentials {
        certificates: reply.certificates,
        key,
    };
    credentials.save(&staging)?;
    Ok(Joined {
        member: reply.joining.member,
        replaced: replacement::commit(root, &staging)?,
    })
}

#[cfg(test)]
mod tests;
