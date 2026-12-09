mod activation;

use std::{path::Path, time::Duration};

pub(crate) use activation::check_activation;
pub use activation::{Activation, activate, configure_profile};
use capsid_cluster_protocol::{
    AsNode, BindRequest, Binding, Check, RelayConnectivity, control_destination, node_role,
};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, remove_synced};
use capsid_identity::{Connectivity, ControlTransport, Membership, private_read};
use capsid_model::{
    ClusterId, NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
    versions,
};
use capsid_p2p::{
    Identity as PeerIdentity, Inspection as RuntimeStatus, LocalReply, LocalRequest, PeerId,
};
use capsid_placement::node::NodeAddress;
use capsid_protocol::reason;
use serde::Serialize;
use tokio::time;

use crate::{
    load_membership, lock,
    p2p::{self, Network},
};

const INSPECT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Serialize)]
pub struct Inspection {
    pub node: NodeId,

    pub role: Role,

    pub cluster: ClusterId,

    pub control_transport: ControlTransport,

    pub control_destination: NodeAddress,

    pub controllers: Vec<Endpoint>,

    pub controller_peer: Option<PeerId>,

    pub local_peer: Option<PeerId>,

    pub data_connectivity: DataConnectivity,

    pub binding: Option<Binding>,

    pub binding_state: BindingState,

    pub authority_source: AuthoritySource,

    pub runtime: Option<RuntimeInspection>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum DataConnectivity {
    Worker(Connectivity),

    Relay(RelayConnectivity),

    ServiceProxy {
        kind: ServiceProxy,

        selection: RouteSelection,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceProxy {
    ServiceProxy,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteSelection {
    ControllerAuthorizedRoutes,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthoritySource {
    LocalSnapshot,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingState {
    Missing,

    Revoked,

    Expired,

    Stale,

    RetainedUnverified,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum RuntimeInspection {
    Available(Box<RuntimeStatus>),

    Unavailable { available: bool, reason: String },
}

impl RuntimeInspection {
    fn unavailable(reason: impl Into<String>) -> Self {
        Self::Unavailable {
            available: false,
            reason: reason.into(),
        }
    }
}

pub async fn inspect(root: &StateRoot, role: Role) -> Result<Inspection> {
    let member = load_membership(root, node_role(role)?)?;
    let data_connectivity = match role {
        Role::Worker => DataConnectivity::Worker(Connectivity::load(root)?),
        _ => match private_read(&root.relay_definition()).ignore_not_found()? {
            Some(connectivity) => DataConnectivity::Relay(connectivity),
            None => DataConnectivity::ServiceProxy {
                kind: ServiceProxy::ServiceProxy,
                selection: RouteSelection::ControllerAuthorizedRoutes,
            },
        },
    };
    let binding: Option<Binding> = private_read(&root.peer_binding()).ignore_not_found()?;
    if binding.as_ref().is_some_and(|binding| {
        binding.version != versions::STATE_RECORD
            || binding.cluster != member.cluster.id
            || binding.node != member.certificate.member.node
            || binding.role != role
    }) {
        return Err(Error::conflict(
            "retained peer binding belongs to another enrolled identity",
        ));
    }

    let local_peer = if member.cluster.libp2p.is_some() {
        Some(PeerIdentity::load(&root.peer())?.peer_id())
    } else {
        None
    };
    let binding_state = match &binding {
        None => BindingState::Missing,
        Some(binding) if binding.revoked => BindingState::Revoked,
        Some(binding) if binding.expires_at <= UnixMillis::now() => BindingState::Expired,
        Some(binding)
            if Some(binding.peer) != local_peer
                || binding.certificate_sha256 != member.certificate.member.certificate_sha256 =>
        {
            BindingState::Stale
        }
        Some(_) => BindingState::RetainedUnverified,
    };
    let runtime = match local_peer {
        Some(peer) => Some(inspect_runtime(root, peer, member.cluster.id).await),
        None => None,
    };
    Ok(Inspection {
        node: member.certificate.member.node,
        role,
        cluster: member.cluster.id,
        control_transport: member.cluster.control_transport,
        control_destination: control_destination(&member.cluster, member.cluster.primary()?)?,
        controllers: member.cluster.controllers.clone(),
        controller_peer: member.cluster.libp2p,
        local_peer,
        data_connectivity,
        binding,
        binding_state,
        authority_source: AuthoritySource::LocalSnapshot,
        runtime,
    })
}

async fn inspect_runtime(root: &StateRoot, peer: PeerId, cluster: ClusterId) -> RuntimeInspection {
    let query = async {
        let mut socket = capsid_p2p::connect_control(&root.peer(), &LocalRequest::Inspect).await?;
        capsid_p2p::receive_local::<LocalReply>(&mut socket).await
    };
    match time::timeout(INSPECT_TIMEOUT, query).await {
        Ok(Ok(LocalReply::Inspected(inspection))) => {
            if p2p::runtime_belongs_to(&inspection.status, peer, cluster) {
                RuntimeInspection::Available(inspection)
            } else {
                RuntimeInspection::unavailable(
                    "runtime identity or management domain differs from enrollment",
                )
            }
        }
        Ok(Ok(_)) => RuntimeInspection::unavailable("runtime rejected inspection"),
        Ok(Err(error)) => RuntimeInspection::unavailable(reason::of(&error)),
        Err(_) => RuntimeInspection::unavailable("runtime inspection timed out"),
    }
}

pub async fn bind(root: &StateRoot, role: Role) -> Result<Binding> {
    let _lock = lock(root)?;
    let member = load_membership(root, role)?;
    let network = Network::client(root, &member.cluster).await?;
    let result = bind_locked(root, role).await;
    Network::finish(network, result).await
}

pub async fn bind_locked(root: &StateRoot, role: Role) -> Result<Binding> {
    let member = load_membership(root, role)?;
    bind_membership(root, role, &member).await
}

pub async fn bind_membership(root: &StateRoot, role: Role, member: &Membership) -> Result<Binding> {
    let identity = PeerIdentity::load(&root.peer())?;
    let path = root.peer_binding_pending();
    let retained = root.peer_binding_request();
    let pending = match private_read::<BindRequest>(&path).ignore_not_found()? {
        Some(pending) => Some(pending),
        None => private_read::<BindRequest>(&retained).ignore_not_found()?,
    };
    let request = match pending {
        Some(request)
            if request.peer == identity.peer_id()
                && request.certificate_sha256 == member.certificate.member.certificate_sha256 =>
        {
            request
        }
        _ => {
            let request =
                BindRequest::sign(&identity, &member.certificate.member, RequestId::new())?;
            capsid_host::atomic_json(&path, &request)?;
            request
        }
    };
    let binding: Binding = capsid_cluster_protocol::call(
        root,
        &member.cluster,
        Some(member.credentials()),
        &AsNode {
            role: node_role(role)?,
            request: &request,
        },
    )
    .await?;
    if binding.version != versions::STATE_RECORD
        || binding.cluster != request.cluster
        || binding.node != request.node
        || binding.peer != request.peer
        || binding.role != role
        || binding.revoked
        || binding.certificate_sha256 != request.certificate_sha256
        || binding.expires_at != member.certificate.member.expires_at
        || binding.expires_at <= UnixMillis::now()
    {
        return Err(Error::denied(
            "controller peer binding reply changed the accepted identity",
        ));
    }

    capsid_host::atomic_json(&root.peer_binding(), &binding)?;
    capsid_host::atomic_json(&retained, &request)?;
    remove_synced(&path).ignore_not_found()?;
    Ok(binding)
}

pub fn replacement_proof(
    root: &StateRoot,
    identity_directory: &Path,
    role: Role,
) -> Result<BindRequest> {
    let member = load_membership(root, role)?;
    BindRequest::sign(
        &PeerIdentity::load(identity_directory)?,
        &member.certificate.member,
        RequestId::new(),
    )
}

pub(crate) async fn current_binding(
    root: &StateRoot,
    member: &Membership,
    peer: PeerId,
) -> Result<Binding> {
    let binding: Binding = capsid_cluster_protocol::call(
        root,
        &member.cluster,
        Some(member.credentials()),
        &AsNode {
            role: node_role(member.certificate.member.role)?,
            request: &Check {
                version: versions::STATE_RECORD,
                peer,
            },
        },
    )
    .await?;
    if binding.version != versions::STATE_RECORD
        || binding.cluster != member.cluster.id
        || binding.peer != peer
        || binding.revoked
        || binding.expires_at <= UnixMillis::now()
    {
        return Err(Error::denied("invalid node peer authority reply"));
    }
    Ok(binding)
}

pub(crate) async fn local_binding(root: &StateRoot, member: &Membership) -> Result<Binding> {
    let own = PeerIdentity::load(&root.peer())?.peer_id();
    let binding = current_binding(root, member, own).await?;
    let expected = &member.certificate.member;
    if binding.node != expected.node
        || binding.role != expected.role
        || binding.certificate_sha256 != expected.certificate_sha256
        || binding.expires_at != expected.expires_at
    {
        return Err(Error::denied(
            "local peer binding differs from the enrolled node",
        ));
    }
    Ok(binding)
}
