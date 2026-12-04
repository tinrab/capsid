mod activation;

use std::{path::Path, time::Duration};

pub(crate) use activation::check_start as check_activation;
pub use activation::{Activation, activate, configure_profile};
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{ControlTransport, MemberInfo, PeerDigest, private_read};
use capsid_model::{
    ClusterId, NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
    versions,
};
use capsid_p2p::{Identity as PeerIdentity, PeerId};
use capsid_protocol::reason;
use capsid_store::node::NodeAddress;
use serde::{Deserialize, Serialize};

use capsid_identity::Connectivity;
use super::{
    membership,
    p2p::{self, Network},
    present,
    proxy::relay,
};
use crate::cluster::transport::{self, Route};
use capsid_error::{Error, Result};

pub(crate) const CONTROL_PROTOCOL: &str = "capsid-control-v1";

pub(crate) const BULK_PROTOCOL: &str = "capsid-bulk-v1";

pub(crate) const DATA_PROTOCOL: &str = "capsid-data-v1";

const INSPECT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Serialize)]
pub struct Inspection {
    pub(crate) node: NodeId,

    pub(crate) role: Role,

    pub(crate) cluster: ClusterId,

    pub(crate) control_transport: ControlTransport,

    pub(crate) control_destination: NodeAddress,

    pub(crate) controllers: Vec<Endpoint>,

    pub(crate) controller_peer: Option<PeerId>,

    pub(crate) local_peer: Option<PeerId>,

    pub(crate) data_connectivity: DataConnectivity,

    pub(crate) binding: Option<Binding>,

    pub(crate) binding_state: BindingState,

    pub(crate) authority_source: AuthoritySource,

    pub(crate) runtime: Option<RuntimeInspection>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum DataConnectivity {
    Worker(Connectivity),

    Relay(relay::RelayConnectivity),

    ServiceProxy {
        kind: ServiceProxy,

        selection: RouteSelection,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ServiceProxy {
    ServiceProxy,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RouteSelection {
    ControllerAuthorizedRoutes,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AuthoritySource {
    LocalSnapshot,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BindingState {
    Missing,

    Revoked,

    Expired,

    Stale,

    RetainedUnverified,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum RuntimeInspection {
    Available(Box<capsid_p2p::Inspection>),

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

pub async fn inspect(root: &Path, role: Role) -> Result<Inspection> {
    let member = membership::load_membership(root, role)?;
    let data_connectivity = match role {
        Role::Worker => DataConnectivity::Worker(Connectivity::load(root)?),
        Role::Proxy => {
            match private_read(&root.join("relay-definition.json")).ignore_not_found()? {
                Some(connectivity) => DataConnectivity::Relay(connectivity),
                None => DataConnectivity::ServiceProxy {
                    kind: ServiceProxy::ServiceProxy,
                    selection: RouteSelection::ControllerAuthorizedRoutes,
                },
            }
        }
        Role::Controller => {
            return Err(Error::invalid(
                "controllers do not use worker credential flows",
            ));
        }
    };
    let binding: Option<Binding> =
        private_read(&root.join("peer-binding.json")).ignore_not_found()?;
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
        Some(PeerIdentity::load(&root.peer_directory())?.peer_id())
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
        control_destination: transport::control_destination(
            &member.cluster,
            member.cluster.primary()?,
        )?,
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

async fn inspect_runtime(root: &Path, peer: PeerId, cluster: ClusterId) -> RuntimeInspection {
    let query = async {
        let mut socket =
            capsid_p2p::connect_control(&root.peer_directory(), &capsid_p2p::LocalRequest::Inspect)
                .await?;
        capsid_p2p::receive_local::<capsid_p2p::LocalReply>(&mut socket).await
    };
    match tokio::time::timeout(INSPECT_TIMEOUT, query).await {
        Ok(Ok(capsid_p2p::LocalReply::Inspected(inspection))) => {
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

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceRequest {
    pub expected: PeerId,

    pub binding: BindRequest,
}

pub async fn bind(root: &Path, role: Role) -> Result<Binding> {
    let _lock = membership::lock(root)?;
    let member = membership::load_membership(root, role)?;
    let network = Network::client(root, &member.cluster).await?;
    let result = bind_locked(root, role).await;
    Network::finish(network, result).await
}

pub(crate) async fn bind_locked(root: &Path, role: Role) -> Result<Binding> {
    let member = membership::load_membership(root, role)?;
    bind_membership(root, role, &member).await
}

pub(crate) async fn bind_membership(
    root: &Path,
    role: Role,
    member: &capsid_identity::Membership,
) -> Result<Binding> {
    let identity = PeerIdentity::load(&root.peer_directory())?;
    let path = root.join("peer-binding.pending.json");
    let retained = root.join("peer-binding.request.json");
    let pending: Option<BindRequest> = if present(&path)? {
        Some(private_read(&path)?)
    } else if present(&retained)? {
        Some(private_read(&retained)?)
    } else {
        None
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
    let binding: Binding = transport::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::PeerBinding(membership::node_role(role)?),
        &request,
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

    capsid_host::atomic_json(&root.join("peer-binding.json"), &binding)?;
    capsid_host::atomic_json(&retained, &request)?;
    if present(&path)? {
        membership::remove_synced(&path)?;
    }
    Ok(binding)
}

pub fn replacement_proof(
    root: &Path,
    identity_directory: &Path,
    role: Role,
) -> Result<BindRequest> {
    let member = membership::load_membership(root, role)?;
    BindRequest::sign(
        &PeerIdentity::load(identity_directory)?,
        &member.certificate.member,
        RequestId::new(),
    )
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BindRequest {
    pub(crate) version: u32,

    pub(crate) cluster: ClusterId,

    pub(crate) node: NodeId,

    pub(crate) role: Role,

    pub(crate) peer: PeerId,

    pub(crate) request_id: RequestId,

    pub(crate) certificate_sha256: PeerDigest,

    #[serde(with = "capsid_protocol::encoding")]
    pub(crate) public_key: Vec<u8>,

    #[serde(with = "capsid_protocol::encoding")]
    pub(crate) signature: Vec<u8>,
}

impl BindRequest {
    pub(crate) fn sign(
        identity: &PeerIdentity,
        member: &MemberInfo,
        request_id: RequestId,
    ) -> Result<Self> {
        let mut request = Self {
            version: versions::STATE_RECORD,
            cluster: member.cluster,
            node: member.node,
            role: member.role,
            peer: identity.peer_id(),
            request_id,
            certificate_sha256: member.certificate_sha256.clone(),
            public_key: identity.public_key(),
            signature: Vec::new(),
        };
        request.signature = identity.sign(&request.signing_bytes()?)?;
        Ok(request)
    }

    fn signing_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = b"capsid-management-peer-binding-v1\0".to_vec();
        bytes.extend(serde_json::to_vec(&(
            self.version,
            self.cluster,
            self.node,
            self.role,
            self.peer,
            self.request_id,
            &self.certificate_sha256,
        ))?);
        Ok(bytes)
    }

    pub(crate) fn verify(&self, member: &MemberInfo) -> Result<()> {
        if self.version != versions::STATE_RECORD
            || self.cluster != member.cluster
            || self.node != member.node
            || self.role != member.role
            || self.certificate_sha256 != member.certificate_sha256
        {
            return Err(Error::denied(
                "peer binding differs from the authenticated enrollment identity",
            ));
        }
        Ok(PeerIdentity::verify(
            self.peer,
            &self.public_key,
            &self.signing_bytes()?,
            &self.signature,
        )?)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub(crate) version: u32,

    pub(crate) cluster: ClusterId,

    pub(crate) node: NodeId,

    pub(crate) role: Role,

    pub(crate) peer: PeerId,

    pub(crate) certificate_sha256: PeerDigest,

    pub(crate) expires_at: UnixMillis,

    pub(crate) generation: u64,

    pub(crate) revoked: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Check {
    pub(crate) version: u32,
    pub(crate) peer: PeerId,
}

pub(crate) async fn current_binding(
    root: &Path,
    member: &capsid_identity::Membership,
    peer: PeerId,
) -> Result<Binding> {
    let binding: Binding = transport::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::PeerAuthority(membership::node_role(member.certificate.member.role)?),
        &Check {
            version: versions::STATE_RECORD,
            peer,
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

pub(crate) async fn local_binding(root: &Path, member: &capsid_identity::Membership) -> Result<Binding> {
    let own = PeerIdentity::load(&p2p::local_directory(root))?.peer_id();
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

#[cfg(test)]
mod tests;
