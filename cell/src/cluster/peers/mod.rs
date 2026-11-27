mod activation;

use std::{path::Path, time::Duration};

pub(crate) use activation::check_start as check_activation;
pub use activation::{Activation, activate, configure_profile};
use cell_model::{ClusterId, NodeId, RequestId};
use cell_p2p::{Identity as PeerIdentity, PeerId};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use cell_model::cluster::{Endpoint, Role};

use super::{
    ControlTransport, MemberInfo, connectivity::Connectivity,
    digest, membership, now,
    p2p::{self, Network},
    present, private_read,
    proxy::relay,
    registry::{self, Registry},
};
use crate::{
    cluster::{PeerDigest, transport::Route},
    error::{Error, Result},
    host::{self, IgnoreNotFound},
    node::NodeAddress,
    reason, versions,
};

pub const CONTROL_PROTOCOL: &str = "cell-control-v1";

pub const BULK_PROTOCOL: &str = "cell-bulk-v1";

pub const DATA_PROTOCOL: &str = "cell-data-v1";

const INSPECT_TIMEOUT: Duration = Duration::from_secs(3);

const MAX_RECEIPTS_PER_NODE: u32 = 32;

const MAX_BINDINGS: u32 = 4096;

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

    Relay(relay::RelayConnectivity),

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
    Available(Box<cell_p2p::Inspection>),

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
    let member = membership::load_membership_as(root, role)?;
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
        Some(PeerIdentity::load(&root.join("peer"))?.peer_id())
    } else {
        None
    };
    let binding_state = match &binding {
        None => BindingState::Missing,
        Some(binding) if binding.revoked => BindingState::Revoked,
        Some(binding) if binding.expires_at <= now()? => BindingState::Expired,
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
        control_destination: member
            .cluster
            .control_destination(member.cluster.primary()?)?,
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
            cell_p2p::connect_control(&root.join("peer"), &cell_p2p::LocalRequest::Inspect).await?;
        cell_p2p::receive_local::<cell_p2p::LocalReply>(&mut socket).await
    };
    match tokio::time::timeout(INSPECT_TIMEOUT, query).await {
        Ok(Ok(cell_p2p::LocalReply::Inspected(inspection))) => {
            if p2p::runtime_belongs_to(&inspection.status, peer, cluster) {
                RuntimeInspection::Available(Box::new(inspection))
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
    let member = membership::load_membership_as(root, role)?;
    let network = Network::client(root, &member.cluster).await?;
    let result = bind_locked(root, role).await;
    Network::finish(network, result).await
}

pub(crate) async fn bind_locked(root: &Path, role: Role) -> Result<Binding> {
    let member = membership::load_membership_as(root, role)?;
    bind_membership(root, role, &member).await
}

pub(crate) async fn bind_membership(
    root: &Path,
    role: Role,
    member: &membership::Membership,
) -> Result<Binding> {
    let identity = PeerIdentity::load(&root.join("peer"))?;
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
            host::atomic_json(&path, &request)?;
            request
        }
    };
    let binding: Binding = super::transport::request(
        &member.cluster,
        Some(member.credentials()),
        Route::peer_binding(role)?,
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
        || binding.expires_at <= now()?
    {
        return Err(Error::denied(
            "controller peer binding reply changed the accepted identity",
        ));
    }

    host::atomic_json(&root.join("peer-binding.json"), &binding)?;
    host::atomic_json(&retained, &request)?;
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
    let member = membership::load_membership_as(root, role)?;
    BindRequest::sign(
        &PeerIdentity::load(identity_directory)?,
        &member.certificate.member,
        RequestId::new(),
    )
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BindRequest {
    pub version: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub peer: PeerId,

    pub request_id: RequestId,

    pub certificate_sha256: PeerDigest,

    #[serde(with = "cell_protocol::encoding")]
    pub public_key: Vec<u8>,

    #[serde(with = "cell_protocol::encoding")]
    pub signature: Vec<u8>,
}

impl BindRequest {
    pub fn sign(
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
        let mut bytes = b"cell-management-peer-binding-v1\0".to_vec();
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

    fn verify(&self, member: &MemberInfo) -> Result<()> {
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
    pub version: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub peer: PeerId,

    pub certificate_sha256: PeerDigest,

    pub expires_at: i64,

    pub generation: u64,

    pub revoked: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Check {
    pub version: u32,
    pub peer: PeerId,
}

pub(crate) async fn current_binding(
    member: &membership::Membership,
    peer: PeerId,
) -> Result<Binding> {
    let binding: Binding = super::transport::request(
        &member.cluster,
        Some(member.credentials()),
        Route::peer_authority(member.certificate.member.role)?,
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
        || binding.expires_at <= now()?
    {
        return Err(Error::denied("invalid node peer authority reply"));
    }
    Ok(binding)
}

pub(crate) async fn local_binding(root: &Path, member: &membership::Membership) -> Result<Binding> {
    let own = PeerIdentity::load(&p2p::local_directory(root))?.peer_id();
    let binding = current_binding(member, own).await?;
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

pub(crate) fn authorize(
    connection: &rusqlite::Connection,
    cluster: ClusterId,
    peer: PeerId,
    certificate: &PeerDigest,
    current: i64,
) -> Result<Binding> {
    let record: Option<String> = connection
        .query_row(
            "SELECT p.record FROM peer_bindings p JOIN nodes n ON n.id=p.node JOIN
            certificates c ON c.node=p.node WHERE p.peer=?1 AND c.hash=?2 AND
            c.expires>?3 AND n.revoked=0",
            params![peer.to_string(), certificate, current],
            |row| row.get(0),
        )
        .optional()?;
    let binding: Binding = serde_json::from_str(
        &record.ok_or_else(|| Error::denied("peer has no current enrollment binding"))?,
    )?;
    if binding.version != versions::STATE_RECORD
        || binding.cluster != cluster
        || binding.peer != peer
        || binding.certificate_sha256 != *certificate
        || binding.expires_at <= current
        || binding.revoked
    {
        return Err(Error::denied(
            "management peer binding is expired, revoked, or inconsistent",
        ));
    }
    Ok(binding)
}

impl Registry<'_> {
    pub(crate) fn authorize_transport_peer(
        &self,
        peer: PeerId,
        certificate: &PeerDigest,
        current: i64,
    ) -> Result<Binding> {
        authorize(
            &self.connection,
            self.identity.info.id,
            peer,
            certificate,
            current,
        )
    }

    pub(crate) fn binding_for_peer(&self, peer: PeerId, current: i64) -> Result<Binding> {
        let record: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM peer_bindings WHERE peer=?1",
                [peer.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let binding: Binding = serde_json::from_str(
            &record.ok_or_else(|| Error::denied("peer has no enrolled authority"))?,
        )?;
        self.authorize_transport_peer(peer, &binding.certificate_sha256, current)
    }

    pub(crate) fn bind_peer(
        &mut self,
        certificate: &PeerDigest,
        role: Role,
        request: &BindRequest,
        current: i64,
    ) -> Result<Binding> {
        let member = match role {
            Role::Worker => registry::authorize(&self.connection, certificate, current)?,
            Role::Proxy => registry::authorize_proxy(&self.connection, certificate, current)?,
            Role::Controller => {
                return Err(Error::internal(
                    "controllers do not use worker credential flows",
                ));
            }
        };
        request.verify(&member)?;
        self.write_peer_binding(request, &member, current, None)
    }

    pub(crate) fn replace_peer(
        &mut self,
        expected: PeerId,
        request: &BindRequest,
        current: i64,
    ) -> Result<Binding> {
        let member = match request.role {
            Role::Worker => {
                registry::authorize(&self.connection, &request.certificate_sha256, current)?
            }
            Role::Proxy => {
                registry::authorize_proxy(&self.connection, &request.certificate_sha256, current)?
            }
            Role::Controller => {
                return Err(Error::internal(
                    "controllers do not use worker credential flows",
                ));
            }
        };
        request.verify(&member)?;
        self.write_peer_binding(request, &member, current, Some(expected))
    }

    fn write_peer_binding(
        &mut self,
        request: &BindRequest,
        member: &MemberInfo,
        current: i64,
        replace: Option<PeerId>,
    ) -> Result<Binding> {
        if self.identity.info.libp2p == Some(request.peer) {
            return Err(Error::denied(
                "controller peer identity cannot be assigned an enrolled node role",
            ));
        }

        let encoded = serde_json::to_vec(request)?;
        let hash = digest(&serde_json::to_vec(&(replace, &encoded))?);
        let tx = self.connection.write()?;
        // Recheck enrollment after taking the write transaction. Revocation can race
        // the cryptographic preflight, but must never race binding acceptance.
        let actual = match member.role {
            Role::Worker => registry::authorize(&tx, &member.certificate_sha256, current)?,
            Role::Proxy => registry::authorize_proxy(&tx, &member.certificate_sha256, current)?,
            Role::Controller => {
                return Err(Error::internal(
                    "controllers do not use worker credential flows",
                ));
            }
        };
        if actual.node != member.node || actual.cluster != member.cluster {
            return Err(Error::denied(
                "enrollment changed before peer binding acceptance",
            ));
        }

        if let Some(binding) = retained_receipt(&tx, request, &hash)? {
            return Ok(binding);
        }

        reserve_receipt(&tx, member.node, current)?;
        let previous = previous_binding(&tx, member.node)?;
        match replace {
            Some(expected) => retire(&tx, previous.as_ref(), expected, request, member.node)?,
            None if previous
                .as_ref()
                .is_some_and(|binding| binding.peer != request.peer || binding.revoked) =>
            {
                return Err(Error::denied(
                    "peer-key changes or revoked bindings require explicit administrator replacement",
                ));
            }
            None => {}
        }

        check_peer_key(&tx, request.peer, member.node)?;
        let binding = Binding {
            version: versions::STATE_RECORD,
            cluster: member.cluster,
            node: member.node,
            role: member.role,
            peer: request.peer,
            certificate_sha256: member.certificate_sha256.clone(),
            expires_at: member.expires_at,
            generation: next_generation(previous.as_ref(), member, request.peer)?,
            revoked: false,
        };
        let record = serde_json::to_string(&binding)?;
        tx.execute(
            "INSERT INTO peer_bindings(node,peer,record) VALUES(?1,?2,?3) ON
            CONFLICT(node) DO UPDATE SET peer=excluded.peer,record=excluded.record",
            params![member.node.to_string(), binding.peer.to_string(), record],
        )?;
        tx.execute(
            "INSERT INTO peer_binding_receipts(request,node,hash,expires,record)
            VALUES(?1,?2,?3,?4,?5)",
            params![
                request.request_id.to_string(),
                member.node.to_string(),
                hash,
                member.expires_at,
                record
            ],
        )?;
        tx.commit()?;
        Ok(binding)
    }

    pub(crate) fn peer_bindings(&self) -> Result<Vec<Binding>> {
        let mut statement = self.connection.prepare(
            "SELECT p.record,n.revoked FROM peer_bindings p JOIN nodes n ON
            n.id=p.node ORDER BY p.node LIMIT 4097",
        )?;
        let records = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })?;
        let mut bindings = Vec::new();
        for record in records {
            let (record, revoked) = record?;
            let mut binding: Binding = serde_json::from_str(&record)?;
            binding.revoked |= revoked;
            bindings.push(binding);
        }

        if bindings.len() > MAX_BINDINGS as usize {
            return Err(Error::internal("peer binding inspection capacity exceeded"));
        }
        Ok(bindings)
    }
}

fn retained_receipt(
    tx: &rusqlite::Transaction<'_>,
    request: &BindRequest,
    hash: &str,
) -> Result<Option<Binding>> {
    let retained: Option<(String, String)> = tx
        .query_row(
            "SELECT hash,record FROM peer_binding_receipts WHERE request=?1",
            [request.request_id.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((retained_hash, record)) = retained else {
        return Ok(None);
    };
    if hash != retained_hash {
        return Err(Error::denied(
            "peer binding request identity conflicts with retained receipt",
        ));
    }
    Ok(Some(serde_json::from_str(&record)?))
}

fn reserve_receipt(tx: &rusqlite::Transaction<'_>, node: NodeId, current: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM peer_binding_receipts WHERE expires<=?1",
        [current],
    )?;
    let receipts: u32 = tx.query_row(
        "SELECT count(*) FROM peer_binding_receipts WHERE node=?1",
        [node.to_string()],
        |row| row.get(0),
    )?;
    if receipts >= MAX_RECEIPTS_PER_NODE {
        return Err(Error::internal(
            "peer binding receipt capacity exhausted until certificate expiry",
        ));
    }
    Ok(())
}

fn previous_binding(tx: &rusqlite::Transaction<'_>, node: NodeId) -> Result<Option<Binding>> {
    let previous: Option<String> = tx
        .query_row(
            "SELECT record FROM peer_bindings WHERE node=?1",
            [node.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(record) = previous {
        return Ok(Some(serde_json::from_str(&record)?));
    }

    let count: u32 = tx.query_row("SELECT count(*) FROM peer_bindings", [], |row| row.get(0))?;
    if count >= MAX_BINDINGS {
        return Err(Error::internal("peer binding capacity exhausted"));
    }
    Ok(None)
}

fn retire(
    tx: &rusqlite::Transaction<'_>,
    previous: Option<&Binding>,
    expected: PeerId,
    request: &BindRequest,
    node: NodeId,
) -> Result<()> {
    if !previous.is_some_and(|binding| binding.peer == expected) || expected == request.peer {
        return Err(Error::denied(
            "peer replacement no longer matches the retained identity",
        ));
    }

    let retired: u32 = tx.query_row("SELECT count(*) FROM retired_peer_keys", [], |row| {
        row.get(0)
    })?;
    if retired >= MAX_BINDINGS {
        return Err(Error::internal("retired peer key capacity exhausted"));
    }

    tx.execute(
        "INSERT INTO retired_peer_keys(peer,node) VALUES(?1,?2)",
        params![expected.to_string(), node.to_string()],
    )?;
    Ok(())
}

fn check_peer_key(tx: &rusqlite::Transaction<'_>, peer: PeerId, node: NodeId) -> Result<()> {
    let retired: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM retired_peer_keys WHERE peer=?1)",
        [peer.to_string()],
        |row| row.get(0),
    )?;
    if retired {
        return Err(Error::denied("peer key has been retired"));
    }

    let owner: Option<String> = tx
        .query_row(
            "SELECT node FROM peer_bindings WHERE peer=?1",
            [peer.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    if owner.is_some_and(|owner| owner != node.to_string()) {
        return Err(Error::denied("peer key is already bound to another node"));
    }
    Ok(())
}

fn next_generation(previous: Option<&Binding>, member: &MemberInfo, peer: PeerId) -> Result<u64> {
    match previous {
        Some(binding)
            if binding.certificate_sha256 == member.certificate_sha256 && binding.peer == peer =>
        {
            Ok(binding.generation)
        }
        Some(binding) => binding
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::internal("peer generation exhausted")),
        None => Ok(1),
    }
}

#[cfg(test)]
mod tests;
