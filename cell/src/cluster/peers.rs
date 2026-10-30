//! Authenticated bindings between enrolled Cell node roles and persistent peer keys.

use crate::{
    domain::{ClusterId, NodeId, RequestId},
    host, versions,
};
use std::{io, path::Path, time::Duration};

use cell_p2p::{Identity as PeerIdentity, PeerId};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use super::{
    MemberInfo, Role, digest,
    registry::{self, Registry},
};

mod activation;
#[cfg(test)]
mod tests;

pub(super) use activation::check_start as check_activation;
pub use activation::{Activation, activate, configure_profile};

/// End-to-end TLS controller traffic inside the separate management protocol domain.
pub const CONTROL_PROTOCOL: &str = "cell-control-v1";
/// Bounded non-priority controller traffic for artifacts and upgraded data streams.
pub const BULK_PROTOCOL: &str = "cell-bulk-v1";
/// Existing end-to-end worker data protocols inside a management stream.
pub const DATA_PROTOCOL: &str = "cell-data-v1";

/// Inspect enrolled transport selection and the live local runtime without starting networking.
pub async fn inspect(root: &Path, role: Role) -> io::Result<serde_json::Value> {
    let member = super::worker::load_membership_as(root, role)?;
    let data = match role {
        Role::Worker => serde_json::to_value(super::connectivity::Connectivity::load(root)?)
            .map_err(io::Error::other)?,
        Role::Proxy => {
            let path = root.join("relay-definition.json");
            if super::present(&path)? {
                let connectivity: super::proxy::relay::Connectivity = super::private_read(&path)?;
                serde_json::to_value(connectivity).map_err(io::Error::other)?
            } else {
                serde_json::json!({"kind": "service_proxy", "selection": "controller_authorized_routes"})
            }
        }
        Role::Controller => {
            return Err(io::Error::other(
                "controllers do not use worker credential flows",
            ));
        }
    };
    let binding: Option<Binding> = match super::private_read(&root.join("peer-binding.json")) {
        Ok(value) => Some(value),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    if binding.as_ref().is_some_and(|binding| {
        binding.version != versions::STATE
            || binding.cluster != member.cluster.id
            || binding.node != member.certificate.member.node
            || binding.role != role
    }) {
        return Err(io::Error::other(
            "retained peer binding belongs to another enrolled identity",
        ));
    }
    let local_peer = if member.cluster.libp2p.is_some() {
        Some(PeerIdentity::load(&root.join("peer"))?.peer_id())
    } else {
        None
    };
    let binding_state = match &binding {
        None => "missing",
        Some(binding) if binding.revoked => "revoked",
        Some(binding) if binding.expires_at <= super::now()? => "expired",
        Some(binding)
            if Some(binding.peer) != local_peer
                || binding.certificate_sha256 != member.certificate.member.certificate_sha256 =>
        {
            "stale"
        }
        Some(_) => "retained_unverified",
    };
    let runtime = if member.cluster.libp2p.is_some() {
        let query = async {
            let mut socket = cell_p2p::local::connect_priority(
                &root.join("peer"),
                &cell_p2p::local::Request::Inspect,
            )
            .await
            .map_err(io::Error::other)?;
            cell_p2p::local::receive::<cell_p2p::local::Reply>(&mut socket)
                .await
                .map_err(io::Error::other)
        };
        match tokio::time::timeout(Duration::from_secs(3), query).await {
            Ok(Ok(cell_p2p::local::Reply::Ok { value })) => {
                if value["status"]["peer"] != serde_json::json!(local_peer)
                    || value["status"]["management"]["domain"]
                        != serde_json::json!(member.cluster.id.to_string())
                {
                    serde_json::json!({"available": false, "reason": "runtime identity or management domain differs from enrollment"})
                } else {
                    value
                }
            }
            Ok(Ok(cell_p2p::local::Reply::Error { .. })) => {
                serde_json::json!({"available": false, "reason": "runtime rejected inspection"})
            }
            Ok(Err(error)) => {
                serde_json::json!({"available": false, "reason": error.to_string().chars().take(512).collect::<String>()})
            }
            Err(_) => {
                serde_json::json!({"available": false, "reason": "runtime inspection timed out"})
            }
        }
    } else {
        serde_json::Value::Null
    };
    Ok(serde_json::json!({
        "node": member.certificate.member.node,
        "role": role,
        "cluster": member.cluster.id,
        "control_transport": member.cluster.control_transport,
        "control_destination": member.cluster.control_destination(member.cluster.primary()?)?,
        "controllers": member.cluster.controllers,
        "controller_peer": member.cluster.libp2p,
        "local_peer": local_peer,
        "data_connectivity": data,
        "binding": binding,
        "binding_state": binding_state,
        "authority_source": "local_snapshot",
        "runtime": runtime,
    }))
}

/// Administrator-authorized peer-key replacement with an explicit expected old key.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceRequest {
    /// Retained peer identity the administrator intends to replace.
    pub expected: PeerId,
    /// Possession proof for the new peer key and current enrolled certificate.
    pub binding: BindRequest,
}

/// Submit a stable possession proof through the node's authenticated management channel.
pub async fn bind(root: &Path, role: Role) -> io::Result<Binding> {
    let _lock = super::worker::lock(root)?;
    let member = super::worker::load_membership_as(root, role)?;
    let network = super::p2p::Network::client(root, &member.cluster).await?;
    let result = bind_locked(root, role).await;
    super::p2p::Network::finish(network, result).await
}

pub(super) async fn bind_locked(root: &Path, role: Role) -> io::Result<Binding> {
    let member = super::worker::load_membership_as(root, role)?;
    bind_membership(root, role, &member).await
}

pub(super) async fn bind_membership(
    root: &Path,
    role: Role,
    member: &super::worker::Membership,
) -> io::Result<Binding> {
    let identity = PeerIdentity::load(&root.join("peer"))?;
    let path = root.join("peer-binding.pending.json");
    let retained = root.join("peer-binding.request.json");
    let pending: Option<BindRequest> = if super::present(&path)? {
        Some(super::private_read(&path)?)
    } else if super::present(&retained)? {
        Some(super::private_read(&retained)?)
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
        Some((&member.certificate.certificate, &member.key)),
        axum::http::Method::POST,
        match role {
            Role::Worker => "/worker/v1/peer-binding",
            Role::Proxy => "/proxy/v1/peer-binding",
            Role::Controller => {
                return Err(io::Error::other(
                    "controllers do not use worker credential flows",
                ));
            }
        },
        &request,
    )
    .await?;
    if binding.version != versions::STATE
        || binding.cluster != request.cluster
        || binding.node != request.node
        || binding.peer != request.peer
        || binding.role != role
        || binding.revoked
        || binding.certificate_sha256 != request.certificate_sha256
        || binding.expires_at != member.certificate.member.expires_at
        || binding.expires_at <= super::now()?
    {
        return Err(denied(
            "controller peer binding reply changed the accepted identity",
        ));
    }
    host::atomic_json(&root.join("peer-binding.json"), &binding)?;
    host::atomic_json(&retained, &request)?;
    if super::present(&path)? {
        super::worker::remove_synced(&path)?;
    }
    Ok(binding)
}

/// Produce a public proof for explicit administrator replacement using a new private identity.
pub fn replacement_proof(
    root: &Path,
    identity_directory: &Path,
    role: Role,
) -> io::Result<BindRequest> {
    let member = super::worker::load_membership_as(root, role)?;
    BindRequest::sign(
        &PeerIdentity::load(identity_directory)?,
        &member.certificate.member,
        RequestId::new(),
    )
}

/// A possession proof submitted through an authenticated enrollment identity.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BindRequest {
    /// Binding format and signing domain version.
    pub version: u32,
    /// Enrolled cluster identity.
    pub cluster: ClusterId,
    /// Enrolled node identity.
    pub node: NodeId,
    /// Role granted by the controller, not chosen by the peer handshake.
    pub role: Role,
    /// Persistent peer identity to authorize.
    pub peer: PeerId,
    /// Stable mutation receipt identity.
    pub request_id: RequestId,
    /// Current enrollment certificate fingerprint covered by this proof.
    pub certificate_sha256: String,
    /// Public peer key whose identity must equal `peer`.
    pub public_key: Vec<u8>,
    /// Peer signature over the complete domain-separated binding.
    pub signature: Vec<u8>,
}

impl BindRequest {
    /// Prove possession of the peer key and bind the proof to one enrolled identity.
    /// Send this request through the enrollment certificate's authenticated channel.
    pub fn sign(
        identity: &PeerIdentity,
        member: &MemberInfo,
        request_id: RequestId,
    ) -> io::Result<Self> {
        let mut request = Self {
            version: versions::STATE,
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

    fn signing_bytes(&self) -> io::Result<Vec<u8>> {
        let mut bytes = b"cell-management-peer-binding-v1\0".to_vec();
        bytes.extend(
            serde_json::to_vec(&(
                self.version,
                self.cluster,
                self.node,
                self.role,
                self.peer,
                self.request_id,
                &self.certificate_sha256,
            ))
            .map_err(io::Error::other)?,
        );
        Ok(bytes)
    }

    fn verify(&self, member: &MemberInfo) -> io::Result<()> {
        if self.version != versions::STATE
            || self.cluster != member.cluster
            || self.node != member.node
            || self.role != member.role
            || self.certificate_sha256 != member.certificate_sha256
        {
            return Err(denied(
                "peer binding differs from the authenticated enrollment identity",
            ));
        }
        PeerIdentity::verify(
            self.peer,
            &self.public_key,
            &self.signing_bytes()?,
            &self.signature,
        )
    }
}

/// Durable peer authorization, bounded by the enrollment certificate's lifetime.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    /// Binding schema version.
    pub version: u32,
    /// Cluster that grants this authority.
    pub cluster: ClusterId,
    /// Stable enrolled node.
    pub node: NodeId,
    /// Enrolled management role.
    pub role: Role,
    /// Authorized persistent peer identity.
    pub peer: PeerId,
    /// Current certificate covered by the possession proof.
    pub certificate_sha256: String,
    /// Authorization expiration, independent of connection reachability.
    pub expires_at: i64,
    /// Increasing generation across certificate changes and explicit replacement.
    pub generation: u64,
    /// Explicit peer-key revocation. Node revocation is also checked independently.
    pub revoked: bool,
}

fn denied(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

/// Current peer authority requested by an enrolled data endpoint.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    pub version: u32,
    pub peer: PeerId,
}

/// Read current peer authority through the caller's selected control transport.
pub(super) async fn current_binding(
    member: &super::worker::Membership,
    peer: PeerId,
) -> io::Result<Binding> {
    let binding: Binding = super::transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        axum::http::Method::POST,
        match member.certificate.member.role {
            Role::Worker => "/worker/v1/peer-authority",
            Role::Proxy => "/proxy/v1/peer-authority",
            Role::Controller => {
                return Err(io::Error::other(
                    "controllers do not use worker credential flows",
                ));
            }
        },
        &Check {
            version: versions::STATE,
            peer,
        },
    )
    .await?;
    if binding.version != versions::STATE
        || binding.cluster != member.cluster.id
        || binding.peer != peer
        || binding.revoked
        || binding.expires_at <= super::now()?
    {
        return Err(denied("invalid node peer authority reply"));
    }
    Ok(binding)
}

/// Require the retained local transport key and node credentials to agree.
pub(super) async fn local_binding(
    root: &Path,
    member: &super::worker::Membership,
) -> io::Result<Binding> {
    let own = PeerIdentity::load(&super::p2p::local_directory(root))?.peer_id();
    let binding = current_binding(member, own).await?;
    let expected = &member.certificate.member;
    if binding.node != expected.node
        || binding.role != expected.role
        || binding.certificate_sha256 != expected.certificate_sha256
        || binding.expires_at != expected.expires_at
    {
        return Err(denied("local peer binding differs from the enrolled node"));
    }
    Ok(binding)
}

pub(super) fn authorize(
    connection: &rusqlite::Connection,
    cluster: ClusterId,
    peer: PeerId,
    certificate: &str,
    current: i64,
) -> io::Result<Binding> {
    let record: Option<String> = connection
        .query_row(
            "SELECT p.record FROM peer_bindings p JOIN nodes n ON n.id=p.node JOIN
            certificates c ON c.node=p.node WHERE p.peer=?1 AND c.hash=?2 AND
            c.expires>?3 AND n.revoked=0",
            params![peer.to_string(), certificate, current],
            |row| row.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    let binding: Binding = serde_json::from_str(
        &record.ok_or_else(|| denied("peer has no current enrollment binding"))?,
    )
    .map_err(io::Error::other)?;
    if binding.version != versions::STATE
        || binding.cluster != cluster
        || binding.peer != peer
        || binding.certificate_sha256 != certificate
        || binding.expires_at <= current
        || binding.revoked
    {
        return Err(denied(
            "management peer binding is expired, revoked, or inconsistent",
        ));
    }
    Ok(binding)
}

impl Registry<'_> {
    pub(super) fn authorize_transport_peer(
        &self,
        peer: PeerId,
        certificate: &str,
        current: i64,
    ) -> io::Result<Binding> {
        authorize(
            &self.connection,
            self.identity.info.id,
            peer,
            certificate,
            current,
        )
    }

    pub(super) fn binding_for_peer(&self, peer: PeerId, current: i64) -> io::Result<Binding> {
        let record: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM peer_bindings WHERE peer=?1",
                [peer.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        let binding: Binding =
            serde_json::from_str(&record.ok_or_else(|| denied("peer has no enrolled authority"))?)
                .map_err(io::Error::other)?;
        self.authorize_transport_peer(peer, &binding.certificate_sha256, current)
    }

    pub(super) fn bind_peer(
        &mut self,
        certificate: &str,
        role: Role,
        request: &BindRequest,
        current: i64,
    ) -> io::Result<Binding> {
        let member = match role {
            Role::Worker => registry::authorize(&self.connection, certificate, current)?,
            Role::Proxy => registry::authorize_proxy(&self.connection, certificate, current)?,
            Role::Controller => {
                return Err(io::Error::other(
                    "controllers do not use worker credential flows",
                ));
            }
        };
        request.verify(&member)?;
        self.write_peer_binding(request, &member, current, None)
    }

    pub(super) fn replace_peer(
        &mut self,
        expected: PeerId,
        request: &BindRequest,
        current: i64,
    ) -> io::Result<Binding> {
        let member = match request.role {
            Role::Worker => {
                registry::authorize(&self.connection, &request.certificate_sha256, current)?
            }
            Role::Proxy => {
                registry::authorize_proxy(&self.connection, &request.certificate_sha256, current)?
            }
            Role::Controller => {
                return Err(io::Error::other(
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
    ) -> io::Result<Binding> {
        if self.identity.info.libp2p == Some(request.peer) {
            return Err(denied(
                "controller peer identity cannot be assigned an enrolled node role",
            ));
        }
        let encoded = serde_json::to_vec(request).map_err(io::Error::other)?;
        let hash = digest(&serde_json::to_vec(&(replace, &encoded)).map_err(io::Error::other)?);
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        // Recheck enrollment after taking the write transaction. Revocation can race
        // the cryptographic preflight, but must never race binding acceptance.
        let actual = match member.role {
            Role::Worker => registry::authorize(&tx, &member.certificate_sha256, current)?,
            Role::Proxy => registry::authorize_proxy(&tx, &member.certificate_sha256, current)?,
            Role::Controller => {
                return Err(io::Error::other(
                    "controllers do not use worker credential flows",
                ));
            }
        };
        if actual.node != member.node || actual.cluster != member.cluster {
            return Err(denied("enrollment changed before peer binding acceptance"));
        }
        let retained: Option<(String, String)> = tx
            .query_row(
                "SELECT hash,record FROM peer_binding_receipts WHERE request=?1",
                [request.request_id.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(io::Error::other)?;
        if let Some((retained_hash, record)) = retained {
            if hash != retained_hash {
                return Err(denied(
                    "peer binding request identity conflicts with retained receipt",
                ));
            }
            return serde_json::from_str(&record).map_err(io::Error::other);
        }
        tx.execute(
            "DELETE FROM peer_binding_receipts WHERE expires<=?1",
            [current],
        )
        .map_err(io::Error::other)?;
        let receipts: u32 = tx
            .query_row(
                "SELECT count(*) FROM peer_binding_receipts WHERE node=?1",
                [member.node.to_string()],
                |row| row.get(0),
            )
            .map_err(io::Error::other)?;
        if receipts >= 32 {
            return Err(io::Error::other(
                "peer binding receipt capacity exhausted until certificate expiry",
            ));
        }
        let previous: Option<String> = tx
            .query_row(
                "SELECT record FROM peer_bindings WHERE node=?1",
                [member.node.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        let previous: Option<Binding> = previous
            .map(|record| serde_json::from_str(&record))
            .transpose()
            .map_err(io::Error::other)?;
        if previous.is_none() {
            let count: u32 = tx
                .query_row("SELECT count(*) FROM peer_bindings", [], |row| row.get(0))
                .map_err(io::Error::other)?;
            if count >= 4096 {
                return Err(io::Error::other("peer binding capacity exhausted"));
            }
        }
        if let Some(expected) = replace {
            if !previous
                .as_ref()
                .is_some_and(|binding| binding.peer == expected)
                || expected == request.peer
            {
                return Err(denied(
                    "peer replacement no longer matches the retained identity",
                ));
            }
            let retired: u32 = tx
                .query_row("SELECT count(*) FROM retired_peer_keys", [], |row| {
                    row.get(0)
                })
                .map_err(io::Error::other)?;
            if retired >= 4096 {
                return Err(io::Error::other("retired peer key capacity exhausted"));
            }
            tx.execute(
                "INSERT INTO retired_peer_keys(peer,node) VALUES(?1,?2)",
                params![expected.to_string(), member.node.to_string()],
            )
            .map_err(io::Error::other)?;
        } else if previous
            .as_ref()
            .is_some_and(|binding| binding.peer != request.peer || binding.revoked)
        {
            return Err(denied(
                "peer-key changes or revoked bindings require explicit administrator replacement",
            ));
        }
        let retired: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM retired_peer_keys WHERE peer=?1)",
                [request.peer.to_string()],
                |row| row.get(0),
            )
            .map_err(io::Error::other)?;
        if retired {
            return Err(denied("peer key has been retired"));
        }
        let owner: Option<String> = tx
            .query_row(
                "SELECT node FROM peer_bindings WHERE peer=?1",
                [request.peer.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        if owner.is_some_and(|owner| owner != member.node.to_string()) {
            return Err(denied("peer key is already bound to another node"));
        }
        let generation = match &previous {
            Some(binding)
                if binding.certificate_sha256 == member.certificate_sha256
                    && binding.peer == request.peer =>
            {
                binding.generation
            }
            Some(binding) => binding
                .generation
                .checked_add(1)
                .ok_or_else(|| io::Error::other("peer generation exhausted"))?,
            None => 1,
        };
        let binding = Binding {
            version: versions::STATE,
            cluster: member.cluster,
            node: member.node,
            role: member.role,
            peer: request.peer,
            certificate_sha256: member.certificate_sha256.clone(),
            expires_at: member.expires_at,
            generation,
            revoked: false,
        };
        let record = serde_json::to_string(&binding).map_err(io::Error::other)?;
        tx.execute(
            "INSERT INTO peer_bindings(node,peer,record) VALUES(?1,?2,?3) ON
            CONFLICT(node) DO UPDATE SET peer=excluded.peer,record=excluded.record",
            params![member.node.to_string(), binding.peer.to_string(), record],
        )
        .map_err(io::Error::other)?;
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
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(binding)
    }

    pub(super) fn peer_bindings(&self) -> io::Result<Vec<Binding>> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT p.record,n.revoked FROM peer_bindings p JOIN nodes n ON
            n.id=p.node ORDER BY p.node LIMIT 4097",
            )
            .map_err(io::Error::other)?;
        let records = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })
            .map_err(io::Error::other)?;
        let mut bindings = Vec::new();
        for record in records {
            let (record, revoked) = record.map_err(io::Error::other)?;
            let mut binding: Binding = serde_json::from_str(&record).map_err(io::Error::other)?;
            binding.revoked |= revoked;
            bindings.push(binding);
        }
        if bindings.len() > 4096 {
            return Err(io::Error::other(
                "peer binding inspection capacity exceeded",
            ));
        }
        Ok(bindings)
    }
}
