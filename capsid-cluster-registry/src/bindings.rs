use capsid_cluster_protocol::{BindRequest, Binding, node_role};
use capsid_core::len_u64;
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::{MemberInfo, PeerDigest};
use capsid_model::{ClusterId, NodeId, cluster::Role, time::UnixMillis, versions};
use capsid_p2p::PeerId;
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::{Registry, authorize, ensure_capacity};

const CERTIFIED_BINDING_BY_PEER: &str =
    "SELECT p.record FROM peer_bindings p JOIN certificates c ON c.node = p.node JOIN
            nodes n ON n.id = c.node AND n.role = c.role WHERE p.peer = ?1 AND c.hash = ?2 AND
            c.expires > ?3 AND n.revoked = 0";

const PEER_BINDING_BY_PEER: &str = "SELECT record FROM peer_bindings WHERE peer = ?1";

const PUT_PEER_BINDING: &str =
    "INSERT INTO peer_bindings (node, peer, record) VALUES (?1, ?2, ?3) ON
            CONFLICT(node) DO UPDATE SET peer = excluded.peer, record = excluded.record";

const INSERT_PEER_BINDING_RECEIPT: &str =
    "INSERT INTO peer_binding_receipts (request, node, hash, expires, record)
            VALUES (?1, ?2, ?3, ?4, ?5)";

const LIST_PEER_BINDINGS: &str = "SELECT p.record, n.revoked FROM peer_bindings p JOIN nodes n ON
            n.id = p.node AND n.role = json_extract(p.record, '$.role') ORDER BY p.node LIMIT ?1";

const RECEIPT_BY_REQUEST: &str =
    "SELECT hash, record FROM peer_binding_receipts WHERE request = ?1";

const DELETE_EXPIRED_RECEIPTS: &str = "DELETE FROM peer_binding_receipts WHERE expires <= ?1";

const COUNT_PEER_BINDING_RECEIPTS_BY_NODE: &str =
    "SELECT COUNT(*) FROM peer_binding_receipts WHERE node = ?1";

const PEER_BINDING_BY_NODE: &str = "SELECT record FROM peer_bindings WHERE node = ?1";

const COUNT_PEER_BINDINGS: &str = "SELECT COUNT(*) FROM peer_bindings";

const COUNT_RETIRED_PEER_KEYS: &str = "SELECT COUNT(*) FROM retired_peer_keys";

const INSERT_RETIRED_PEER_KEY: &str = "INSERT INTO retired_peer_keys (peer, node) VALUES (?1, ?2)";

const PEER_KEY_RETIRED: &str = "SELECT EXISTS(SELECT 1 FROM retired_peer_keys WHERE peer = ?1)";

const NODE_BY_PEER: &str = "SELECT node FROM peer_bindings WHERE peer = ?1";

const MAX_RECEIPTS_PER_NODE: u64 = 32;

const MAX_BINDINGS: u64 = 4096;

pub fn authorize_peer(
    connection: &Connection,
    cluster: ClusterId,
    peer: PeerId,
    certificate: &PeerDigest,
    current: UnixMillis,
) -> Result<Binding> {
    let record: Option<String> = records::value(
        connection,
        CERTIFIED_BINDING_BY_PEER,
        params![peer.to_string(), certificate, current],
    )?;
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

impl Registry {
    pub fn authorize_peer(
        &self,
        peer: PeerId,
        certificate: &PeerDigest,
        current: UnixMillis,
    ) -> Result<Binding> {
        authorize_peer(
            &self.connection,
            self.identity.info.id,
            peer,
            certificate,
            current,
        )
    }

    pub fn binding_for_peer(&self, peer: PeerId, current: UnixMillis) -> Result<Binding> {
        let record: Option<String> =
            records::value(&self.connection, PEER_BINDING_BY_PEER, [peer.to_string()])?;
        let binding: Binding = serde_json::from_str(
            &record.ok_or_else(|| Error::denied("peer has no enrolled authority"))?,
        )?;
        self.authorize_peer(peer, &binding.certificate_sha256, current)
    }

    pub fn bind_peer(
        &mut self,
        certificate: &PeerDigest,
        role: Role,
        request: &BindRequest,
        current: UnixMillis,
    ) -> Result<Binding> {
        let member = authorize(&self.connection, certificate, current, node_role(role)?)?;
        request.verify(&member)?;
        self.write_peer_binding(request, &member, current, None)
    }

    pub fn replace_peer(
        &mut self,
        expected: PeerId,
        request: &BindRequest,
        current: UnixMillis,
    ) -> Result<Binding> {
        let member = authorize(
            &self.connection,
            &request.certificate_sha256,
            current,
            node_role(request.role)?,
        )?;
        request.verify(&member)?;
        self.write_peer_binding(request, &member, current, Some(expected))
    }

    fn write_peer_binding(
        &mut self,
        request: &BindRequest,
        member: &MemberInfo,
        current: UnixMillis,
        replace: Option<PeerId>,
    ) -> Result<Binding> {
        if self.identity.info.libp2p == Some(request.peer) {
            return Err(Error::denied(
                "controller peer identity cannot be assigned an enrolled node role",
            ));
        }

        let encoded = serde_json::to_vec(request)?;
        let hash = ContentDigest::of(&serde_json::to_vec(&(replace, &encoded))?);
        let tx = self.connection.write()?;
        // Recheck enrollment after taking the write transaction. Revocation can race
        // the cryptographic preflight, but must never race binding acceptance.
        let actual = authorize(
            &tx,
            &member.certificate_sha256,
            current,
            node_role(member.role)?,
        )?;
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
        records::execute(
            &tx,
            PUT_PEER_BINDING,
            params![member.node, binding.peer.to_string(), record],
        )?;
        records::execute(
            &tx,
            INSERT_PEER_BINDING_RECEIPT,
            params![
                request.request_id,
                member.node,
                hash,
                member.expires_at,
                record
            ],
        )?;
        tx.commit()?;
        Ok(binding)
    }

    pub fn peer_bindings(&self) -> Result<Vec<Binding>> {
        // One past the limit tells a full table from an overfull one.
        let rows = records::rows(
            &self.connection,
            LIST_PEER_BINDINGS,
            [MAX_BINDINGS + 1],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
        )?;
        let mut bindings = Vec::new();
        for (record, revoked) in rows {
            let mut binding: Binding = serde_json::from_str(&record)?;
            binding.revoked |= revoked;
            bindings.push(binding);
        }

        if len_u64(bindings.len()) > MAX_BINDINGS {
            return Err(Error::quota_exceeded(
                "peer binding inspection capacity exceeded",
            ));
        }
        Ok(bindings)
    }
}

fn retained_receipt(
    tx: &Connection,
    request: &BindRequest,
    hash: &ContentDigest,
) -> Result<Option<Binding>> {
    let retained: Option<(ContentDigest, String)> =
        records::row(tx, RECEIPT_BY_REQUEST, [request.request_id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let Some((retained_hash, record)) = retained else {
        return Ok(None);
    };
    if *hash != retained_hash {
        return Err(Error::denied(
            "peer binding request identity conflicts with retained receipt",
        ));
    }
    Ok(Some(serde_json::from_str(&record)?))
}

fn reserve_receipt(tx: &Connection, node: NodeId, current: UnixMillis) -> Result<()> {
    records::execute(tx, DELETE_EXPIRED_RECEIPTS, [current])?;
    ensure_capacity(
        tx,
        COUNT_PEER_BINDING_RECEIPTS_BY_NODE,
        [node],
        MAX_RECEIPTS_PER_NODE,
        "peer binding receipt capacity exhausted until certificate expiry",
    )
}

fn previous_binding(tx: &Connection, node: NodeId) -> Result<Option<Binding>> {
    let previous: Option<String> = records::value(tx, PEER_BINDING_BY_NODE, [node])?;
    if let Some(record) = previous {
        return Ok(Some(serde_json::from_str(&record)?));
    }

    ensure_capacity(
        tx,
        COUNT_PEER_BINDINGS,
        [],
        MAX_BINDINGS,
        "peer binding capacity exhausted",
    )?;
    Ok(None)
}

fn retire(
    tx: &Connection,
    previous: Option<&Binding>,
    expected: PeerId,
    request: &BindRequest,
    node: NodeId,
) -> Result<()> {
    if previous.is_none_or(|binding| binding.peer != expected) || expected == request.peer {
        return Err(Error::denied(
            "peer replacement no longer matches the retained identity",
        ));
    }

    ensure_capacity(
        tx,
        COUNT_RETIRED_PEER_KEYS,
        [],
        MAX_BINDINGS,
        "retired peer key capacity exhausted",
    )?;

    records::execute(
        tx,
        INSERT_RETIRED_PEER_KEY,
        params![expected.to_string(), node],
    )?;
    Ok(())
}

fn check_peer_key(tx: &Connection, peer: PeerId, node: NodeId) -> Result<()> {
    let retired: bool = records::exists(tx, PEER_KEY_RETIRED, [peer.to_string()])?;
    if retired {
        return Err(Error::denied("peer key has been retired"));
    }

    let owner: Option<NodeId> = records::value(tx, NODE_BY_PEER, [peer.to_string()])?;
    if owner.is_some_and(|owner| owner != node) {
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
