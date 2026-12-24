use std::{net::SocketAddr, time::Duration};

use capsid_cluster_protocol::{Enrollment, Grant, TOKEN_LENGTH, TokenRequest};
use capsid_core::{
    range,
    units::{HOUR_MS, SECOND_MS},
};
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_host::secret::random_hex;
use capsid_identity::{CERT_TTL, Certificate, CertificateAuthority};
use capsid_model::{
    NodeId,
    cluster::{Marks, Role},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::{
    Registry,
    certificates::{Receipt, insert_certificate},
    ensure_capacity,
    marks::mark_joined,
};

const TOKEN_BY_SHA256: &str =
    "SELECT role, expires_at, node, csr_sha256, certificate, marks FROM enrollment_tokens
        WHERE sha256 = ?1";

const CONTROLLER_BY_TOKEN: &str =
    "SELECT member, node, address FROM controllers WHERE join_token = ?1";

const ACCEPT_CONTROLLER_TOKEN: &str = "UPDATE enrollment_tokens SET node = ?2 WHERE sha256 = ?1";

const INSERT_NODE: &str = "INSERT INTO nodes (id, role) VALUES (?1, ?2)";

// A host that ran a controller before, which was removed or lost, may run one again.
const ADMIT_CONTROLLER: &str = "
    INSERT INTO nodes (id, role) VALUES (?1, 'controller')
    ON CONFLICT(id, role) DO UPDATE SET revoked_at = NULL";

const MEMBER_BY_NODE: &str = "SELECT member FROM controllers WHERE node = ?1";

const NEXT_MEMBER: &str = "SELECT COALESCE(MAX(member), 0) + 1 FROM controllers";

const INSERT_CONTROLLER: &str =
    "INSERT INTO controllers (member, node, address, api, join_token) VALUES (?1, ?2, ?3, ?4, ?5)";

const DELETE_EXPIRED_TOKENS: &str = "DELETE FROM enrollment_tokens WHERE expires_at < ?1";

const COUNT_TOKENS: &str = "SELECT COUNT(*) FROM enrollment_tokens";

const INSERT_TOKEN: &str =
    "INSERT INTO enrollment_tokens (sha256, role, expires_at, marks) VALUES (?1, ?2, ?3, ?4)";

const ACCEPT_TOKEN: &str =
    "UPDATE enrollment_tokens SET node = ?1, csr_sha256 = ?2, certificate = ?3 WHERE sha256 = ?4";

const NODE_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM nodes WHERE id = ?1)";

const COUNT_NODES: &str = "SELECT COUNT(DISTINCT id) FROM nodes";

const NODE_REVOKED: &str = "SELECT revoked_at IS NOT NULL FROM nodes WHERE id = ?1 AND role = ?2";

const MAX_TOKENS: u64 = 4096;

const MAX_NODES: u64 = 1024;

const MAX_TOKEN_TTL_MS: u64 = HOUR_MS;

struct TokenRecord {
    role: Role,

    expires_at: UnixMillis,

    accepted: Option<Accepted>,

    marks: Marks,
}

struct Accepted {
    node: NodeId,

    csr_sha256: Option<ContentDigest>,

    certificate: Option<String>,
}

fn token_record(connection: &Connection, hash: &ContentDigest) -> Result<Option<TokenRecord>> {
    let row = records::row(connection, TOKEN_BY_SHA256, [hash], |r| {
        let accepted = match r.get::<_, Option<NodeId>>(2)? {
            Some(node) => Some(Accepted {
                node,
                csr_sha256: r.get(3)?,
                certificate: r.get(4)?,
            }),
            None => None,
        };
        Ok((r.get(0)?, r.get(1)?, accepted, r.get::<_, String>(5)?))
    })?;
    row.map(|(role, expires_at, accepted, marks)| {
        Ok(TokenRecord {
            role,
            expires_at,
            accepted,
            marks: records::decode(&marks)?,
        })
    })
    .transpose()
}

impl Registry {
    pub fn join_controller(
        &mut self,
        token: &str,
        node: NodeId,
        address: SocketAddr,
        api: Option<SocketAddr>,
        now: UnixMillis,
    ) -> Result<u64> {
        let hash = ContentDigest::of(token.as_bytes());
        let tx = self.connection.write()?;
        let retained: Option<(u64, NodeId, String)> =
            records::row(&tx, CONTROLLER_BY_TOKEN, [&hash], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        if let Some((member, retained_node, retained_address)) = retained {
            if retained_node != node || retained_address != address.to_string() {
                return Err(Error::denied(
                    "controller credential was already used by another node",
                ));
            }
            return Ok(member);
        }

        let marks = match token_record(&tx, &hash)? {
            Some(TokenRecord {
                role: Role::Controller,
                expires_at,
                accepted: None,
                marks,
            }) if expires_at > now => marks,
            _ => {
                return Err(Error::denied(
                    "controller credential is invalid, expired, or used",
                ));
            }
        };

        if let Some(member) = records::value::<u64>(&tx, MEMBER_BY_NODE, [node])? {
            return Err(Error::conflict(format!(
                "this host is still controller {member} of the cluster; remove it with `capsid cluster controller-remove {member}` first"
            )));
        }

        records::execute(&tx, ACCEPT_CONTROLLER_TOKEN, params![hash, node])?;
        records::execute(&tx, ADMIT_CONTROLLER, [node])?;
        mark_joined(&tx, node, &marks)?;
        let member: u64 = records::one(&tx, NEXT_MEMBER, [])?;
        records::execute(
            &tx,
            INSERT_CONTROLLER,
            params![
                member,
                node,
                address.to_string(),
                api.map(|api| api.to_string()),
                hash
            ],
        )?;
        tx.commit()?;
        Ok(member)
    }

    pub fn token(&mut self, request: &TokenRequest, now: UnixMillis) -> Result<Grant> {
        let TokenRequest {
            role,
            ttl_ms,
            ref marks,
        } = *request;
        range::check("ttl_ms", ttl_ms, SECOND_MS..=MAX_TOKEN_TTL_MS)?;
        if role == Role::Proxy && !marks.is_empty() {
            return Err(Error::invalid("a proxy has no labels or taints"));
        }

        let mut cluster = self.identity.info.clone();
        cluster.controllers = self.controller_endpoints()?;
        cluster.primary()?;
        let token = random_hex(TOKEN_LENGTH / 2)?;
        let expires_at = now.after(ttl_ms);
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXPIRED_TOKENS, [now - CERT_TTL])?;
        ensure_capacity(
            &tx,
            COUNT_TOKENS,
            [],
            MAX_TOKENS,
            "enrollment receipt capacity is full; retry after old certificates expire",
        )?;
        records::execute(
            &tx,
            INSERT_TOKEN,
            params![
                ContentDigest::of(token.as_bytes()),
                role,
                expires_at,
                records::encode(marks)?
            ],
        )?;
        tx.commit()?;
        Ok(Grant {
            cluster,
            role,
            expires_at,
            token,
        })
    }

    pub fn enroll(&mut self, request: &Enrollment, now: UnixMillis) -> Result<Certificate> {
        if request.cluster != self.identity.info.id || request.token.len() != TOKEN_LENGTH {
            return Err(Error::denied("enrollment cluster or credential is invalid"));
        }

        let (ca, ttl) = (self.certificate_authority()?, self.certificate_ttl());
        let tx = self.connection.write()?;
        let hash = ContentDigest::of(request.token.as_bytes());
        let token = token_record(&tx, &hash)?
            .ok_or_else(|| Error::denied("enrollment credential is unknown"))?;
        if token.role != request.role {
            return Err(Error::denied("enrollment credential has a different role"));
        }

        let csr = ContentDigest::of(&request.csr);
        if let Some(accepted) = token.accepted {
            return replay_enrollment(&tx, request, &csr, accepted);
        }

        if now >= token.expires_at {
            return Err(Error::denied("enrollment credential has expired"));
        }

        let certificate = Self::issue_enrollment(&ca, self.identity.node, &tx, request, now, ttl)?;
        let record = records::encode(&certificate)?;
        insert_certificate(
            &tx,
            &certificate,
            request.node,
            &Receipt::Join(hash.clone()),
            &csr,
            &record,
        )?;
        records::execute(&tx, ACCEPT_TOKEN, params![request.node, csr, record, hash])?;
        mark_joined(&tx, request.node, &token.marks)?;
        tx.commit()?;
        Ok(certificate)
    }

    fn issue_enrollment(
        ca: &CertificateAuthority,
        controller: NodeId,
        connection: &Connection,
        request: &Enrollment,
        now: UnixMillis,
        ttl: Duration,
    ) -> Result<Certificate> {
        let exists: bool = records::exists(connection, NODE_EXISTS, [request.node])?;
        if exists || request.node == controller {
            return Err(Error::conflict(
                "node identity is already owned by this cluster",
            ));
        }

        ensure_capacity(
            connection,
            COUNT_NODES,
            [],
            MAX_NODES,
            "cluster node identity capacity is full",
        )?;
        let certificate = ca.sign(request.node, request.role, &request.csr, now, ttl)?;
        records::execute(connection, INSERT_NODE, params![request.node, request.role])?;
        Ok(certificate)
    }
}

fn replay_enrollment(
    connection: &Connection,
    request: &Enrollment,
    csr: &ContentDigest,
    accepted: Accepted,
) -> Result<Certificate> {
    if accepted.node != request.node || accepted.csr_sha256.as_ref() != Some(csr) {
        return Err(Error::denied(
            "enrollment credential was already consumed by another request",
        ));
    }

    let revoked: bool = records::one(
        connection,
        NODE_REVOKED,
        params![accepted.node, request.role],
    )?;
    if revoked {
        return Err(Error::denied("node enrollment was revoked"));
    }

    let certificate = accepted
        .certificate
        .ok_or_else(|| Error::corrupt("accepted enrollment receipt is incomplete"))?;
    Ok(records::decode(&certificate)?)
}
