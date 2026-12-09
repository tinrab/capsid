use std::{net::SocketAddr, time::Duration};

use capsid_cluster_protocol::{Enrollment, Grant, TOKEN_LENGTH};
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::{CERT_TTL, Certificate, Identity};
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{Transaction, params};

use crate::{
    Registry,
    certificates::{Receipt, insert_certificate},
    ensure_capacity,
};

const TOKEN_BY_HASH: &str =
    "SELECT role, expires, node, csr_hash, certificate FROM tokens WHERE hash = ?1";

const CONTROLLER_BY_TOKEN: &str =
    "SELECT member, node, address FROM controllers WHERE join_token = ?1";

const ACCEPT_CONTROLLER_TOKEN: &str = "UPDATE tokens SET node = ?2 WHERE hash = ?1";

const INSERT_NODE: &str = "INSERT INTO nodes (id, role) VALUES (?1, ?2)";

const NEXT_MEMBER: &str = "SELECT COALESCE(MAX(member), 0) + 1 FROM controllers";

const INSERT_CONTROLLER: &str =
    "INSERT INTO controllers (member, node, address, api, join_token) VALUES (?1, ?2, ?3, ?4, ?5)";

const DELETE_EXPIRED_TOKENS: &str = "DELETE FROM tokens WHERE expires < ?1";

const COUNT_TOKENS: &str = "SELECT COUNT(*) FROM tokens";

const INSERT_TOKEN: &str = "INSERT INTO tokens (hash, role, expires) VALUES (?1, ?2, ?3)";

const ACCEPT_TOKEN: &str =
    "UPDATE tokens SET node = ?1, csr_hash = ?2, certificate = ?3 WHERE hash = ?4";

const NODE_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM nodes WHERE id = ?1)";

const COUNT_NODES: &str = "SELECT COUNT(*) FROM nodes";

const NODE_REVOKED: &str = "SELECT revoked FROM nodes WHERE id = ?1";

const MAX_TOKENS: u64 = 4096;

const MAX_NODES: u64 = 1024;

const MAX_TOKEN_TTL_SECONDS: u32 = 3600;

struct TokenRecord {
    role: Role,

    expires: UnixMillis,

    accepted: Option<Accepted>,
}

struct Accepted {
    node: NodeId,

    csr_hash: Option<ContentDigest>,

    certificate: Option<String>,
}

fn token_record(tx: &Transaction<'_>, hash: &ContentDigest) -> Result<Option<TokenRecord>> {
    Ok(records::row(tx, TOKEN_BY_HASH, [hash], |r| {
        let accepted = match r.get::<_, Option<NodeId>>(2)? {
            Some(node) => Some(Accepted {
                node,
                csr_hash: r.get(3)?,
                certificate: r.get(4)?,
            }),
            None => None,
        };
        Ok(TokenRecord {
            role: r.get(0)?,
            expires: r.get(1)?,
            accepted,
        })
    })?)
}

impl Registry {
    pub fn join_controller(
        &mut self,
        token: &str,
        node: NodeId,
        address: SocketAddr,
        api: Option<SocketAddr>,
        current: UnixMillis,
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

        match token_record(&tx, &hash)? {
            Some(TokenRecord {
                role: Role::Controller,
                expires,
                accepted: None,
            }) if expires > current => {}
            _ => {
                return Err(Error::denied(
                    "controller credential is invalid, expired, or used",
                ));
            }
        }

        records::execute(&tx, ACCEPT_CONTROLLER_TOKEN, params![hash, node])?;
        records::execute(&tx, INSERT_NODE, params![node, Role::Controller])?;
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

    pub fn token(&mut self, role: Role, ttl: u32, current: UnixMillis) -> Result<Grant> {
        if !(1..=MAX_TOKEN_TTL_SECONDS).contains(&ttl) {
            return Err(Error::invalid(format!(
                "enrollment TTL must be 1..={MAX_TOKEN_TTL_SECONDS} seconds"
            )));
        }

        let mut bytes = [0_u8; TOKEN_LENGTH / 2];
        aws_lc_rs::rand::fill(&mut bytes).map_err(|_| Error::internal("random source failed"))?;
        let token: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        let expires_at = current + Duration::from_secs(u64::from(ttl));
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXPIRED_TOKENS, [current - CERT_TTL])?;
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
            params![ContentDigest::of(token.as_bytes()), role, expires_at],
        )?;
        tx.commit()?;
        let mut cluster = self.identity.info.clone();
        cluster.controllers = self.controller_endpoints()?;
        Ok(Grant {
            cluster,
            role,
            expires_at,
            token,
        })
    }

    pub fn enroll(&mut self, request: &Enrollment, current: UnixMillis) -> Result<Certificate> {
        if request.cluster != self.identity.info.id || request.token.len() != TOKEN_LENGTH {
            return Err(Error::denied("enrollment cluster or credential is invalid"));
        }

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

        if current >= token.expires {
            return Err(Error::denied("enrollment credential has expired"));
        }

        let certificate = Self::issue_enrollment(&self.identity, &tx, request, current)?;
        let record = serde_json::to_string(&certificate)?;
        insert_certificate(
            &tx,
            &certificate,
            request.node,
            &Receipt::Join(hash.clone()),
            &csr,
            &record,
        )?;
        records::execute(&tx, ACCEPT_TOKEN, params![request.node, csr, record, hash])?;
        tx.commit()?;
        Ok(certificate)
    }

    fn issue_enrollment(
        identity: &Identity,
        tx: &Transaction<'_>,
        request: &Enrollment,
        current: UnixMillis,
    ) -> Result<Certificate> {
        let exists: bool = records::exists(tx, NODE_EXISTS, [request.node])?;
        if exists || request.node == identity.node {
            return Err(Error::conflict(
                "node identity is already owned by this cluster",
            ));
        }

        ensure_capacity(
            tx,
            COUNT_NODES,
            [],
            MAX_NODES,
            "cluster node identity capacity is full",
        )?;
        let certificate =
            capsid_identity::sign(identity, request.node, request.role, &request.csr, current)?;
        records::execute(tx, INSERT_NODE, params![request.node, request.role])?;
        Ok(certificate)
    }
}

fn replay_enrollment(
    tx: &Transaction<'_>,
    request: &Enrollment,
    csr: &ContentDigest,
    accepted: Accepted,
) -> Result<Certificate> {
    if accepted.node != request.node || accepted.csr_hash.as_ref() != Some(csr) {
        return Err(Error::denied(
            "enrollment credential was already consumed by another request",
        ));
    }

    let revoked: bool = records::one(tx, NODE_REVOKED, [accepted.node])?;
    if revoked {
        return Err(Error::denied("node enrollment was revoked"));
    }

    let certificate = accepted
        .certificate
        .ok_or_else(|| Error::internal("accepted enrollment receipt is incomplete"))?;
    Ok(serde_json::from_str(&certificate)?)
}
