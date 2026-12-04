use std::{net::SocketAddr, time::Duration};

use capsid_cluster_protocol::{Enrollment, Grant, TOKEN_LENGTH};
use capsid_error::{Error, Result};
use capsid_identity::{CERT_TTL, Certificate, Identity};
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{OptionalExtension, Transaction, params};

use crate::{
    Registry,
    certificates::{Receipt, insert_certificate},
    ensure_capacity,
};

const MAX_TOKENS: u32 = 4096;

const MAX_NODES: u32 = 1024;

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
    Ok(tx
        .query_row(
            "SELECT role,expires,node,csr_hash,certificate FROM tokens WHERE hash=?1",
            [hash],
            |r| {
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
            },
        )
        .optional()?)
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
        let retained: Option<(i64, NodeId, String)> = tx
            .query_row(
                "SELECT member,node,address FROM controllers WHERE join_token=?1",
                [&hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((member, retained_node, retained_address)) = retained {
            if retained_node != node || retained_address != address.to_string() {
                return Err(Error::denied(
                    "controller credential was already used by another node",
                ));
            }
            return Ok(member as u64);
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

        tx.execute(
            "UPDATE tokens SET node=?2 WHERE hash=?1",
            params![hash, node],
        )?;
        tx.execute(
            "INSERT INTO nodes(id,role) VALUES(?1,?2)",
            params![node, Role::Controller],
        )?;
        let member: i64 = tx.query_row(
            "SELECT COALESCE(MAX(member),0)+1 FROM controllers",
            [],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO controllers(member,node,address,api,join_token) VALUES(?1,?2,?3,?4,?5)",
            params![
                member,
                node,
                address.to_string(),
                api.map(|api| api.to_string()),
                hash
            ],
        )?;
        tx.commit()?;
        Ok(member as u64)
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
        tx.execute("DELETE FROM tokens WHERE expires<?1", [current - CERT_TTL])?;
        ensure_capacity(
            &tx,
            "SELECT count(*) FROM tokens",
            [],
            MAX_TOKENS,
            "enrollment receipt capacity is full; retry after old certificates expire",
        )?;
        tx.execute(
            "INSERT INTO tokens(hash,role,expires) VALUES(?1,?2,?3)",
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
        tx.execute(
            "UPDATE tokens SET node=?1,csr_hash=?2,certificate=?3 WHERE hash=?4",
            params![request.node, csr, record, hash],
        )?;
        tx.commit()?;
        Ok(certificate)
    }

    fn issue_enrollment(
        identity: &Identity,
        tx: &Transaction<'_>,
        request: &Enrollment,
        current: UnixMillis,
    ) -> Result<Certificate> {
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM nodes WHERE id=?1)",
            [request.node],
            |r| r.get(0),
        )?;
        if exists || request.node == identity.node {
            return Err(Error::conflict(
                "node identity is already owned by this cluster",
            ));
        }

        ensure_capacity(
            tx,
            "SELECT count(*) FROM nodes",
            [],
            MAX_NODES,
            "cluster node identity capacity is full",
        )?;
        let certificate =
            capsid_identity::sign(identity, request.node, request.role, &request.csr, current)?;
        tx.execute(
            "INSERT INTO nodes(id,role) VALUES(?1,?2)",
            params![request.node, request.role],
        )?;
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

    let revoked: bool = tx.query_row(
        "SELECT revoked FROM nodes WHERE id=?1",
        [accepted.node],
        |r| r.get(0),
    )?;
    if revoked {
        return Err(Error::denied("node enrollment was revoked"));
    }

    let certificate = accepted
        .certificate
        .ok_or_else(|| Error::internal("accepted enrollment receipt is incomplete"))?;
    Ok(serde_json::from_str(&certificate)?)
}
