use std::{
    iter,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use cell_model::NodeId;
use rusqlite::{Connection, OptionalExtension, params};

use super::{
    CERT_SECONDS, Certificate, Endpoint, Enrollment, Grant, Identity, MemberInfo, Renewal, Role,
    digest, pki, present,
};
use crate::{
    cluster::PeerDigest,
    error::{Error, Result},
    store::{FIRST_MEMBER, ReplicatedConnection, registry_path},
};

pub(crate) struct Registry<'a> {
    pub(crate) connection: ReplicatedConnection,
    pub(crate) identity: &'a Identity,
}

struct TokenRecord {
    role: String,
    expires: i64,
    node: Option<String>,
    csr_hash: Option<String>,
    certificate: Option<String>,
}

pub(crate) fn controllers(connection: &Connection) -> Result<Vec<Endpoint>> {
    let mut statement = connection.prepare("SELECT address FROM controllers ORDER BY member")?;
    let addresses = statement
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(addresses
        .iter()
        .filter_map(|address| address.parse::<SocketAddr>().ok())
        .filter_map(|address| Endpoint::try_from(address).ok())
        .collect())
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Worker => "worker",
        Role::Proxy => "proxy",
        Role::Controller => "controller",
    }
}

fn controller(directory: &Path) -> PathBuf {
    directory
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("controller.db")
}

impl<'a> Registry<'a> {
    pub fn initialize(directory: &Path, identity: &'a Identity) -> Result<()> {
        let mut connection = ReplicatedConnection::open_registry(&controller(directory))?;
        let existing = |connection: &ReplicatedConnection| -> Result<bool> {
            Ok(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM identity WHERE id=1)",
                [],
                |r| r.get(0),
            )?)
        };
        if !existing(&connection)? && !connection.leader() {
            // A joining controller receives the identity from the leader,
            // which needs this controller's listener running first.
            return Ok(());
        }

        if !existing(&connection)? {
            let tx = connection.write()?;
            tx.execute(
                "INSERT INTO identity VALUES(1,?1,?2)",
                params![
                    identity.info.id.to_string(),
                    digest(identity.info.ca_certificate.as_bytes())
                ],
            )?;
            tx.execute("INSERT OR IGNORE INTO controller_epoch VALUES(1,0)", [])?;
            // The bootstrapping controller is the group's first member.
            let node = identity.node.to_string();
            tx.execute(
                "INSERT INTO nodes(id,role) VALUES(?1,'controller')",
                [&node],
            )?;
            tx.execute(
                "INSERT INTO controllers(member,node,address) VALUES(?1,?2,?3)",
                params![
                    FIRST_MEMBER as i64,
                    node,
                    SocketAddr::from(identity.endpoint).to_string()
                ],
            )?;
            tx.commit()?;
        }
        Self::open(directory, identity).map(|_| ())
    }

    pub fn initialized(directory: &Path) -> Result<bool> {
        let path = registry_path(&controller(directory));
        if !present(&path)? {
            return Ok(false);
        }

        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='identity')",
            [],
            |r| r.get(0),
        )?;
        Ok(exists
            && connection.query_row("SELECT EXISTS(SELECT 1 FROM identity)", [], |r| r.get(0))?)
    }

    pub fn open(directory: &Path, identity: &'a Identity) -> Result<Self> {
        let connection = ReplicatedConnection::open_registry(&controller(directory))?;
        let (cluster, ca): (String, String) = connection
            .query_row("SELECT cluster,ca FROM identity WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?
            .ok_or_else(|| {
                Error::internal("cluster registry is missing; restore accepted enrollment history")
            })?;
        if cluster != identity.info.id.to_string()
            || ca != digest(identity.info.ca_certificate.as_bytes())
        {
            return Err(Error::internal(
                "cluster registry and signing identity do not match",
            ));
        }
        Ok(Self {
            connection,
            identity,
        })
    }

    pub fn join_controller(
        &mut self,
        token: &str,
        node: NodeId,
        address: SocketAddr,
        current: i64,
    ) -> Result<u64> {
        let hash = digest(token.as_bytes());
        let tx = self.connection.write()?;
        let retained: Option<(i64, String, String)> = tx
            .query_row(
                "SELECT member,node,address FROM controllers WHERE join_token=?1",
                [&hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((member, retained_node, retained_address)) = retained {
            if retained_node != node.to_string() || retained_address != address.to_string() {
                return Err(Error::denied(
                    "controller credential was already used by another node",
                ));
            }
            return Ok(member as u64);
        }

        let token: Option<(String, i64, Option<String>)> = tx
            .query_row(
                "SELECT role,expires,node FROM tokens WHERE hash=?1",
                [&hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        match token {
            Some((role, expires, None))
                if role == role_name(Role::Controller) && expires > current => {}
            _ => {
                return Err(Error::denied(
                    "controller credential is invalid, expired, or used",
                ));
            }
        }

        let node = node.to_string();
        tx.execute(
            "UPDATE tokens SET node=?2 WHERE hash=?1",
            params![hash, node],
        )?;
        tx.execute(
            "INSERT INTO nodes(id,role) VALUES(?1,'controller')",
            [&node],
        )?;
        let member: i64 = tx.query_row(
            "SELECT COALESCE(MAX(member),0)+1 FROM controllers",
            [],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO controllers(member,node,address,join_token) VALUES(?1,?2,?3,?4)",
            params![member, node, address.to_string(), hash],
        )?;
        tx.commit()?;
        Ok(member as u64)
    }

    pub fn controller_endpoints(&self) -> Result<Vec<Endpoint>> {
        let own = self.identity.endpoint;
        Ok(iter::once(own)
            .chain(
                controllers(&self.connection)?
                    .into_iter()
                    .filter(|endpoint| *endpoint != own),
            )
            .collect())
    }

    pub fn token(&mut self, role: Role, ttl: u32, current: i64) -> Result<Grant> {
        if !(1..=3600).contains(&ttl) {
            return Err(Error::internal("enrollment TTL must be 1..=3600 seconds"));
        }

        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let expires_at = current + i64::from(ttl);
        let tx = self.connection.write()?;
        tx.execute(
            "DELETE FROM tokens WHERE expires<?1",
            [current - CERT_SECONDS],
        )?;
        let count: u32 = tx.query_row("SELECT count(*) FROM tokens", [], |r| r.get(0))?;
        if count >= 4096 {
            return Err(Error::internal(
                "enrollment receipt capacity is full; retry after old certificates expire",
            ));
        }

        tx.execute(
            "INSERT INTO tokens(hash,role,expires) VALUES(?1,?2,?3)",
            params![digest(token.as_bytes()), role_name(role), expires_at],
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

    pub fn enroll(&mut self, request: &Enrollment, current: i64) -> Result<Certificate> {
        if request.cluster != self.identity.info.id || request.token.len() != 64 {
            return Err(Error::internal(
                "enrollment cluster or credential is invalid",
            ));
        }

        let tx = self.connection.write()?;
        let hash = digest(request.token.as_bytes());
        let token: Option<TokenRecord> = tx
            .query_row(
                "SELECT role,expires,node,csr_hash,certificate FROM tokens WHERE hash=?1",
                [&hash],
                |r| {
                    Ok(TokenRecord {
                        role: r.get(0)?,
                        expires: r.get(1)?,
                        node: r.get(2)?,
                        csr_hash: r.get(3)?,
                        certificate: r.get(4)?,
                    })
                },
            )
            .optional()?;
        let TokenRecord {
            role,
            expires: expiry,
            node,
            csr_hash,
            certificate,
        } = token.ok_or_else(|| Error::internal("enrollment credential is unknown"))?;
        if role != role_name(request.role) {
            return Err(Error::internal(
                "enrollment credential has a different role",
            ));
        }

        let csr = digest(&request.csr);
        if let Some(accepted_node) = node {
            if accepted_node != request.node.to_string()
                || csr_hash.as_deref() != Some(csr.as_str())
            {
                return Err(Error::internal(
                    "enrollment credential was already consumed by another request",
                ));
            }

            let revoked: bool = tx.query_row(
                "SELECT revoked FROM nodes WHERE id=?1",
                [accepted_node],
                |r| r.get(0),
            )?;
            if revoked {
                return Err(Error::internal("node enrollment was revoked"));
            }
            return Ok(serde_json::from_str(&certificate.ok_or_else(|| {
                Error::internal("accepted enrollment receipt is incomplete")
            })?)?);
        }

        if current >= expiry {
            return Err(Error::internal("enrollment credential has expired"));
        }

        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM nodes WHERE id=?1)",
            [request.node.to_string()],
            |r| r.get(0),
        )?;
        if exists || request.node == self.identity.node {
            return Err(Error::internal(
                "node identity is already owned by this cluster",
            ));
        }

        let count: u32 = tx.query_row("SELECT count(*) FROM nodes", [], |r| r.get(0))?;
        if count >= 1024 {
            return Err(Error::internal("cluster node identity capacity is full"));
        }

        let certificate = pki::sign(
            self.identity,
            request.node,
            request.role,
            &request.csr,
            current,
        )?;
        let record = serde_json::to_string(&certificate)?;
        tx.execute(
            "INSERT INTO nodes(id,role) VALUES(?1,?2)",
            params![request.node.to_string(), role],
        )?;
        tx.execute(
            "INSERT INTO certificates VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                certificate.member.certificate_sha256,
                request.node.to_string(),
                format!("join:{hash}"),
                csr,
                certificate.member.expires_at,
                record
            ],
        )?;
        tx.execute(
            "UPDATE tokens SET node=?1,csr_hash=?2,certificate=?3 WHERE hash=?4",
            params![request.node.to_string(), csr, record, hash],
        )?;
        tx.commit()?;
        Ok(certificate)
    }

    pub fn authenticate(&self, peer: &PeerDigest, current: i64) -> Result<MemberInfo> {
        authorize(&self.connection, peer, current)
    }

    pub fn authenticate_proxy(&self, peer: &PeerDigest, current: i64) -> Result<MemberInfo> {
        authorize_proxy(&self.connection, peer, current)
    }

    pub fn renew(
        &mut self,
        peer: &PeerDigest,
        request: &Renewal,
        current: i64,
    ) -> Result<Certificate> {
        self.renew_as(peer, request, current, Role::Worker)
    }

    pub fn renew_as(
        &mut self,
        peer: &PeerDigest,
        request: &Renewal,
        current: i64,
        role: Role,
    ) -> Result<Certificate> {
        let tx = self.connection.write()?;
        let member = authorize_role(&tx, peer, current, role)?;
        let receipt = format!("renew:{}", request.request_id);
        let csr_hash = digest(&request.csr);
        let accepted: Option<(String, String, String)> = tx
            .query_row(
                "SELECT node,csr_hash,record FROM certificates WHERE receipt=?1",
                [&receipt],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((node, csr, record)) = accepted {
            if node != member.node.to_string() || csr != csr_hash {
                return Err(Error::internal(
                    "renewal request identity conflicts with its accepted receipt",
                ));
            }
            return Ok(serde_json::from_str(&record)?);
        }

        tx.execute("DELETE FROM certificates WHERE expires<=?1", [current])?;
        let count: u32 = tx.query_row(
            "SELECT count(*) FROM certificates WHERE node=?1",
            [member.node.to_string()],
            |r| r.get(0),
        )?;
        if count >= 64 {
            return Err(Error::internal(
                "node certificate renewal capacity is full until old certificates expire",
            ));
        }

        let certificate = pki::sign(
            self.identity,
            member.node,
            member.role,
            &request.csr,
            current,
        )?;
        tx.execute(
            "INSERT INTO certificates VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                certificate.member.certificate_sha256,
                member.node.to_string(),
                receipt,
                csr_hash,
                certificate.member.expires_at,
                serde_json::to_string(&certificate)?
            ],
        )?;
        tx.commit()?;
        Ok(certificate)
    }

    pub fn revoke(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        if tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node.to_string()])? == 0 {
            return Err(Error::internal("cluster node is unknown"));
        }
        Ok(tx.commit()?)
    }

    pub fn remove_controller(&mut self, member: u64) -> Result<()> {
        let tx = self.connection.write()?;
        let member = i64::try_from(member)?;
        let node: Option<String> = tx
            .query_row(
                "SELECT node FROM controllers WHERE member=?1",
                [member],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(node) = node {
            tx.execute("DELETE FROM controllers WHERE member=?1", [member])?;
            tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node])?;
        }
        Ok(tx.commit()?)
    }

    pub fn controller_revoked(&self, node: NodeId) -> Result<bool> {
        Ok(self
            .connection
            .query_row(
                "SELECT revoked FROM nodes WHERE id=?1 AND role='controller'",
                [node.to_string()],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false))
    }
}

pub(crate) fn authorize(
    connection: &Connection,
    peer: &PeerDigest,
    current: i64,
) -> Result<MemberInfo> {
    authorize_role(connection, peer, current, Role::Worker)
}

pub(crate) fn authorize_proxy(
    connection: &Connection,
    peer: &PeerDigest,
    current: i64,
) -> Result<MemberInfo> {
    authorize_role(connection, peer, current, Role::Proxy)
}

fn authorize_role(
    connection: &Connection,
    peer: &PeerDigest,
    current: i64,
    role: Role,
) -> Result<MemberInfo> {
    let record: Option<String> = connection
        .query_row(
            "SELECT c.record FROM certificates c JOIN nodes n ON n.id=c.node WHERE
        c.hash=?1 AND c.expires>?2 AND n.revoked=0 AND n.role=?3",
            params![peer, current, role_name(role)],
            |r| r.get(0),
        )
        .optional()?;
    let certificate: Certificate = serde_json::from_str(&record.ok_or_else(|| {
        Error::denied(format!(
            "{} identity is unknown, expired, or revoked",
            role_name(role)
        ))
    })?)?;
    Ok(certificate.member)
}
