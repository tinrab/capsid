//! Single-use enrollment and certificate authorization share SQLite transactions.

use super::{
    CERT_SECONDS, Certificate, Endpoint, Enrollment, Grant, Identity, MemberInfo, Renewal, Role,
    digest, pki, present,
};
use crate::{
    domain::NodeId,
    store::{FIRST_MEMBER, Replicated, registry_path},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{
    error::Error,
    io, iter,
    net::SocketAddr,
    path::{Path, PathBuf},
};

pub(super) struct Registry<'a> {
    pub(super) connection: Replicated,
    pub(super) identity: &'a Identity,
}

struct TokenRecord {
    role: String,
    expires: i64,
    node: Option<String>,
    csr_hash: Option<String>,
    certificate: Option<String>,
}

/// Every controller's TCP endpoint, in member order.
pub(super) fn controllers(connection: &Connection) -> io::Result<Vec<Endpoint>> {
    let mut statement = connection
        .prepare("SELECT address FROM controllers ORDER BY member")
        .map_err(error)?;
    let addresses = statement
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(error)?;
    Ok(addresses
        .iter()
        .filter_map(|address| address.parse::<SocketAddr>().ok())
        .filter_map(|address| Endpoint::try_from(address).ok())
        .collect())
}

fn error(e: impl Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(e)
}
fn role_name(role: Role) -> &'static str {
    match role {
        Role::Worker => "worker",
        Role::Proxy => "proxy",
        Role::Controller => "controller",
    }
}

/// Controller database of the root that holds a `cluster` directory.
fn controller(directory: &Path) -> PathBuf {
    directory
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("controller.db")
}

impl<'a> Registry<'a> {
    /// Record the cluster identity in the replicated registry once.
    pub fn initialize(directory: &Path, identity: &'a Identity) -> io::Result<()> {
        let mut connection = Replicated::open_registry(&controller(directory)).map_err(error)?;
        let existing = |connection: &Replicated| -> io::Result<bool> {
            connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM identity WHERE id=1)",
                    [],
                    |r| r.get(0),
                )
                .map_err(error)
        };
        if !existing(&connection)? && !connection.leader() {
            // A joining controller receives the identity from the leader,
            // which needs this controller's listener running first.
            return Ok(());
        }
        if !existing(&connection)? {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(error)?;
            tx.execute(
                "INSERT INTO identity VALUES(1,?1,?2)",
                params![
                    identity.info.id.to_string(),
                    digest(identity.info.ca_certificate.as_bytes())
                ],
            )
            .map_err(error)?;
            tx.execute("INSERT OR IGNORE INTO controller_epoch VALUES(1,0)", [])
                .map_err(error)?;
            // The bootstrapping controller is the group's first member.
            let node = identity.node.to_string();
            tx.execute(
                "INSERT INTO nodes(id,role) VALUES(?1,'controller')",
                [&node],
            )
            .map_err(error)?;
            tx.execute(
                "INSERT INTO controllers(member,node,address) VALUES(?1,?2,?3)",
                params![
                    FIRST_MEMBER as i64,
                    node,
                    SocketAddr::from(identity.endpoint).to_string()
                ],
            )
            .map_err(error)?;
            tx.commit().map_err(error)?;
        }
        Self::open(directory, identity).map(|_| ())
    }

    /// Whether the registry already holds a cluster identity, read without
    /// starting the controller group.
    pub fn initialized(directory: &Path) -> io::Result<bool> {
        let path = registry_path(&controller(directory));
        if !present(&path)? {
            return Ok(false);
        }
        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(error)?;
        let exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='identity')",
                [],
                |r| r.get(0),
            )
            .map_err(error)?;
        Ok(exists
            && connection
                .query_row("SELECT EXISTS(SELECT 1 FROM identity)", [], |r| r.get(0))
                .map_err(error)?)
    }

    pub fn open(directory: &Path, identity: &'a Identity) -> io::Result<Self> {
        let connection = Replicated::open_registry(&controller(directory)).map_err(error)?;
        let (cluster, ca): (String, String) = connection
            .query_row("SELECT cluster,ca FROM identity WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()
            .map_err(error)?
            .ok_or_else(|| {
                io::Error::other("cluster registry is missing; restore accepted enrollment history")
            })?;
        if cluster != identity.info.id.to_string()
            || ca != digest(identity.info.ca_certificate.as_bytes())
        {
            return Err(io::Error::other(
                "cluster registry and signing identity do not match",
            ));
        }
        Ok(Self {
            connection,
            identity,
        })
    }

    /// Consume a controller token and register `node` as a new member at
    /// `address`. A retry with the same token, node, and address returns the
    /// same member.
    pub fn join_controller(
        &mut self,
        token: &str,
        node: NodeId,
        address: SocketAddr,
        current: i64,
    ) -> io::Result<u64> {
        let hash = digest(token.as_bytes());
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        let retained: Option<(i64, String, String)> = tx
            .query_row(
                "SELECT member,node,address FROM controllers WHERE join_token=?1",
                [&hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(error)?;
        if let Some((member, retained_node, retained_address)) = retained {
            if retained_node != node.to_string() || retained_address != address.to_string() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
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
            .optional()
            .map_err(error)?;
        match token {
            Some((role, expires, None))
                if role == role_name(Role::Controller) && expires > current => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "controller credential is invalid, expired, or used",
                ));
            }
        }
        let node = node.to_string();
        tx.execute(
            "UPDATE tokens SET node=?2 WHERE hash=?1",
            params![hash, node],
        )
        .map_err(error)?;
        tx.execute(
            "INSERT INTO nodes(id,role) VALUES(?1,'controller')",
            [&node],
        )
        .map_err(error)?;
        let member: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(member),0)+1 FROM controllers",
                [],
                |r| r.get(0),
            )
            .map_err(error)?;
        tx.execute(
            "INSERT INTO controllers(member,node,address,join_token) VALUES(?1,?2,?3,?4)",
            params![member, node, address.to_string(), hash],
        )
        .map_err(error)?;
        tx.commit().map_err(error)?;
        Ok(member as u64)
    }

    /// Endpoints of every controller except the one in this identity.
    /// Every controller's endpoint, this controller's first.
    pub fn controller_endpoints(&self) -> io::Result<Vec<Endpoint>> {
        let own = self.identity.endpoint;
        Ok(iter::once(own)
            .chain(
                controllers(&self.connection)?
                    .into_iter()
                    .filter(|endpoint| *endpoint != own),
            )
            .collect())
    }

    pub fn token(&mut self, role: Role, ttl: u32, current: i64) -> io::Result<Grant> {
        if !(1..=3600).contains(&ttl) {
            return Err(io::Error::other("enrollment TTL must be 1..=3600 seconds"));
        }
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let expires_at = current + i64::from(ttl);
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        tx.execute(
            "DELETE FROM tokens WHERE expires<?1",
            [current - CERT_SECONDS],
        )
        .map_err(error)?;
        let count: u32 = tx
            .query_row("SELECT count(*) FROM tokens", [], |r| r.get(0))
            .map_err(error)?;
        if count >= 4096 {
            return Err(io::Error::other(
                "enrollment receipt capacity is full; retry after old certificates expire",
            ));
        }
        tx.execute(
            "INSERT INTO tokens(hash,role,expires) VALUES(?1,?2,?3)",
            params![digest(token.as_bytes()), role_name(role), expires_at],
        )
        .map_err(error)?;
        tx.commit().map_err(error)?;
        let mut cluster = self.identity.info.clone();
        cluster.controllers = self.controller_endpoints()?;
        Ok(Grant {
            cluster,
            role,
            expires_at,
            token,
        })
    }

    pub fn enroll(&mut self, request: &Enrollment, current: i64) -> io::Result<Certificate> {
        if request.cluster != self.identity.info.id || request.token.len() != 64 {
            return Err(io::Error::other(
                "enrollment cluster or credential is invalid",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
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
            .optional()
            .map_err(error)?;
        let TokenRecord {
            role,
            expires: expiry,
            node,
            csr_hash,
            certificate,
        } = token.ok_or_else(|| io::Error::other("enrollment credential is unknown"))?;
        if role != role_name(request.role) {
            return Err(io::Error::other(
                "enrollment credential has a different role",
            ));
        }
        let csr = digest(&request.csr);
        if let Some(accepted_node) = node {
            if accepted_node != request.node.to_string()
                || csr_hash.as_deref() != Some(csr.as_str())
            {
                return Err(io::Error::other(
                    "enrollment credential was already consumed by another request",
                ));
            }
            let revoked: bool = tx
                .query_row(
                    "SELECT revoked FROM nodes WHERE id=?1",
                    [accepted_node],
                    |r| r.get(0),
                )
                .map_err(error)?;
            if revoked {
                return Err(io::Error::other("node enrollment was revoked"));
            }
            return serde_json::from_str(
                &certificate
                    .ok_or_else(|| io::Error::other("accepted enrollment receipt is incomplete"))?,
            )
            .map_err(error);
        }
        if current >= expiry {
            return Err(io::Error::other("enrollment credential has expired"));
        }
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM nodes WHERE id=?1)",
                [request.node.to_string()],
                |r| r.get(0),
            )
            .map_err(error)?;
        if exists || request.node == self.identity.node {
            return Err(io::Error::other(
                "node identity is already owned by this cluster",
            ));
        }
        let count: u32 = tx
            .query_row("SELECT count(*) FROM nodes", [], |r| r.get(0))
            .map_err(error)?;
        if count >= 1024 {
            return Err(io::Error::other("cluster node identity capacity is full"));
        }
        let certificate = pki::sign(
            self.identity,
            request.node,
            request.role,
            &request.csr,
            current,
        )?;
        let record = serde_json::to_string(&certificate).map_err(error)?;
        tx.execute(
            "INSERT INTO nodes(id,role) VALUES(?1,?2)",
            params![request.node.to_string(), role],
        )
        .map_err(error)?;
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
        )
        .map_err(error)?;
        tx.execute(
            "UPDATE tokens SET node=?1,csr_hash=?2,certificate=?3 WHERE hash=?4",
            params![request.node.to_string(), csr, record, hash],
        )
        .map_err(error)?;
        tx.commit().map_err(error)?;
        Ok(certificate)
    }

    pub fn authenticate(&self, peer: &str, current: i64) -> io::Result<MemberInfo> {
        authorize(&self.connection, peer, current)
    }

    pub fn authenticate_proxy(&self, peer: &str, current: i64) -> io::Result<MemberInfo> {
        authorize_proxy(&self.connection, peer, current)
    }

    pub fn renew(
        &mut self,
        peer: &str,
        request: &Renewal,
        current: i64,
    ) -> io::Result<Certificate> {
        self.renew_as(peer, request, current, Role::Worker)
    }

    pub fn renew_as(
        &mut self,
        peer: &str,
        request: &Renewal,
        current: i64,
        role: Role,
    ) -> io::Result<Certificate> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        let member = authorize_role(&tx, peer, current, role)?;
        let receipt = format!("renew:{}", request.request_id);
        let csr_hash = digest(&request.csr);
        let accepted: Option<(String, String, String)> = tx
            .query_row(
                "SELECT node,csr_hash,record FROM certificates WHERE receipt=?1",
                [&receipt],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(error)?;
        if let Some((node, csr, record)) = accepted {
            if node != member.node.to_string() || csr != csr_hash {
                return Err(io::Error::other(
                    "renewal request identity conflicts with its accepted receipt",
                ));
            }
            return serde_json::from_str(&record).map_err(error);
        }
        tx.execute("DELETE FROM certificates WHERE expires<=?1", [current])
            .map_err(error)?;
        let count: u32 = tx
            .query_row(
                "SELECT count(*) FROM certificates WHERE node=?1",
                [member.node.to_string()],
                |r| r.get(0),
            )
            .map_err(error)?;
        if count >= 64 {
            return Err(io::Error::other(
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
                serde_json::to_string(&certificate).map_err(error)?
            ],
        )
        .map_err(error)?;
        tx.commit().map_err(error)?;
        Ok(certificate)
    }

    pub fn revoke(&mut self, node: NodeId) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        if tx
            .execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node.to_string()])
            .map_err(error)?
            == 0
        {
            return Err(io::Error::other("cluster node is unknown"));
        }
        tx.commit().map_err(error)
    }

    /// Forget a controller removed from the group: nodes stop trying its
    /// endpoint, and its node is revoked. Repeating this changes nothing.
    pub fn remove_controller(&mut self, member: u64) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        let member = i64::try_from(member).map_err(error)?;
        let node: Option<String> = tx
            .query_row(
                "SELECT node FROM controllers WHERE member=?1",
                [member],
                |r| r.get(0),
            )
            .optional()
            .map_err(error)?;
        if let Some(node) = node {
            tx.execute("DELETE FROM controllers WHERE member=?1", [member])
                .map_err(error)?;
            tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node])
                .map_err(error)?;
        }
        tx.commit().map_err(error)
    }

    /// Whether `node` is a controller that was removed and revoked.
    pub fn controller_revoked(&self, node: NodeId) -> io::Result<bool> {
        Ok(self
            .connection
            .query_row(
                "SELECT revoked FROM nodes WHERE id=?1 AND role='controller'",
                [node.to_string()],
                |r| r.get::<_, bool>(0),
            )
            .optional()
            .map_err(error)?
            .unwrap_or(false))
    }
}

pub(super) fn authorize(
    connection: &Connection,
    peer: &str,
    current: i64,
) -> io::Result<MemberInfo> {
    authorize_role(connection, peer, current, Role::Worker)
}

pub(super) fn authorize_proxy(
    connection: &Connection,
    peer: &str,
    current: i64,
) -> io::Result<MemberInfo> {
    authorize_role(connection, peer, current, Role::Proxy)
}

fn authorize_role(
    connection: &Connection,
    peer: &str,
    current: i64,
    role: Role,
) -> io::Result<MemberInfo> {
    let record: Option<String> = connection
        .query_row(
            "SELECT c.record FROM certificates c JOIN nodes n ON n.id=c.node WHERE
        c.hash=?1 AND c.expires>?2 AND n.revoked=0 AND n.role=?3",
            params![peer, current, role_name(role)],
            |r| r.get(0),
        )
        .optional()
        .map_err(error)?;
    let certificate: Certificate = serde_json::from_str(&record.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{} identity is unknown, expired, or revoked",
                role_name(role)
            ),
        )
    })?)
    .map_err(error)?;
    Ok(certificate.member)
}
