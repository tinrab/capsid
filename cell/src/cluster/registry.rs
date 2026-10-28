//! Single-use enrollment and certificate authorization share SQLite transactions.

use super::{
    CERT_SECONDS, Certificate, Enrollment, Grant, Identity, MemberInfo, Renewal, Role, digest, pki,
    present,
};
use crate::domain::NodeId;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{fs, io, os::unix::fs::PermissionsExt, path::Path};

pub(super) struct Registry<'a> {
    pub(super) connection: Connection,
    pub(super) identity: &'a Identity,
}

struct TokenRecord {
    role: String,
    expires: i64,
    node: Option<String>,
    csr_hash: Option<String>,
    certificate: Option<String>,
}

fn error(e: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(e)
}
fn role_name(role: Role) -> &'static str {
    match role {
        Role::Worker => "worker",
        Role::Proxy => "proxy",
    }
}

impl<'a> Registry<'a> {
    pub fn initialize(directory: &Path, identity: &'a Identity) -> io::Result<()> {
        let path = directory.join("registry.db");
        if present(&path)? {
            if !fs::symlink_metadata(&path)?.file_type().is_file() {
                return Err(io::Error::other("cluster registry must be a regular file"));
            }
            let connection =
                Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
                    .map_err(error)?;
            let version: u32 = connection
                .pragma_query_value(None, "user_version", |r| r.get(0))
                .map_err(error)?;
            if version != 0 {
                return Self::open(directory, identity).map(|_| ());
            }
            let tables: u32 = connection
                .query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE type='table'",
                    [],
                    |r| r.get(0),
                )
                .map_err(error)?;
            if tables != 0 {
                return Err(io::Error::other(
                    "incomplete cluster registry contains unrecognized history",
                ));
            }
        }
        let mut connection = Connection::open(&path).map_err(error)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(error)?;
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(error)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        tx.execute_batch("CREATE TABLE identity(id INTEGER PRIMARY KEY CHECK(id=1),cluster TEXT NOT NULL,ca TEXT NOT NULL);
            CREATE TABLE tokens(hash TEXT PRIMARY KEY,role TEXT NOT NULL,expires INTEGER NOT NULL,node TEXT,csr_hash TEXT,certificate TEXT);
            CREATE TABLE nodes(id TEXT PRIMARY KEY,role TEXT NOT NULL,revoked INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE certificates(hash TEXT PRIMARY KEY,node TEXT NOT NULL,receipt TEXT UNIQUE NOT NULL,csr_hash TEXT NOT NULL,expires INTEGER NOT NULL,record TEXT NOT NULL);
            PRAGMA user_version=1;").map_err(error)?;
        tx.execute(
            "INSERT INTO identity VALUES(1,?1,?2)",
            params![
                identity.info.id.to_string(),
                digest(identity.info.ca_certificate.as_bytes())
            ],
        )
        .map_err(error)?;
        tx.commit().map_err(error)?;
        fs::File::open(directory)?.sync_all()?;
        // Publish the signing identity only after its registry is fully migrated.
        Self::open(directory, identity).map(|_| ())
    }

    pub fn open(directory: &Path, identity: &'a Identity) -> io::Result<Self> {
        let path = directory.join("registry.db");
        let metadata = fs::symlink_metadata(&path).map_err(|_| {
            io::Error::other("cluster registry is missing; restore accepted enrollment history")
        })?;
        if !metadata.file_type().is_file() {
            return Err(io::Error::other("cluster registry must be a regular file"));
        }
        let mut connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
                .map_err(error)?;
        connection
            .busy_timeout(std::time::Duration::from_secs(5))
            .map_err(error)?;
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(error)?;
        let version: u32 = connection
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(error)?;
        if !(1..=super::REGISTRY_SCHEMA_VERSION).contains(&version) {
            return Err(io::Error::other("unsupported cluster registry schema"));
        }
        let (cluster, ca): (String, String) = connection
            .query_row("SELECT cluster,ca FROM identity WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .map_err(error)?;
        if cluster != identity.info.id.to_string()
            || ca != digest(identity.info.ca_certificate.as_bytes())
        {
            return Err(io::Error::other(
                "cluster registry and signing identity do not match",
            ));
        }
        if version < super::REGISTRY_SCHEMA_VERSION {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(error)?;
            // Another opener may have completed migration while we waited for its lock.
            let version: u32 = tx
                .pragma_query_value(None, "user_version", |r| r.get(0))
                .map_err(error)?;
            if !(1..=super::REGISTRY_SCHEMA_VERSION).contains(&version) {
                return Err(io::Error::other("unsupported cluster registry schema"));
            }
            if version == 1 {
                tx.execute_batch("
                CREATE TABLE controller_epoch(id INTEGER PRIMARY KEY CHECK(id=1),generation INTEGER NOT NULL CHECK(generation>=0));
                INSERT INTO controller_epoch VALUES(1,0);
                CREATE TABLE worker_sessions(node TEXT PRIMARY KEY,record TEXT NOT NULL);
                PRAGMA user_version=2;").map_err(error)?;
            }
            if version < 3 {
                tx.execute_batch("
                CREATE TABLE credential_recoveries(request TEXT PRIMARY KEY,node TEXT NOT NULL,csr_hash TEXT NOT NULL,record TEXT NOT NULL);
                PRAGMA user_version=3;").map_err(error)?;
            }
            if version < 4 {
                tx.pragma_update(None, "user_version", 4).map_err(error)?;
            }
            if version < 5 {
                tx.execute_batch("
                CREATE TABLE proxy_routes(node TEXT PRIMARY KEY,workload TEXT NOT NULL,record TEXT NOT NULL);
                CREATE INDEX proxy_route_workload ON proxy_routes(workload);
                PRAGMA user_version=5;").map_err(error)?;
            }
            if version < 6 {
                tx.execute_batch("
                CREATE TABLE proxy_fences(node TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL);
                PRAGMA user_version=6;").map_err(error)?;
            }
            if version < 7 {
                tx.execute_batch("CREATE TABLE proxy_relays(node TEXT PRIMARY KEY,record TEXT NOT NULL); PRAGMA user_version=7;").map_err(error)?;
            }
            if version < 8 {
                tx.execute_batch("CREATE TABLE peer_bindings(node TEXT PRIMARY KEY,peer TEXT NOT NULL UNIQUE,record TEXT NOT NULL);
                    CREATE TABLE peer_binding_receipts(request TEXT PRIMARY KEY,node TEXT NOT NULL,hash TEXT NOT NULL,expires INTEGER NOT NULL,record TEXT NOT NULL);
                    CREATE TABLE retired_peer_keys(peer TEXT PRIMARY KEY,node TEXT NOT NULL);
                    PRAGMA user_version=8;").map_err(error)?;
            }
            tx.commit().map_err(error)?;
        }
        Ok(Self {
            connection,
            identity,
        })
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
        Ok(Grant {
            cluster: self.identity.info.clone(),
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
        if exists || request.node == self.identity.info.controller_node {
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
        if self
            .connection
            .execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node.to_string()])
            .map_err(error)?
            == 0
        {
            return Err(io::Error::other("cluster node is unknown"));
        }
        Ok(())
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
    let record:Option<String>=connection.query_row("SELECT c.record FROM certificates c JOIN nodes n ON n.id=c.node WHERE c.hash=?1 AND c.expires>?2 AND n.revoked=0 AND n.role=?3",params![peer,current,role_name(role)],|r|r.get(0)).optional().map_err(error)?;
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
