use capsid_cluster_protocol::Renewal;
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::{Certificate, MemberInfo, PeerDigest};
use capsid_model::{NodeId, RequestId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, ToSql, params, types::ToSqlOutput};

use crate::{Registry, ensure_capacity};

const INSERT_CERTIFICATE: &str =
    "INSERT INTO certificates (sha256, node, role, receipt, csr_sha256, expires_at, record)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const LIVE_CERTIFICATE_BY_SHA256: &str =
    "SELECT c.record FROM certificates c JOIN nodes n ON n.id = c.node AND n.role = c.role WHERE
        c.sha256 = ?1 AND c.expires_at > ?2 AND n.revoked = 0 AND n.role = ?3";

const FORGOTTEN_BY_SHA256: &str =
    "SELECT n.forgotten FROM certificates c JOIN nodes n ON n.id = c.node AND n.role = c.role
        WHERE c.sha256 = ?1";

const CERTIFICATE_BY_RECEIPT: &str =
    "SELECT node, csr_sha256, record FROM certificates WHERE receipt = ?1";

pub(crate) const DELETE_MEMBER_CERTIFICATES: &str =
    "DELETE FROM certificates WHERE node = ?1 AND role = ?2";

const DELETE_EXPIRED_CERTIFICATES: &str = "DELETE FROM certificates WHERE expires_at <= ?1";

const COUNT_CERTIFICATES_BY_NODE: &str = "SELECT COUNT(*) FROM certificates WHERE node = ?1";

const MAX_CERTIFICATES_PER_NODE: u64 = 64;

pub(crate) enum Receipt {
    Join(ContentDigest),
    Renew(RequestId),
    Recover(RequestId),
    Host(ContentDigest),
}

impl ToSql for Receipt {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(match self {
            Self::Join(token) => format!("join:{token}"),
            Self::Renew(request) => format!("renew:{request}"),
            Self::Recover(request) => format!("recover:{request}"),
            Self::Host(csr) => format!("host:{csr}"),
        }))
    }
}

pub(crate) fn insert_certificate(
    connection: &Connection,
    certificate: &Certificate,
    node: NodeId,
    receipt: &Receipt,
    csr_sha256: &ContentDigest,
    record: &str,
) -> Result<()> {
    records::execute(
        connection,
        INSERT_CERTIFICATE,
        params![
            certificate.member.certificate_sha256,
            node,
            certificate.member.role,
            receipt,
            csr_sha256,
            certificate.member.expires_at,
            record
        ],
    )?;
    Ok(())
}

struct AcceptedRenewal {
    node: NodeId,

    csr_sha256: ContentDigest,

    record: String,
}

pub fn authorize(
    connection: &Connection,
    peer: &PeerDigest,
    now: UnixMillis,
    role: Role,
) -> Result<MemberInfo> {
    let certificate: Option<Certificate> = records::get(
        connection,
        LIVE_CERTIFICATE_BY_SHA256,
        params![peer, now, role],
    )?;
    match certificate {
        Some(certificate) => Ok(certificate.member),
        None => Err(denial(connection, peer, role)?),
    }
}

// A worker the operator forgot keeps its old state; it learns that it must be
// wiped rather than wait for a revocation that will not be lifted.
fn denial(connection: &Connection, peer: &PeerDigest, role: Role) -> Result<Error> {
    let forgotten: Option<bool> = records::value(connection, FORGOTTEN_BY_SHA256, [peer])?;
    Ok(if forgotten == Some(true) {
        Error::denied(
            "this worker was forgotten as lost; wipe its state directory and enroll it again with a new token",
        )
    } else {
        Error::denied(format!("{role} identity is unknown, expired, or revoked"))
    })
}

impl Registry {
    pub fn authorize(&self, peer: &PeerDigest, now: UnixMillis, role: Role) -> Result<MemberInfo> {
        authorize(&self.connection, peer, now, role)
    }

    pub fn renew(
        &mut self,
        peer: &PeerDigest,
        request: &Renewal,
        now: UnixMillis,
        role: Role,
    ) -> Result<Certificate> {
        let ttl = self.certificate_ttl();
        let tx = self.connection.write()?;
        let member = authorize(&tx, peer, now, role)?;
        let receipt = Receipt::Renew(request.request_id);
        let csr_sha256 = ContentDigest::of(&request.csr);
        let accepted: Option<AcceptedRenewal> =
            records::row(&tx, CERTIFICATE_BY_RECEIPT, [&receipt], |r| {
                Ok(AcceptedRenewal {
                    node: r.get(0)?,
                    csr_sha256: r.get(1)?,
                    record: r.get(2)?,
                })
            })?;
        if let Some(accepted) = accepted {
            if accepted.node != member.node || accepted.csr_sha256 != csr_sha256 {
                return Err(Error::conflict(
                    "renewal request identity conflicts with its accepted receipt",
                ));
            }
            return Ok(records::decode(&accepted.record)?);
        }

        records::execute(&tx, DELETE_EXPIRED_CERTIFICATES, [now])?;
        ensure_capacity(
            &tx,
            COUNT_CERTIFICATES_BY_NODE,
            [member.node],
            MAX_CERTIFICATES_PER_NODE,
            "node certificate renewal capacity is full until old certificates expire",
        )?;
        let certificate = capsid_identity::sign(
            &self.identity,
            member.node,
            member.role,
            &request.csr,
            now,
            ttl,
        )?;
        insert_certificate(
            &tx,
            &certificate,
            member.node,
            &receipt,
            &csr_sha256,
            &records::encode(&certificate)?,
        )?;
        tx.commit()?;
        Ok(certificate)
    }
}
