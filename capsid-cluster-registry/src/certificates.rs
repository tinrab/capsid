use capsid_cluster_protocol::Renewal;
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::{Certificate, Certified, MemberInfo, PeerDigest, whole_seconds};
use capsid_model::{NodeId, RequestId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, ToSql, params, types::ToSqlOutput};

use crate::{Registry, ensure_capacity};

const INSERT_CERTIFICATE: &str =
    "INSERT INTO certificates (sha256, node, role, receipt, csr_sha256, expires_at, record)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const LIVE_CERTIFICATE_BY_SHA256: &str =
    "SELECT c.record FROM certificates c JOIN nodes n ON n.id = c.node AND n.role = c.role WHERE
        c.sha256 = ?1 AND c.expires_at > ?2 AND n.revoked_at IS NULL AND n.role = ?3";

const FORGOTTEN_BY_SHA256: &str =
    "SELECT n.forgotten FROM certificates c JOIN nodes n ON n.id = c.node AND n.role = c.role
        WHERE c.sha256 = ?1";

const CERTIFICATE_BY_RECEIPT: &str =
    "SELECT node, csr_sha256, record FROM certificates WHERE receipt = ?1";

const CERTIFICATE_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM certificates WHERE sha256 = ?1)";

const TAKE_IN_CERTIFICATE: &str =
    "INSERT INTO certificates (sha256, node, role, expires_at, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const MEMBER_STANDING: &str = "SELECT certified_after, revoked_at IS NOT NULL, forgotten FROM nodes
        WHERE id = ?1 AND role = ?2 AND role <> 'controller'";

// A node that joined between the state that this registry was restored from and
// the restore, which the certificate it brings proves.
const ADOPT_MEMBER: &str = "
    INSERT INTO nodes (id, role, adopted)
    SELECT ?1, ?2, 1 FROM controller_epoch
    WHERE id = 1 AND ?3 <= restored_at
        AND NOT EXISTS (SELECT 1 FROM nodes WHERE id = ?1 AND role <> 'controller')";

const CERTIFY_AFTER: &str = "UPDATE nodes SET certified_after = ?3 WHERE id = ?1 AND role = ?2";

const DELETE_MEMBER_CERTIFICATES: &str = "DELETE FROM certificates WHERE node = ?1 AND role = ?2";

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

// Ends every certificate that `node` has. One that the caller signs in the same
// second is in the table, and every later one began after `certified_after`.
pub(crate) fn retire_certificates(
    connection: &Connection,
    node: NodeId,
    role: Role,
    now: UnixMillis,
) -> Result<()> {
    records::execute(connection, DELETE_MEMBER_CERTIFICATES, params![node, role])?;
    records::execute(
        connection,
        CERTIFY_AFTER,
        params![node, role, whole_seconds(now)],
    )?;
    Ok(())
}

// What the registry says of a member, whatever certificate it shows.
struct Standing {
    certified_after: UnixMillis,

    revoked: bool,

    forgotten: bool,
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

// Whether the registry admits the holder of a certificate it lacks.
fn check_standing(connection: &Connection, certified: &Certified, now: UnixMillis) -> Result<()> {
    let member = &certified.certificate.member;
    let standing = records::row(
        connection,
        MEMBER_STANDING,
        params![member.node, member.role],
        |row| {
            Ok(Standing {
                certified_after: row.get(0)?,
                revoked: row.get(1)?,
                forgotten: row.get(2)?,
            })
        },
    )?;
    match standing {
        Some(Standing {
            forgotten: true, ..
        }) => Err(forgotten()),
        Some(standing)
            if !standing.revoked
                && certified.issued_at > standing.certified_after
                && member.expires_at > now =>
        {
            Ok(())
        }
        _ => Err(unknown(member.role)),
    }
}

// A worker the operator forgot keeps its old state; it learns that it must be
// wiped rather than wait for a revocation that will not be lifted.
fn forgotten() -> Error {
    Error::denied(
        "this worker was forgotten as lost; wipe its state directory and enroll it again with a new token",
    )
}

fn unknown(role: Role) -> Error {
    Error::denied(format!("{role} identity is unknown, expired, or revoked"))
}

fn denial(connection: &Connection, peer: &PeerDigest, role: Role) -> Result<Error> {
    let lost: Option<bool> = records::value(connection, FORGOTTEN_BY_SHA256, [peer])?;
    Ok(if lost == Some(true) {
        forgotten()
    } else {
        unknown(role)
    })
}

fn reserve_certificate(connection: &Connection, node: NodeId, now: UnixMillis) -> Result<()> {
    records::execute(connection, DELETE_EXPIRED_CERTIFICATES, [now])?;
    ensure_capacity(
        connection,
        COUNT_CERTIFICATES_BY_NODE,
        [node],
        MAX_CERTIFICATES_PER_NODE,
        "node certificate capacity is full until old certificates expire",
    )
}

impl Registry {
    pub fn authorize(&self, peer: &PeerDigest, now: UnixMillis, role: Role) -> Result<MemberInfo> {
        authorize(&self.connection, peer, now, role)
    }

    // Adds a member's certificate that the registry lacks though this cluster's
    // CA signed it, as after a restore from a snapshot older than the certificate.
    pub fn take_in(&mut self, der: &[u8], now: UnixMillis) -> Result<()> {
        let digest = PeerDigest::of(der);
        if records::exists(&self.connection, CERTIFICATE_EXISTS, [&digest])? {
            return Ok(());
        }

        let certified = capsid_identity::certified(&self.identity.info, der)?;
        let tx = self.connection.write()?;
        if records::exists(&tx, CERTIFICATE_EXISTS, [&digest])? {
            return Ok(());
        }

        let member = &certified.certificate.member;
        if member.role != Role::Controller {
            records::execute(
                &tx,
                ADOPT_MEMBER,
                params![member.node, member.role, certified.issued_at],
            )?;
        }

        check_standing(&tx, &certified, now)?;
        reserve_certificate(&tx, member.node, now)?;
        records::execute(
            &tx,
            TAKE_IN_CERTIFICATE,
            params![
                member.certificate_sha256,
                member.node,
                member.role,
                member.expires_at,
                records::encode(&certified.certificate)?
            ],
        )?;
        Ok(tx.commit()?)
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

        reserve_certificate(&tx, member.node, now)?;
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
