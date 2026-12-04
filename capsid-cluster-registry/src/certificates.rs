use capsid_cluster_protocol::Renewal;
use capsid_error::{Error, Result};
use capsid_identity::{Certificate, MemberInfo, PeerDigest};
use capsid_model::{NodeId, RequestId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, OptionalExtension, ToSql, params, types::ToSqlOutput};

use crate::{Registry, ensure_capacity};

const MAX_CERTIFICATES_PER_NODE: u32 = 64;

pub(crate) enum Receipt {
    Join(ContentDigest),
    Renew(RequestId),
    Recover(RequestId),
}

impl ToSql for Receipt {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(match self {
            Self::Join(token) => format!("join:{token}"),
            Self::Renew(request) => format!("renew:{request}"),
            Self::Recover(request) => format!("recover:{request}"),
        }))
    }
}

pub(crate) fn insert_certificate(
    connection: &Connection,
    certificate: &Certificate,
    node: NodeId,
    receipt: &Receipt,
    csr_hash: &ContentDigest,
    record: &str,
) -> Result<()> {
    connection.execute(
        "INSERT INTO certificates VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            certificate.member.certificate_sha256,
            node,
            receipt,
            csr_hash,
            certificate.member.expires_at,
            record
        ],
    )?;
    Ok(())
}

struct AcceptedRenewal {
    node: NodeId,

    csr_hash: ContentDigest,

    record: String,
}

pub fn authorize(
    connection: &Connection,
    peer: &PeerDigest,
    current: UnixMillis,
    role: Role,
) -> Result<MemberInfo> {
    let record: Option<String> = connection
        .query_row(
            "SELECT c.record FROM certificates c JOIN nodes n ON n.id=c.node WHERE
        c.hash=?1 AND c.expires>?2 AND n.revoked=0 AND n.role=?3",
            params![peer, current, role],
            |r| r.get(0),
        )
        .optional()?;
    let Some(record) = record else {
        return Err(denial(connection, peer, role)?);
    };
    let certificate: Certificate = serde_json::from_str(&record)?;
    Ok(certificate.member)
}

// A worker the operator forgot keeps its old state; it learns that it must be
// wiped rather than wait for a revocation that will not be lifted.
fn denial(connection: &Connection, peer: &PeerDigest, role: Role) -> Result<Error> {
    let forgotten: Option<bool> = connection
        .query_row(
            "SELECT n.forgotten FROM certificates c JOIN nodes n ON n.id=c.node WHERE c.hash=?1",
            [peer],
            |r| r.get(0),
        )
        .optional()?;
    Ok(if forgotten == Some(true) {
        Error::denied(
            "this worker was forgotten as lost; wipe its state directory and enroll it again with a new token",
        )
    } else {
        Error::denied(format!(
            "{} identity is unknown, expired, or revoked",
            role.as_str()
        ))
    })
}

impl Registry {
    pub fn authenticate(
        &self,
        peer: &PeerDigest,
        current: UnixMillis,
        role: Role,
    ) -> Result<MemberInfo> {
        authorize(&self.connection, peer, current, role)
    }

    pub fn renew(
        &mut self,
        peer: &PeerDigest,
        request: &Renewal,
        current: UnixMillis,
        role: Role,
    ) -> Result<Certificate> {
        let tx = self.connection.write()?;
        let member = authorize(&tx, peer, current, role)?;
        let receipt = Receipt::Renew(request.request_id);
        let csr_hash = ContentDigest::of(&request.csr);
        let accepted: Option<AcceptedRenewal> = tx
            .query_row(
                "SELECT node,csr_hash,record FROM certificates WHERE receipt=?1",
                [&receipt],
                |r| {
                    Ok(AcceptedRenewal {
                        node: r.get(0)?,
                        csr_hash: r.get(1)?,
                        record: r.get(2)?,
                    })
                },
            )
            .optional()?;
        if let Some(accepted) = accepted {
            if accepted.node != member.node || accepted.csr_hash != csr_hash {
                return Err(Error::conflict(
                    "renewal request identity conflicts with its accepted receipt",
                ));
            }
            return Ok(serde_json::from_str(&accepted.record)?);
        }

        tx.execute("DELETE FROM certificates WHERE expires<=?1", [current])?;
        ensure_capacity(
            &tx,
            "SELECT count(*) FROM certificates WHERE node=?1",
            [member.node],
            MAX_CERTIFICATES_PER_NODE,
            "node certificate renewal capacity is full until old certificates expire",
        )?;
        let certificate = capsid_identity::sign(
            &self.identity,
            member.node,
            member.role,
            &request.csr,
            current,
        )?;
        insert_certificate(
            &tx,
            &certificate,
            member.node,
            &receipt,
            &csr_hash,
            &serde_json::to_string(&certificate)?,
        )?;
        tx.commit()?;
        Ok(certificate)
    }
}
