use std::{io, path::Path};

use rcgen::KeyPair;
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use super::{
    Certificate, MemberInfo, Role, digest, pki, present, private_read,
    registry::Registry,
    worker::{load_membership_as, lock, remove_synced, verify_as},
};
use crate::{
    domain::{ClusterId, NodeId, RequestId},
    host,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRequest {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub request_id: RequestId,

    pub csr: Vec<u8>,
}

impl RecoveryRequest {
    pub fn read(path: &Path) -> io::Result<Self> {
        private_read(path)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryCertificate {
    request: RecoveryRequest,
    certificate: Certificate,
}

impl RecoveryCertificate {
    pub fn read(path: &Path) -> io::Result<Self> {
        private_read(path)
    }
}

#[derive(Serialize, Deserialize)]
struct Pending {
    request: RecoveryRequest,
    key: String,
}

pub fn recovery_request(root: &Path, replace_pending: bool) -> io::Result<RecoveryRequest> {
    recovery_request_as(root, replace_pending, Role::Worker)
}

pub(crate) fn recovery_request_as(
    root: &Path,
    replace_pending: bool,
    role: Role,
) -> io::Result<RecoveryRequest> {
    let _lock = lock(root)?;
    let membership = load_membership_as(root, role)?;
    let path = root.join("recovery.pending.json");
    let pending: Pending = if present(&path)? && !replace_pending {
        private_read(&path)?
    } else {
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let pending = Pending {
            request: RecoveryRequest {
                cluster: membership.cluster.id,
                node: membership.certificate.member.node,
                request_id: RequestId::new(),
                csr: pki::csr(&key)?,
            },
            key: key.serialize_pem(),
        };
        host::atomic_json(&path, &pending)?;
        pending
    };
    if pending.request.cluster != membership.cluster.id
        || pending.request.node != membership.certificate.member.node
    {
        return Err(io::Error::other(
            "recovery request belongs to different node history",
        ));
    }
    Ok(pending.request)
}

pub async fn recover(root: &Path, response: RecoveryCertificate) -> io::Result<MemberInfo> {
    recover_as(root, response, Role::Worker).await
}

pub(crate) async fn recover_as(
    root: &Path,
    response: RecoveryCertificate,
    role: Role,
) -> io::Result<MemberInfo> {
    let _lock = lock(root)?;
    let mut membership = load_membership_as(root, role)?;
    let member = &response.certificate.member;
    if response.request.cluster != membership.cluster.id
        || response.request.node != membership.certificate.member.node
        || member.cluster != response.request.cluster
        || member.node != response.request.node
        || member.role != role
    {
        return Err(io::Error::other(
            "recovery certificate belongs to another node, role, or cluster",
        ));
    }

    let path = root.join("recovery.pending.json");
    if present(&path)? {
        let pending: Pending = private_read(&path)?;
        if pending.request != response.request {
            return Err(io::Error::other(
                "certificate does not match the retained recovery request",
            ));
        }

        membership.key = pending.key;
        membership.certificate = response.certificate;
    } else {
        if member.certificate_sha256 != membership.certificate.member.certificate_sha256 {
            return Err(io::Error::other("no matching retained recovery key"));
        }
    }

    let network = super::p2p::Network::client(root, &membership.cluster).await?;
    let result = async {
        if membership.cluster.libp2p.is_some() {
            // Authenticate both keys through the binding bootstrap before
            // publishing local membership. The recovery and binding requests
            // remain retained if either reply is lost.
            super::peers::bind_membership(root, role, &membership).await?;
        }

        let result = verify_as(&membership, role).await?;
        host::atomic_json(&root.join("membership.json"), &membership)?;
        let renewal = root.join("renewal.pending.json");
        if present(&renewal)? {
            remove_synced(&renewal)?;
        }

        if present(&path)? {
            remove_synced(&path)?;
        }
        Ok(result)
    }
    .await;
    super::p2p::Network::finish(network, result).await
}

impl Registry<'_> {
    pub(crate) fn recover_credentials(
        &mut self,
        request: &RecoveryRequest,
        current: i64,
    ) -> io::Result<RecoveryCertificate> {
        if request.cluster != self.identity.info.id || request.csr.len() > 16 * 1024 {
            return Err(io::Error::other("invalid credential recovery request"));
        }

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let role: Option<String> = tx
            .query_row(
                "SELECT role FROM nodes WHERE id=?1 AND revoked=0",
                [request.node.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        let role = role
            .ok_or_else(|| io::Error::other("recovery requires an existing nonrevoked node"))?
            .parse::<Role>()?;
        let csr_hash = digest(&request.csr);
        let accepted: Option<(String, String, String)> = tx
            .query_row(
                "SELECT node,csr_hash,record FROM credential_recoveries WHERE request=?1",
                [request.request_id.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(io::Error::other)?;
        if let Some((node, csr, record)) = accepted {
            if node != request.node.to_string() || csr != csr_hash {
                return Err(io::Error::other(
                    "recovery request identity conflicts with its accepted receipt",
                ));
            }

            let certificate: Certificate =
                serde_json::from_str(&record).map_err(io::Error::other)?;
            let active: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM certificates WHERE hash=?1 AND expires>?2)",
                    params![certificate.member.certificate_sha256, current],
                    |row| row.get(0),
                )
                .map_err(io::Error::other)?;
            if !active {
                return Err(io::Error::other(
                    "recovery receipt is expired or superseded; generate a fresh node request",
                ));
            }
            return Ok(RecoveryCertificate {
                request: request.clone(),
                certificate,
            });
        }

        let count: u32 = tx
            .query_row("SELECT count(*) FROM credential_recoveries", [], |row| {
                row.get(0)
            })
            .map_err(io::Error::other)?;
        if count >= 4096 {
            return Err(io::Error::other(
                "credential recovery history capacity is full",
            ));
        }

        let certificate = pki::sign(self.identity, request.node, role, &request.csr, current)?;
        let record = serde_json::to_string(&certificate).map_err(io::Error::other)?;
        tx.execute(
            "INSERT INTO credential_recoveries VALUES(?1,?2,?3,?4)",
            params![
                request.request_id.to_string(),
                request.node.to_string(),
                csr_hash,
                record
            ],
        )
        .map_err(io::Error::other)?;
        // Preserve sessions and their generation fence, but retire every previous credential.
        tx.execute(
            "DELETE FROM certificates WHERE node=?1",
            [request.node.to_string()],
        )
        .map_err(io::Error::other)?;
        tx.execute(
            "INSERT INTO certificates VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                certificate.member.certificate_sha256,
                request.node.to_string(),
                format!("recover:{}", request.request_id),
                csr_hash,
                certificate.member.expires_at,
                record
            ],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(RecoveryCertificate {
            request: request.clone(),
            certificate,
        })
    }
}

#[cfg(test)]
mod tests;
