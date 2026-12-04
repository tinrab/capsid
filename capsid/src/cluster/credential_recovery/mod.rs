use std::path::Path;

use capsid_host::StateLayout;
use capsid_identity::{Certificate, MemberInfo, SigningRequest, private_read};
use capsid_model::{ClusterId, NodeId, RequestId, cluster::Role};
use serde::{Deserialize, Serialize};

use super::{
    membership::{load_membership, lock, remove_synced, verify},
    present,
};
use capsid_error::{Error, Result};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRequest {
    pub(crate) cluster: ClusterId,

    pub node: NodeId,

    pub(crate) request_id: RequestId,

    #[serde(with = "capsid_protocol::encoding")]
    pub(crate) csr: Vec<u8>,
}

impl RecoveryRequest {
    pub fn read(path: &Path) -> Result<Self> {
        Ok(private_read(path)?)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryCertificate {
    pub(crate) request: RecoveryRequest,
    pub(crate) certificate: Certificate,
}

impl RecoveryCertificate {
    pub fn read(path: &Path) -> Result<Self> {
        Ok(private_read(path)?)
    }
}

#[derive(Serialize, Deserialize)]
struct Pending {
    request: RecoveryRequest,
    key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingRequest {
    Resume,
    Replace,
}

pub fn recovery_request(
    root: &Path,
    replace: PendingRequest,
    role: Role,
) -> Result<RecoveryRequest> {
    let _lock = lock(root)?;
    let membership = load_membership(root, role)?;
    let path = root.recovery_pending();
    let pending: Pending = if present(&path)? && replace == PendingRequest::Resume {
        private_read(&path)?
    } else {
        let key = SigningRequest::generate()?;
        let pending = Pending {
            request: RecoveryRequest {
                cluster: membership.cluster.id,
                node: membership.certificate.member.node,
                request_id: RequestId::new(),
                csr: key.csr,
            },
            key: key.key,
        };
        capsid_host::atomic_json(&path, &pending)?;
        pending
    };
    if pending.request.cluster != membership.cluster.id
        || pending.request.node != membership.certificate.member.node
    {
        return Err(Error::conflict(
            "recovery request belongs to different node history",
        ));
    }
    Ok(pending.request)
}

pub async fn recover(root: &Path, response: RecoveryCertificate, role: Role) -> Result<MemberInfo> {
    let _lock = lock(root)?;
    let mut membership = load_membership(root, role)?;
    let member = &response.certificate.member;
    if response.request.cluster != membership.cluster.id
        || response.request.node != membership.certificate.member.node
        || member.cluster != response.request.cluster
        || member.node != response.request.node
        || member.role != role
    {
        return Err(Error::invalid(
            "recovery certificate belongs to another node, role, or cluster",
        ));
    }

    let path = root.recovery_pending();
    if present(&path)? {
        let pending: Pending = private_read(&path)?;
        if pending.request != response.request {
            return Err(Error::conflict(
                "certificate does not match the retained recovery request",
            ));
        }

        membership.key = pending.key;
        membership.certificate = response.certificate;
    } else {
        if member.certificate_sha256 != membership.certificate.member.certificate_sha256 {
            return Err(Error::conflict("no matching retained recovery key"));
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

        let result = verify(root, &membership, role).await?;
        capsid_host::atomic_json(&root.membership(), &membership)?;
        let renewal = root.renewal_pending();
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

#[cfg(test)]
mod tests;
