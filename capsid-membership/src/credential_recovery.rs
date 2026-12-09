use capsid_cluster_protocol::{RecoveryCertificate, RecoveryRequest};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, remove_synced};
use capsid_identity::{MemberInfo, SigningRequest, private_read};
use capsid_model::{RequestId, cluster::Role};
use serde::{Deserialize, Serialize};

use crate::{load_membership, lock, p2p::Network, peers::bind_membership, verify};

#[derive(Serialize, Deserialize)]
pub struct Pending {
    pub request: RecoveryRequest,

    pub key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingRequest {
    Resume,
    Replace,
}

pub fn recovery_request(
    root: &StateRoot,
    replace: PendingRequest,
    role: Role,
) -> Result<RecoveryRequest> {
    let _lock = lock(root)?;
    let membership = load_membership(root, role)?;
    let path = root.recovery_pending();
    let retained = match replace {
        PendingRequest::Resume => private_read::<Pending>(&path).ignore_not_found()?,
        PendingRequest::Replace => None,
    };
    let pending = if let Some(pending) = retained {
        pending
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

pub async fn recover(
    root: &StateRoot,
    response: RecoveryCertificate,
    role: Role,
) -> Result<MemberInfo> {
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
    if let Some(pending) = private_read::<Pending>(&path).ignore_not_found()? {
        if pending.request != response.request {
            return Err(Error::conflict(
                "certificate does not match the retained recovery request",
            ));
        }

        membership.key = pending.key;
        membership.certificate = response.certificate;
    } else if member.certificate_sha256 != membership.certificate.member.certificate_sha256 {
        return Err(Error::conflict("no matching retained recovery key"));
    }

    let network = Network::client(root, &membership.cluster).await?;
    let result = async {
        if membership.cluster.libp2p.is_some() {
            // Authenticate both keys through the binding bootstrap before
            // publishing local membership. The recovery and binding requests
            // remain retained if either reply is lost.
            bind_membership(root, role, &membership).await?;
        }

        let result = verify(root, &membership, role).await?;
        capsid_host::atomic_json(&root.membership(), &membership)?;
        remove_synced(&root.renewal_pending()).ignore_not_found()?;
        remove_synced(&path).ignore_not_found()?;
        Ok(result)
    }
    .await;
    Network::finish(network, result).await
}
