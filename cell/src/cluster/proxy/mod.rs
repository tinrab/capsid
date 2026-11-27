pub mod relay;
pub(crate) mod routes;
mod runtime;

use std::path::Path;

pub use routes::fencing::{FenceReceipt, FenceRequest, Ownership};
pub use runtime::{ProxyStatus, release, serve, status};

use cell_model::cluster::Role;

use super::{MemberInfo, membership};
use crate::error::Result;

pub fn recovery_request(
    root: &Path,
    pending: super::PendingRequest,
) -> Result<super::RecoveryRequest> {
    super::credential_recovery::recovery_request_as(root, pending, Role::Proxy)
}

pub async fn recover(root: &Path, certificate: super::RecoveryCertificate) -> Result<MemberInfo> {
    super::credential_recovery::recover_as(root, certificate, Role::Proxy).await
}

pub async fn join(
    root: &Path,
    enrollment_file: &Path,
    profile: Option<&cell_p2p::Config>,
) -> Result<MemberInfo> {
    membership::join_as(root, enrollment_file, profile, Role::Proxy).await
}

pub async fn probe(root: &Path) -> Result<MemberInfo> {
    membership::probe_as(root, Role::Proxy).await
}

pub async fn renew(root: &Path) -> Result<MemberInfo> {
    let _lock = membership::lock(root)?;
    let member = membership::load_membership_as(root, Role::Proxy)?;
    let network = super::p2p::Network::client(root, &member.cluster).await?;
    let result = membership::renew_as_locked(root, Role::Proxy).await;
    super::p2p::Network::finish(network, result).await
}

#[cfg(test)]
mod tests;
