use std::{io, path::Path};

use super::{MemberInfo, Role, worker};

pub mod relay;
pub(crate) mod routes;
mod runtime;

pub use routes::fencing::{FenceReceipt, FenceRequest, Ownership};
pub use runtime::{Status, release, serve, status};

pub fn recovery_request(root: &Path, replace_pending: bool) -> io::Result<super::RecoveryRequest> {
    super::recovery::recovery_request_as(root, replace_pending, Role::Proxy)
}

pub async fn recover(
    root: &Path,
    certificate: super::RecoveryCertificate,
) -> io::Result<MemberInfo> {
    super::recovery::recover_as(root, certificate, Role::Proxy).await
}

pub async fn join(
    root: &Path,
    enrollment_file: &Path,
    profile: Option<&cell_p2p::Config>,
) -> io::Result<MemberInfo> {
    worker::join_as(root, enrollment_file, profile, Role::Proxy).await
}

pub async fn probe(root: &Path) -> io::Result<MemberInfo> {
    worker::probe_as(root, Role::Proxy).await
}

pub async fn renew(root: &Path) -> io::Result<MemberInfo> {
    let _lock = worker::lock(root)?;
    let member = worker::load_membership_as(root, Role::Proxy)?;
    let network = super::p2p::Network::client(root, &member.cluster).await?;
    let result = worker::renew_as_locked(root, Role::Proxy).await;
    super::p2p::Network::finish(network, result).await
}

#[cfg(test)]
mod tests;
