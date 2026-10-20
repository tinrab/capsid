//! Enrolled traffic proxies retain publication ownership without worker execution authority.

use super::{MemberInfo, Role, worker};
use std::{io, path::Path};

pub mod relay;
pub(crate) mod routes;
mod runtime;
pub use routes::fencing::{FenceReceipt, FenceRequest, Ownership};
pub use runtime::{Status, release, serve, status};

/// Retain a proxy-local recovery key and export only its public request.
/// Stop the proxy before preparing or replacing a pending request.
pub fn recovery_request(root: &Path, replace_pending: bool) -> io::Result<super::RecoveryRequest> {
    super::recovery::recovery_request_as(root, replace_pending, Role::Proxy)
}

/// Install an operator-issued proxy certificate without changing route ownership.
/// The retained journal, assignment, actor history, and controller epoch stay intact.
pub async fn recover(
    root: &Path,
    certificate: super::RecoveryCertificate,
) -> io::Result<MemberInfo> {
    super::recovery::recover_as(root, certificate, Role::Proxy).await
}

/// Enroll empty proxy state using a proxy-role credential and a local private key.
/// Repeating the request preserves the node, key, and accepted certificate.
pub async fn join(root: &Path, enrollment_file: &Path) -> io::Result<MemberInfo> {
    worker::join_as(root, enrollment_file, Role::Proxy).await
}

/// Verify this proxy's retained certificate against its enrolled controller.
pub async fn probe(root: &Path) -> io::Result<MemberInfo> {
    worker::probe_as(root, Role::Proxy).await
}

/// Rotate a proxy's key and certificate while retaining its role and identity.
/// Retry an interrupted renewal with the original pending request and key.
pub async fn renew(root: &Path) -> io::Result<MemberInfo> {
    let _lock = worker::lock(root)?;
    worker::renew_as_locked(root, Role::Proxy).await
}

#[cfg(test)]
mod tests;
