//! Enrollment and renewal retain their keys before contacting the controller.

use super::{
    Certificate, Enrollment, Grant, Info, MemberInfo, Renewal, Role, digest, pki, present,
    private_read, transport,
};
use crate::{
    domain::{NodeId, RequestId},
    store::WorkerJournal,
};
use axum::http::Method;
use rcgen::KeyPair;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io,
    path::Path,
};

#[derive(Serialize, Deserialize)]
struct Pending {
    grant: Grant,
    node: NodeId,
    key: String,
    csr: Vec<u8>,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Membership {
    pub(super) cluster: Info,
    pub(super) key: String,
    pub(super) certificate: Certificate,
}
#[derive(Serialize, Deserialize)]
struct PendingRenewal {
    request: Renewal,
    key: String,
}

pub(super) fn load_membership(root: &Path) -> io::Result<Membership> {
    load_membership_as(root, Role::Worker)
}

pub(super) fn load_membership_as(root: &Path, role: Role) -> io::Result<Membership> {
    let member: Membership = private_read(&root.join("membership.json"))?;
    if member.certificate.member.role != role {
        return Err(io::Error::other("node credentials have a different role"));
    }
    crate::store::check_worker_cluster(
        root,
        member.certificate.member.node,
        member.cluster.id,
        &digest(member.cluster.ca_certificate.as_bytes()),
        role,
    )
    .map_err(io::Error::other)?;
    Ok(member)
}

pub(super) struct EnrollmentLock {
    file: File,
}

impl Drop for EnrollmentLock {
    fn drop(&mut self) {
        // A concurrent fork can retain the open file description until exec.
        // Release ownership explicitly rather than waiting for its last close.
        if let Err(error) = self.file.unlock() {
            eprintln!("worker enrollment lock release: {error}");
        }
    }
}

pub(super) fn lock(root: &Path) -> io::Result<EnrollmentLock> {
    crate::supervisor::private_directory(root)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("daemon.lock"))?;
    lock.try_lock().map_err(|_| {
        io::Error::other("stop the daemon before changing worker enrollment credentials")
    })?;
    Ok(EnrollmentLock { file: lock })
}

pub(super) fn remove_synced(path: &Path) -> io::Result<()> {
    fs::remove_file(path)?;
    File::open(
        path.parent()
            .ok_or_else(|| io::Error::other("credential has no parent"))?,
    )?
    .sync_all()
}

pub(super) async fn verify(membership: &Membership) -> io::Result<MemberInfo> {
    verify_as(membership, Role::Worker).await
}

pub(super) async fn verify_as(membership: &Membership, role: Role) -> io::Result<MemberInfo> {
    let actual: MemberInfo = transport::request(
        &membership.cluster,
        Some((&membership.certificate.certificate, &membership.key)),
        Method::GET,
        match role {
            Role::Worker => "/worker/v1/identity",
            Role::Proxy => "/proxy/v1/identity",
        },
        &(),
    )
    .await?;
    let expected = &membership.certificate.member;
    if actual.cluster != membership.cluster.id
        || actual.node != expected.node
        || actual.role != role
        || actual.certificate_sha256 != expected.certificate_sha256
    {
        return Err(io::Error::other(
            "controller returned a different worker certificate identity",
        ));
    }
    Ok(actual)
}

/// Enroll an empty worker using a private enrollment file and a locally generated key.
/// Retries retain the same identity, key, CSR, and accepted certificate receipt.
pub async fn join(root: &Path, grant_file: &Path) -> io::Result<MemberInfo> {
    join_as(root, grant_file, Role::Worker).await
}

pub(super) async fn join_as(root: &Path, grant_file: &Path, role: Role) -> io::Result<MemberInfo> {
    let grant: Grant = private_read(grant_file)?;
    if grant.role != role {
        return Err(io::Error::other(
            "enrollment requires a credential for the selected node role",
        ));
    }
    let _lock = lock(root)?;
    let root = fs::canonicalize(root)?;
    if present(&root.join("membership.json"))? {
        let member = load_membership_as(&root, role)?;
        if member.cluster.id != grant.cluster.id
            || member.cluster.endpoint != grant.cluster.endpoint
            || member.cluster.ca_certificate != grant.cluster.ca_certificate
        {
            return Err(io::Error::other(
                "worker already belongs to a different cluster",
            ));
        }
        return verify_as(&member, role).await;
    }
    for entry in fs::read_dir(&root)? {
        let name = entry?.file_name();
        if !matches!(
            name.to_str(),
            Some(
                "daemon.lock"
                    | "worker.db"
                    | "worker.db-wal"
                    | "worker.db-shm"
                    | "enrollment.pending.json"
            )
        ) {
            return Err(io::Error::other(
                "worker enrollment requires empty state; unrelated standalone state cannot be merged",
            ));
        }
    }
    crate::store::check_controller_binding(&root).map_err(io::Error::other)?;
    let mut journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    if !journal.list().map_err(io::Error::other)?.is_empty() {
        return Err(io::Error::other("worker execution journal is not empty"));
    }
    let node = journal.node_id().map_err(io::Error::other)?;
    journal
        .join_cluster(
            grant.cluster.id,
            &digest(grant.cluster.ca_certificate.as_bytes()),
            role,
        )
        .map_err(io::Error::other)?;
    drop(journal);
    let pending_path = root.join("enrollment.pending.json");
    let pending = if present(&pending_path)? {
        let pending: Pending = private_read(&pending_path)?;
        if pending.node != node
            || digest(&serde_json::to_vec(&pending.grant).map_err(io::Error::other)?)
                != digest(&serde_json::to_vec(&grant).map_err(io::Error::other)?)
        {
            return Err(io::Error::other(
                "resume enrollment with its original worker state and credential",
            ));
        }
        pending
    } else {
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let pending = Pending {
            grant,
            node,
            csr: pki::csr(&key)?,
            key: key.serialize_pem(),
        };
        crate::host::atomic_json(&pending_path, &pending)?;
        pending
    };
    let request = Enrollment {
        cluster: pending.grant.cluster.id,
        node,
        role,
        token: pending.grant.token.clone(),
        csr: pending.csr,
    };
    let certificate: Certificate = transport::request(
        &pending.grant.cluster,
        None,
        Method::POST,
        "/cluster/v1/enroll",
        &request,
    )
    .await?;
    if certificate.member.cluster != pending.grant.cluster.id
        || certificate.member.node != node
        || certificate.member.role != role
    {
        return Err(io::Error::other(
            "enrollment certificate does not match the worker request",
        ));
    }
    let membership = Membership {
        cluster: pending.grant.cluster,
        key: pending.key,
        certificate,
    };
    let result = verify_as(&membership, role).await?;
    crate::host::atomic_json(&root.join("membership.json"), &membership)?;
    remove_synced(&pending_path)?;
    Ok(result)
}

/// Verify the retained worker certificate against its enrolled controller over mTLS.
pub async fn probe(root: &Path) -> io::Result<MemberInfo> {
    verify(&load_membership(root)?).await
}

pub(super) async fn probe_as(root: &Path, role: Role) -> io::Result<MemberInfo> {
    verify_as(&load_membership_as(root, role)?, role).await
}

/// Rotate the worker key and certificate, retaining a replayable renewal request.
pub async fn renew(root: &Path) -> io::Result<MemberInfo> {
    let _lock = lock(root)?;
    renew_locked(root).await
}

pub(super) async fn renew_locked(root: &Path) -> io::Result<MemberInfo> {
    renew_as_locked(root, Role::Worker).await
}

pub(super) async fn renew_as_locked(root: &Path, role: Role) -> io::Result<MemberInfo> {
    if present(&root.join("recovery.pending.json"))? {
        return Err(io::Error::other(
            "finish pending credential recovery before renewing",
        ));
    }
    let mut membership = load_membership_as(root, role)?;
    let path = root.join("renewal.pending.json");
    let pending = if present(&path)? {
        private_read::<PendingRenewal>(&path)?
    } else {
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let pending = PendingRenewal {
            request: Renewal {
                request_id: RequestId::new(),
                csr: pki::csr(&key)?,
            },
            key: key.serialize_pem(),
        };
        crate::host::atomic_json(&path, &pending)?;
        pending
    };
    let certificate: Certificate = transport::request(
        &membership.cluster,
        Some((&membership.certificate.certificate, &membership.key)),
        Method::POST,
        match role {
            Role::Worker => "/worker/v1/renew",
            Role::Proxy => "/proxy/v1/renew",
        },
        &pending.request,
    )
    .await?;
    if certificate.member.node != membership.certificate.member.node
        || certificate.member.cluster != membership.cluster.id
        || certificate.member.role != role
    {
        return Err(io::Error::other(
            "renewal certificate does not match the enrolled worker",
        ));
    }
    membership.key = pending.key;
    membership.certificate = certificate;
    let result = verify_as(&membership, role).await?;
    crate::host::atomic_json(&root.join("membership.json"), &membership)?;
    remove_synced(&path)?;
    Ok(result)
}

#[cfg(test)]
mod lock_tests {
    use super::*;

    #[test]
    fn releasing_enrollment_lock_releases_inherited_descriptor_ownership() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let directory = root.path().join("worker");
        let owner = lock(&directory)?;
        assert!(lock(&directory).is_err());
        let inherited = owner.file.try_clone()?;
        drop(owner);
        let _replacement = lock(&directory)?;
        drop(inherited);
        Ok(())
    }
}
