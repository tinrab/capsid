//! Enrollment and renewal retain their keys before contacting the controller.

use super::{
    Certificate, Endpoint, Enrollment, Grant, Info, MemberInfo, Renewal, Role, digest, pki,
    present, private_read, transport,
};
use crate::{
    domain::{NodeId, RequestId},
    store::WorkerJournal,
};
use axum::http::Method;
use cell_p2p::{Config, Identity};
use rcgen::KeyPair;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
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

pub(super) fn pending_authority(root: &Path) -> io::Result<Option<(Info, Role)>> {
    let path = root.join("enrollment.pending.json");
    if !present(&path)? {
        return Ok(None);
    }
    let pending: Pending = private_read(&path)?;
    pending.grant.cluster.validate()?;
    Ok(Some((pending.grant.cluster, pending.grant.role)))
}

pub(super) fn load_membership(root: &Path) -> io::Result<Membership> {
    load_membership_as(root, Role::Worker)
}

/// Controllers learned from heartbeat acknowledgements. Kept beside the
/// membership so a write cannot race a certificate renewal.
const CONTROLLERS: &str = "controllers.json";

/// Remember the controller list from an acknowledgement.
pub(super) fn save_controllers(root: &Path, controllers: &[Endpoint]) -> io::Result<()> {
    let path = root.join(CONTROLLERS);
    match private_read::<Vec<Endpoint>>(&path) {
        Ok(old) if old == controllers => Ok(()),
        Ok(_) => crate::host::atomic_json(&path, &controllers),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            crate::host::atomic_json(&path, &controllers)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn load_membership_as(root: &Path, role: Role) -> io::Result<Membership> {
    let mut member: Membership = private_read(&root.join("membership.json"))?;
    match private_read::<Vec<Endpoint>>(&root.join(CONTROLLERS)) {
        Ok(controllers) if !controllers.is_empty() => member.cluster.controllers = controllers,
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    member.cluster = member.cluster.with_local_peer(root)?;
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

pub(super) async fn verify_as(membership: &Membership, role: Role) -> io::Result<MemberInfo> {
    let actual: MemberInfo = transport::request(
        &membership.cluster,
        Some((&membership.certificate.certificate, &membership.key)),
        Method::GET,
        match role {
            Role::Worker => "/worker/v1/identity",
            Role::Proxy => "/proxy/v1/identity",
            Role::Controller => {
                return Err(io::Error::other(
                    "controllers do not use worker credential flows",
                ));
            }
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
pub async fn join(
    root: &Path,
    grant_file: &Path,
    profile: Option<&Config>,
) -> io::Result<MemberInfo> {
    join_as(root, grant_file, profile, Role::Worker).await
}

pub(super) async fn join_as(
    root: &Path,
    grant_file: &Path,
    profile: Option<&Config>,
    role: Role,
) -> io::Result<MemberInfo> {
    let grant: Grant = private_read(grant_file)?;
    grant.cluster.validate()?;
    if grant.role != role || grant.token.len() != 64 {
        return Err(io::Error::other(
            "enrollment requires a valid credential for the selected node role",
        ));
    }
    let _lock = lock(root)?;
    let root = fs::canonicalize(root)?;
    prepare_enrollment(&root, &grant, profile, role)?;
    let mut grant = grant;
    grant.cluster = grant.cluster.with_local_peer(&root)?;
    let network = super::p2p::Network::client(&root, &grant.cluster).await?;
    let result = join_locked(root, grant, role).await;
    super::p2p::Network::finish(network, result).await
}

fn prepare_enrollment(
    root: &Path,
    grant: &Grant,
    supplied: Option<&Config>,
    role: Role,
) -> io::Result<()> {
    let membership_path = root.join("membership.json");
    if present(&membership_path)? {
        let membership = load_membership_as(root, role)?;
        if !membership.cluster.same_authority(&grant.cluster) {
            return Err(io::Error::other(
                "node already belongs to a different cluster authority",
            ));
        }
        match grant.cluster.libp2p {
            Some(_) => {
                let identity = Identity::load(&root.join("peer"))?;
                let retained: Config = private_read(&root.join("peer/config.json"))?;
                let retained = super::p2p::prepare_profile(
                    &retained,
                    &grant.cluster,
                    identity.peer_id(),
                    false,
                )?;
                if let Some(supplied) = supplied
                    && serde_json::to_vec(&super::p2p::normalize_profile(supplied)?)
                        .map_err(io::Error::other)?
                        != serde_json::to_vec(&retained.config).map_err(io::Error::other)?
                {
                    return Err(io::Error::other(
                        "enrolled peer profile changes require configure-peer",
                    ));
                }
            }
            None if supplied.is_some() => {
                return Err(io::Error::other("enrollment grant does not enable libp2p"));
            }
            None => {}
        }
        return Ok(());
    }

    for entry in fs::read_dir(root)? {
        let name = entry?.file_name();
        if !(name == "peer" && grant.cluster.libp2p.is_some())
            && !matches!(
                name.to_str(),
                Some(
                    "daemon.lock"
                        | "network-protected.json"
                        | "network-protected.lock"
                        | "worker.db"
                        | "worker.db-wal"
                        | "worker.db-shm"
                        | "enrollment.pending.json"
                )
            )
        {
            return Err(io::Error::other(
                "node enrollment requires empty state; unrelated standalone state cannot be merged",
            ));
        }
    }
    crate::store::check_controller_binding(root).map_err(io::Error::other)?;
    crate::store::check_enrollment_state(
        root,
        grant.cluster.id,
        &digest(grant.cluster.ca_certificate.as_bytes()),
        role,
    )
    .map_err(io::Error::other)?;

    let pending_path = root.join("enrollment.pending.json");
    if present(&pending_path)? {
        let pending: Pending = private_read(&pending_path)?;
        if !pending.grant.cluster.same_authority(&grant.cluster)
            || pending.grant.role != grant.role
            || pending.grant.expires_at != grant.expires_at
            || pending.grant.token != grant.token
        {
            return Err(io::Error::other(
                "resume enrollment with its original node state and credential",
            ));
        }
    } else {
        if grant.expires_at <= super::now()? {
            return Err(io::Error::other("enrollment credential has expired"));
        }
    }

    match grant.cluster.libp2p {
        Some(controller) => {
            let directory = root.join("peer");
            let identity_path = directory.join("identity.json");
            let identity = if present(&identity_path)? {
                Identity::load(&directory)?
            } else {
                Identity::generate()
            };
            if identity.peer_id() == controller {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "enrolled node cannot reuse the controller peer identity",
                ));
            }
            let profile = match supplied {
                Some(profile) => profile.clone(),
                None => private_read(&directory.join("config.json")).map_err(|error| {
                    io::Error::new(
                        error.kind(),
                        format!("libp2p enrollment requires --peer-config: {error}"),
                    )
                })?,
            };
            let prepared =
                super::p2p::prepare_profile(&profile, &grant.cluster, identity.peer_id(), false)?;
            super::p2p::install_prepared(root, &identity, &prepared)?;
        }
        None => {
            if supplied.is_some() || present(&root.join("peer"))? {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "enrollment grant does not enable libp2p",
                ));
            }
        }
    }
    Ok(())
}

async fn join_locked(root: PathBuf, grant: Grant, role: Role) -> io::Result<MemberInfo> {
    if present(&root.join("membership.json"))? {
        let member = load_membership_as(&root, role)?;
        if !member.cluster.same_authority(&grant.cluster) {
            return Err(io::Error::other(
                "worker already belongs to a different cluster",
            ));
        }
        if member.cluster.libp2p.is_some() {
            super::peers::bind_locked(&root, role).await?;
        }
        let result = verify_as(&member, role).await?;
        if present(&root.join("enrollment.pending.json"))? {
            remove_synced(&root.join("enrollment.pending.json"))?;
        }
        return Ok(result);
    }
    for entry in fs::read_dir(&root)? {
        let name = entry?.file_name();
        if !(name == "peer" && grant.cluster.libp2p.is_some())
            && !matches!(
                name.to_str(),
                Some(
                    "daemon.lock"
                        | "network-protected.json"
                        | "network-protected.lock"
                        | "worker.db"
                        | "worker.db-wal"
                        | "worker.db-shm"
                        | "enrollment.pending.json"
                )
            )
        {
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
    let mut pending = if present(&pending_path)? {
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
    pending.grant.cluster = pending.grant.cluster.with_local_peer(&root)?;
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
    if membership.cluster.libp2p.is_some() {
        crate::host::atomic_json(&root.join("membership.json"), &membership)?;
        super::peers::bind_locked(&root, role).await?;
    }
    let result = verify_as(&membership, role).await?;
    crate::host::atomic_json(&root.join("membership.json"), &membership)?;
    remove_synced(&pending_path)?;
    Ok(result)
}

/// Verify retained node credentials and, when enabled, its current peer binding.
pub async fn probe(root: &Path) -> io::Result<MemberInfo> {
    probe_as(root, Role::Worker).await
}

pub(super) async fn probe_as(root: &Path, role: Role) -> io::Result<MemberInfo> {
    let membership = load_membership_as(root, role)?;
    let network = super::p2p::Network::client(root, &membership.cluster).await?;
    let result = async {
        let info = verify_as(&membership, role).await?;
        if membership.cluster.libp2p.is_some() {
            super::peers::local_binding(root, &membership).await?;
        }
        Ok(info)
    }
    .await;
    super::p2p::Network::finish(network, result).await
}

/// Rotate the worker key and certificate, retaining a replayable renewal request.
pub async fn renew(root: &Path) -> io::Result<MemberInfo> {
    let _lock = lock(root)?;
    let membership = load_membership(root)?;
    let network = super::p2p::Network::client(root, &membership.cluster).await?;
    let result = renew_locked(root).await;
    super::p2p::Network::finish(network, result).await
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
            Role::Controller => {
                return Err(io::Error::other(
                    "controllers do not use worker credential flows",
                ));
            }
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
    if membership.cluster.libp2p.is_some() {
        crate::host::atomic_json(&root.join("membership.json"), &membership)?;
        super::peers::bind_locked(root, role).await?;
    }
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
