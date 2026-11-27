use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

use cell_model::{NodeId, RequestId};
use cell_p2p::{Config, Identity, PeerId};
use cell_protocol::ErrorReport;
use rcgen::KeyPair;
use serde::{Deserialize, Serialize};
use cell_model::cluster::{Endpoint, Role};

use super::{
    Certificate, Enrollment, Grant, Info, MemberInfo, Renewal, digest,
    p2p::{Network, PeerTraffic},
    pki, present, private_read, transport,
};
use crate::{
    cluster::{pki::Credentials, transport::Route},
    diagnostic,
    error::{Error, Result},
    host::{self, IgnoreNotFound, StateLayout},
    store::WorkerJournal,
};

#[derive(Serialize, Deserialize)]
struct Pending {
    grant: Grant,
    node: NodeId,
    key: String,
    #[serde(with = "cell_protocol::encoding")]
    csr: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Membership {
    pub(crate) cluster: Info,
    pub(crate) key: String,
    pub(crate) certificate: Certificate,
}

impl Membership {
    pub(crate) fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate.certificate,
            key: &self.key,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct PendingRenewal {
    request: Renewal,
    key: String,
}

pub(crate) fn pending_authority(root: &Path) -> Result<Option<(Info, Role)>> {
    let path = root.enrollment_pending();
    if !present(&path)? {
        return Ok(None);
    }

    let pending: Pending = private_read(&path)?;
    pending.grant.cluster.validate()?;
    Ok(Some((pending.grant.cluster, pending.grant.role)))
}

pub(crate) fn load_membership(root: &Path) -> Result<Membership> {
    load_membership_as(root, Role::Worker)
}

const CONTROLLERS: &str = "controllers.json";

pub(crate) fn save_controllers(root: &Path, controllers: &[Endpoint]) -> Result<()> {
    let path = root.join(CONTROLLERS);
    if private_read::<Vec<Endpoint>>(&path)
        .ignore_not_found()?
        .as_deref()
        == Some(controllers)
    {
        return Ok(());
    }
    Ok(host::atomic_json(&path, &controllers)?)
}

pub(crate) fn load_membership_as(root: &Path, role: Role) -> Result<Membership> {
    let mut member: Membership = private_read(&root.membership())?;
    if let Some(controllers) = private_read::<Vec<Endpoint>>(&root.join(CONTROLLERS))
        .ignore_not_found()?
        .filter(|controllers| !controllers.is_empty())
    {
        member.cluster.controllers = controllers;
    }

    member.cluster = member.cluster.with_local_peer(root)?;
    if member.certificate.member.role != role {
        return Err(Error::internal("node credentials have a different role"));
    }

    crate::store::check_worker_cluster(
        root,
        member.certificate.member.node,
        member.cluster.id,
        &digest(member.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    Ok(member)
}

pub(crate) struct EnrollmentLock {
    file: File,
}

impl Drop for EnrollmentLock {
    fn drop(&mut self) {
        // A concurrent fork can retain the open file description until exec.
        // Release ownership explicitly rather than waiting for its last close.
        if let Err(error) = self.file.unlock() {
            diagnostic::error!("worker enrollment lock release: {}", error.report());
        }
    }
}

pub(crate) fn lock(root: &Path) -> Result<EnrollmentLock> {
    host::private_directory(root)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("daemon.lock"))?;
    lock.try_lock().map_err(|_| {
        Error::internal("stop the daemon before changing worker enrollment credentials")
    })?;
    Ok(EnrollmentLock { file: lock })
}

// One process owns a node's enrollment, and a node starts only after any
// credential recovery has finished.
pub(crate) fn lock_node(root: &Path) -> Result<EnrollmentLock> {
    let lock = lock(root)?;
    if present(&root.recovery_pending())? {
        return Err(Error::conflict(
            "finish pending credential recovery before starting this node",
        ));
    }
    Ok(lock)
}

// Starts the node's peer runtime and brings its credentials and peer binding up
// to date. The runtime is stopped again if that fails.
pub(crate) async fn start_peer(
    root: &Path,
    role: Role,
    traffic: PeerTraffic,
) -> Result<Option<Network>> {
    let member = load_membership_as(root, role)?;
    let network = Network::start(root, &member.cluster, traffic)?;
    let current = async {
        if present(&root.renewal_pending())? {
            renew_as_locked(root, role).await?;
        }

        if network.is_some() {
            super::peers::bind_locked(root, role).await?;
        }
        Ok(())
    }
    .await;
    match current {
        Ok(()) => Ok(network),
        Err(error) => Network::finish(network, Err(error)).await,
    }
}

pub(crate) fn remove_synced(path: &Path) -> Result<()> {
    fs::remove_file(path)?;
    Ok(host::sync_parent(path)?)
}

pub(crate) async fn verify_as(membership: &Membership, role: Role) -> Result<MemberInfo> {
    let actual: MemberInfo = transport::request(
        &membership.cluster,
        Some(membership.credentials()),
        Route::identity(role)?,
        &(),
    )
    .await?;
    let expected = &membership.certificate.member;
    if actual.cluster != membership.cluster.id
        || actual.node != expected.node
        || actual.role != role
        || actual.certificate_sha256 != expected.certificate_sha256
    {
        return Err(Error::internal(
            "controller returned a different worker certificate identity",
        ));
    }
    Ok(actual)
}

pub async fn join(root: &Path, grant_file: &Path, profile: Option<&Config>) -> Result<MemberInfo> {
    join_as(root, grant_file, profile, Role::Worker).await
}

pub(crate) async fn join_as(
    root: &Path,
    grant_file: &Path,
    profile: Option<&Config>,
    role: Role,
) -> Result<MemberInfo> {
    let grant: Grant = private_read(grant_file)?;
    grant.cluster.validate()?;
    if grant.role != role || grant.token.len() != 64 {
        return Err(Error::internal(
            "enrollment requires a valid credential for the selected node role",
        ));
    }

    let _lock = lock(root)?;
    let root = fs::canonicalize(root)?;
    prepare_enrollment(&root, &grant, profile, role)?;
    let mut grant = grant;
    grant.cluster = grant.cluster.with_local_peer(&root)?;
    let network = Network::client(&root, &grant.cluster).await?;
    let result = join_locked(root, grant, role).await;
    Network::finish(network, result).await
}

fn prepare_enrollment(
    root: &Path,
    grant: &Grant,
    supplied: Option<&Config>,
    role: Role,
) -> Result<()> {
    if present(&root.membership())? {
        return check_enrolled(root, grant, supplied, role);
    }

    check_empty_state(root, grant)?;
    crate::store::check_controller_binding(root)?;
    crate::store::check_enrollment_state(
        root,
        grant.cluster.id,
        &digest(grant.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    check_pending(root, grant)?;
    match grant.cluster.libp2p {
        Some(controller) => install_enrolled_profile(root, grant, supplied, controller),
        None => {
            if supplied.is_some() || present(&root.join("peer"))? {
                return Err(Error::invalid("enrollment grant does not enable libp2p"));
            }
            Ok(())
        }
    }
}

fn check_enrolled(root: &Path, grant: &Grant, supplied: Option<&Config>, role: Role) -> Result<()> {
    let membership = load_membership_as(root, role)?;
    if !membership.cluster.same_authority(&grant.cluster) {
        return Err(Error::internal(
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
                PeerTraffic::Control,
            )?;
            if let Some(supplied) = supplied
                && serde_json::to_vec(&super::p2p::normalize_peer_profile(supplied)?)?
                    != serde_json::to_vec(&retained.config)?
            {
                return Err(Error::internal(
                    "enrolled peer profile changes require configure-peer",
                ));
            }
            Ok(())
        }
        None if supplied.is_some() => {
            Err(Error::internal("enrollment grant does not enable libp2p"))
        }
        None => Ok(()),
    }
}

fn check_empty_state(root: &Path, grant: &Grant) -> Result<()> {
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
            return Err(Error::internal(
                "node enrollment requires empty state; unrelated standalone state cannot be merged",
            ));
        }
    }
    Ok(())
}

fn check_pending(root: &Path, grant: &Grant) -> Result<()> {
    let pending_path = root.enrollment_pending();
    if !present(&pending_path)? {
        if grant.expires_at <= super::now()? {
            return Err(Error::internal("enrollment credential has expired"));
        }
        return Ok(());
    }

    let pending: Pending = private_read(&pending_path)?;
    if !pending.grant.cluster.same_authority(&grant.cluster)
        || pending.grant.role != grant.role
        || pending.grant.expires_at != grant.expires_at
        || pending.grant.token != grant.token
    {
        return Err(Error::internal(
            "resume enrollment with its original node state and credential",
        ));
    }
    Ok(())
}

fn install_enrolled_profile(
    root: &Path,
    grant: &Grant,
    supplied: Option<&Config>,
    controller: PeerId,
) -> Result<()> {
    let directory = root.join("peer");
    let identity_path = directory.join("identity.json");
    let identity = if present(&identity_path)? {
        Identity::load(&directory)?
    } else {
        Identity::generate()
    };
    if identity.peer_id() == controller {
        return Err(Error::invalid(
            "enrolled node cannot reuse the controller peer identity",
        ));
    }

    let profile = match supplied {
        Some(profile) => profile.clone(),
        None => private_read(&directory.join("config.json"))
            .map_err(|error| error.context("libp2p enrollment requires --peer-config"))?,
    };
    let prepared = super::p2p::prepare_profile(
        &profile,
        &grant.cluster,
        identity.peer_id(),
        PeerTraffic::Control,
    )?;
    super::p2p::install_prepared(root, &identity, &prepared)
}

async fn join_locked(root: PathBuf, grant: Grant, role: Role) -> Result<MemberInfo> {
    if present(&root.membership())? {
        let member = load_membership_as(&root, role)?;
        if !member.cluster.same_authority(&grant.cluster) {
            return Err(Error::internal(
                "worker already belongs to a different cluster",
            ));
        }

        if member.cluster.libp2p.is_some() {
            super::peers::bind_locked(&root, role).await?;
        }

        let result = verify_as(&member, role).await?;
        if present(&root.enrollment_pending())? {
            remove_synced(&root.enrollment_pending())?;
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
            return Err(Error::internal(
                "worker enrollment requires empty state; unrelated standalone state cannot be merged",
            ));
        }
    }

    crate::store::check_controller_binding(&root)?;
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    if !journal.list()?.is_empty() {
        return Err(Error::internal("worker execution journal is not empty"));
    }

    let node = journal.node_id()?;
    journal.join_cluster(
        grant.cluster.id,
        &digest(grant.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    drop(journal);
    let pending_path = root.enrollment_pending();
    let mut pending = if present(&pending_path)? {
        let pending: Pending = private_read(&pending_path)?;
        if pending.node != node
            || digest(&serde_json::to_vec(&pending.grant)?) != digest(&serde_json::to_vec(&grant)?)
        {
            return Err(Error::internal(
                "resume enrollment with its original worker state and credential",
            ));
        }
        pending
    } else {
        let key = KeyPair::generate()?;
        let pending = Pending {
            grant,
            node,
            csr: pki::csr(&key)?,
            key: key.serialize_pem(),
        };
        host::atomic_json(&pending_path, &pending)?;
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
    let certificate: Certificate =
        transport::request(&pending.grant.cluster, None, Route::Enroll, &request).await?;
    if certificate.member.cluster != pending.grant.cluster.id
        || certificate.member.node != node
        || certificate.member.role != role
    {
        return Err(Error::internal(
            "enrollment certificate does not match the worker request",
        ));
    }

    let membership = Membership {
        cluster: pending.grant.cluster,
        key: pending.key,
        certificate,
    };
    if membership.cluster.libp2p.is_some() {
        host::atomic_json(&root.membership(), &membership)?;
        super::peers::bind_locked(&root, role).await?;
    }

    let result = verify_as(&membership, role).await?;
    host::atomic_json(&root.membership(), &membership)?;
    remove_synced(&pending_path)?;
    Ok(result)
}

pub async fn probe(root: &Path) -> Result<MemberInfo> {
    probe_as(root, Role::Worker).await
}

pub(crate) async fn probe_as(root: &Path, role: Role) -> Result<MemberInfo> {
    let membership = load_membership_as(root, role)?;
    let network = Network::client(root, &membership.cluster).await?;
    let result = async {
        let info = verify_as(&membership, role).await?;
        if membership.cluster.libp2p.is_some() {
            super::peers::local_binding(root, &membership).await?;
        }
        Ok(info)
    }
    .await;
    Network::finish(network, result).await
}

pub async fn renew(root: &Path) -> Result<MemberInfo> {
    let _lock = lock(root)?;
    let membership = load_membership(root)?;
    let network = Network::client(root, &membership.cluster).await?;
    let result = renew_locked(root).await;
    Network::finish(network, result).await
}

pub(crate) async fn renew_locked(root: &Path) -> Result<MemberInfo> {
    renew_as_locked(root, Role::Worker).await
}

pub(crate) async fn renew_as_locked(root: &Path, role: Role) -> Result<MemberInfo> {
    if present(&root.recovery_pending())? {
        return Err(Error::internal(
            "finish pending credential recovery before renewing",
        ));
    }

    let mut membership = load_membership_as(root, role)?;
    let path = root.renewal_pending();
    let pending = if present(&path)? {
        private_read::<PendingRenewal>(&path)?
    } else {
        let key = KeyPair::generate()?;
        let pending = PendingRenewal {
            request: Renewal {
                request_id: RequestId::new(),
                csr: pki::csr(&key)?,
            },
            key: key.serialize_pem(),
        };
        host::atomic_json(&path, &pending)?;
        pending
    };
    let certificate: Certificate = transport::request(
        &membership.cluster,
        Some(membership.credentials()),
        Route::renew(role)?,
        &pending.request,
    )
    .await?;
    if certificate.member.node != membership.certificate.member.node
        || certificate.member.cluster != membership.cluster.id
        || certificate.member.role != role
    {
        return Err(Error::internal(
            "renewal certificate does not match the enrolled worker",
        ));
    }

    membership.key = pending.key;
    membership.certificate = certificate;
    if membership.cluster.libp2p.is_some() {
        host::atomic_json(&root.membership(), &membership)?;
        super::peers::bind_locked(root, role).await?;
    }

    let result = verify_as(&membership, role).await?;
    host::atomic_json(&root.membership(), &membership)?;
    remove_synced(&path)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;

    #[test]
    fn test_releasing_enrollment_lock_releases_inherited_descriptor_ownership() -> testing::Result {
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
