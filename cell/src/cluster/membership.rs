use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use cell_host::{IgnoreNotFound, StateLayout, diagnostic};
use cell_identity::{Certificate, Credentials, Info, MemberInfo, SigningRequest, private_read};
use cell_model::{
    Category, NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use cell_p2p::{Config, Identity, PeerId};
use cell_protocol::{ErrorReport, reason};
use cell_store::WorkerJournal;
use serde::{Deserialize, Serialize};

use super::{
    Enrollment, Grant, Renewal, digest,
    p2p::{self, Network, PeerTraffic},
    present, transport,
};
use crate::{
    cluster::transport::Route,
    error::{Error, Result},
};

pub(crate) const RENEW_BEFORE: Duration = Duration::from_secs(3600);

const RENEW_RETRY: Duration = Duration::from_secs(30);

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

pub(crate) fn save_controllers(root: &Path, controllers: &[Endpoint]) -> Result<()> {
    let path = root.controller_endpoints();
    if private_read::<Vec<Endpoint>>(&path)
        .ignore_not_found()?
        .as_deref()
        == Some(controllers)
    {
        return Ok(());
    }
    Ok(cell_host::atomic_json(&path, &controllers)?)
}

// A running node's membership. It renews the certificate an hour before expiry,
// or sooner when an earlier renewal is still pending. An expired certificate or
// a rejected renewal is fatal; other failures are kept in `error` and retried.
pub(crate) struct Renewer {
    root: PathBuf,
    role: Role,
    membership: Membership,
    retry_at: Instant,
    error: Option<String>,
}

impl Renewer {
    pub(crate) fn load(root: &Path, role: Role) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            role,
            membership: load_membership(root, role)?,
            retry_at: Instant::now(),
            error: None,
        })
    }

    pub(crate) fn membership(&self) -> &Membership {
        &self.membership
    }

    pub(crate) fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    pub(crate) async fn renew(&mut self) -> Result<&Membership> {
        let expires_at = self.membership.certificate.member.expires_at;
        let remaining = expires_at.duration_since(UnixMillis::now());
        if remaining.is_zero() {
            return Err(Error::denied(
                "node certificate expired; recover credentials with the operator before restarting",
            ));
        }

        let due = remaining <= RENEW_BEFORE || present(&self.root.renewal_pending())?;
        if !due || Instant::now() < self.retry_at {
            return Ok(&self.membership);
        }

        match renew_locked(&self.root, self.role).await {
            Ok(_) => {
                self.membership = load_membership(&self.root, self.role)?;
                self.error = None;
            }
            Err(error)
                if matches!(
                    error.category(),
                    Category::PermissionDenied | Category::InvalidInput
                ) =>
            {
                return Err(error);
            }
            Err(error) => {
                self.error = Some(reason::of(&error));
                self.retry_at = Instant::now() + RENEW_RETRY;
            }
        }
        Ok(&self.membership)
    }

    pub(crate) fn save_controllers(&mut self, controllers: &[Endpoint]) -> Result<()> {
        save_controllers(&self.root, controllers)?;
        if !controllers.is_empty() {
            controllers.clone_into(&mut self.membership.cluster.controllers);
        }
        Ok(())
    }
}

pub(crate) fn load_membership(root: &Path, role: Role) -> Result<Membership> {
    let mut member: Membership = private_read(&root.membership())?;
    if let Some(controllers) = private_read::<Vec<Endpoint>>(&root.controller_endpoints())
        .ignore_not_found()?
        .filter(|controllers| !controllers.is_empty())
    {
        member.cluster.controllers = controllers;
    }

    member.cluster = with_local_peer(member.cluster, root)?;
    if member.certificate.member.role != role {
        return Err(Error::invalid("node credentials have a different role"));
    }

    cell_store::check_worker_cluster(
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
    cell_host::private_directory(root)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("daemon.lock"))?;
    lock.try_lock().map_err(|_| {
        Error::busy("stop the daemon before changing worker enrollment credentials")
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
    let member = load_membership(root, role)?;
    let network = Network::start(root, &member.cluster, traffic)?;
    let current = async {
        if present(&root.renewal_pending())? {
            renew_locked(root, role).await?;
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
    Ok(cell_host::sync_parent(path)?)
}

pub(crate) async fn verify(membership: &Membership, role: Role) -> Result<MemberInfo> {
    let actual: MemberInfo = transport::request(
        &membership.cluster,
        Some(membership.credentials()),
        Route::Identity(node_role(role)?),
        &(),
    )
    .await?;
    let expected = &membership.certificate.member;
    if actual.cluster != membership.cluster.id
        || actual.node != expected.node
        || actual.role != role
        || actual.certificate_sha256 != expected.certificate_sha256
    {
        return Err(Error::conflict(
            "controller returned a different worker certificate identity",
        ));
    }
    Ok(actual)
}

pub async fn join(
    root: &Path,
    grant_file: &Path,
    profile: Option<&Config>,
    role: Role,
) -> Result<MemberInfo> {
    let grant: Grant = private_read(grant_file)?;
    grant.cluster.validate()?;
    if grant.role != role || grant.token.len() != 64 {
        return Err(Error::invalid(
            "enrollment requires a valid credential for the selected node role",
        ));
    }

    let _lock = lock(root)?;
    let root = fs::canonicalize(root)?;
    prepare_enrollment(&root, &grant, profile, role)?;
    let mut grant = grant;
    grant.cluster = with_local_peer(grant.cluster, &root)?;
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
    cell_store::check_controller_binding(root)?;
    cell_store::check_enrollment_state(
        root,
        grant.cluster.id,
        &digest(grant.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    check_pending(root, grant)?;
    match grant.cluster.libp2p {
        Some(controller) => install_enrolled_profile(root, grant, supplied, controller),
        None => {
            if supplied.is_some() || present(&root.peer_directory())? {
                return Err(Error::invalid("enrollment grant does not enable libp2p"));
            }
            Ok(())
        }
    }
}

fn check_enrolled(root: &Path, grant: &Grant, supplied: Option<&Config>, role: Role) -> Result<()> {
    let membership = load_membership(root, role)?;
    if !membership.cluster.same_authority(&grant.cluster) {
        return Err(Error::conflict(
            "node already belongs to a different cluster authority",
        ));
    }

    match grant.cluster.libp2p {
        Some(_) => {
            let identity = Identity::load(&root.peer_directory())?;
            let retained: Config = private_read(&root.peer_config())?;
            let retained = p2p::prepare_profile(
                &retained,
                &grant.cluster,
                identity.peer_id(),
                PeerTraffic::Control,
            )?;
            if let Some(supplied) = supplied
                && serde_json::to_vec(&p2p::normalize_peer_profile(supplied)?)?
                    != serde_json::to_vec(&retained.config)?
            {
                return Err(Error::invalid(
                    "enrolled peer profile changes require configure-peer",
                ));
            }
            Ok(())
        }
        None if supplied.is_some() => {
            Err(Error::invalid("enrollment grant does not enable libp2p"))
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
            return Err(Error::conflict(
                "node enrollment requires empty state; unrelated standalone state cannot be merged",
            ));
        }
    }
    Ok(())
}

fn check_pending(root: &Path, grant: &Grant) -> Result<()> {
    let pending_path = root.enrollment_pending();
    if !present(&pending_path)? {
        if grant.expires_at <= UnixMillis::now() {
            return Err(Error::denied("enrollment credential has expired"));
        }
        return Ok(());
    }

    let pending: Pending = private_read(&pending_path)?;
    if !pending.grant.cluster.same_authority(&grant.cluster)
        || pending.grant.role != grant.role
        || pending.grant.expires_at != grant.expires_at
        || pending.grant.token != grant.token
    {
        return Err(Error::conflict(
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
    let directory = root.peer_directory();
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
        None => private_read(&directory.join("config.json")).map_err(|error| {
            Error::from(error).context("libp2p enrollment requires --peer-config")
        })?,
    };
    let prepared = p2p::prepare_profile(
        &profile,
        &grant.cluster,
        identity.peer_id(),
        PeerTraffic::Control,
    )?;
    p2p::install_prepared(root, &identity, &prepared)
}

async fn join_locked(root: PathBuf, grant: Grant, role: Role) -> Result<MemberInfo> {
    if present(&root.membership())? {
        return resume_enrolled(&root, &grant, role).await;
    }

    check_empty_state(&root, &grant)?;
    cell_store::check_controller_binding(&root)?;
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    if !journal.list()?.is_empty() {
        return Err(Error::conflict("worker execution journal is not empty"));
    }

    let node = journal.node_id()?;
    journal.join_cluster(
        grant.cluster.id,
        &digest(grant.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    drop(journal);
    let mut pending = pending_enrollment(&root, grant, node)?;
    pending.grant.cluster = with_local_peer(pending.grant.cluster, &root)?;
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
        return Err(Error::conflict(
            "enrollment certificate does not match the worker request",
        ));
    }

    let membership = Membership {
        cluster: pending.grant.cluster,
        key: pending.key,
        certificate,
    };
    publish(&root, &membership, role).await?;
    let result = verify(&membership, role).await?;
    cell_host::atomic_json(&root.membership(), &membership)?;
    remove_synced(&root.enrollment_pending())?;
    Ok(result)
}

async fn resume_enrolled(root: &Path, grant: &Grant, role: Role) -> Result<MemberInfo> {
    let member = load_membership(root, role)?;
    if !member.cluster.same_authority(&grant.cluster) {
        return Err(Error::conflict(
            "worker already belongs to a different cluster",
        ));
    }

    if member.cluster.libp2p.is_some() {
        super::peers::bind_locked(root, role).await?;
    }

    let result = verify(&member, role).await?;
    if present(&root.enrollment_pending())? {
        remove_synced(&root.enrollment_pending())?;
    }
    Ok(result)
}

fn pending_enrollment(root: &Path, grant: Grant, node: NodeId) -> Result<Pending> {
    let path = root.enrollment_pending();
    if present(&path)? {
        let pending: Pending = private_read(&path)?;
        if pending.node != node
            || digest(&serde_json::to_vec(&pending.grant)?) != digest(&serde_json::to_vec(&grant)?)
        {
            return Err(Error::conflict(
                "resume enrollment with its original worker state and credential",
            ));
        }
        return Ok(pending);
    }

    let key = SigningRequest::generate()?;
    let pending = Pending {
        grant,
        node,
        csr: key.csr,
        key: key.key,
    };
    cell_host::atomic_json(&path, &pending)?;
    Ok(pending)
}

fn with_local_peer(mut info: Info, root: &Path) -> Result<Info> {
    info.validate()?;
    info.peer_directory = info.libp2p.map(|_| p2p::local_directory(root));
    Ok(info)
}

// A libp2p node binds its peer key with the new credentials before the
// identity check, which travels over that binding.
async fn publish(root: &Path, membership: &Membership, role: Role) -> Result<()> {
    if membership.cluster.libp2p.is_some() {
        cell_host::atomic_json(&root.membership(), membership)?;
        super::peers::bind_locked(root, role).await?;
    }
    Ok(())
}

pub async fn probe(root: &Path, role: Role) -> Result<MemberInfo> {
    let membership = load_membership(root, role)?;
    let network = Network::client(root, &membership.cluster).await?;
    let result = async {
        let info = verify(&membership, role).await?;
        if membership.cluster.libp2p.is_some() {
            super::peers::local_binding(root, &membership).await?;
        }
        Ok(info)
    }
    .await;
    Network::finish(network, result).await
}

pub async fn renew(root: &Path, role: Role) -> Result<MemberInfo> {
    let _lock = lock(root)?;
    let membership = load_membership(root, role)?;
    let network = Network::client(root, &membership.cluster).await?;
    let result = renew_locked(root, role).await;
    Network::finish(network, result).await
}

pub(crate) async fn renew_locked(root: &Path, role: Role) -> Result<MemberInfo> {
    if present(&root.recovery_pending())? {
        return Err(Error::conflict(
            "finish pending credential recovery before renewing",
        ));
    }

    let mut membership = load_membership(root, role)?;
    let path = root.renewal_pending();
    let pending = if present(&path)? {
        private_read::<PendingRenewal>(&path)?
    } else {
        let key = SigningRequest::generate()?;
        let pending = PendingRenewal {
            request: Renewal {
                request_id: RequestId::new(),
                csr: key.csr,
            },
            key: key.key,
        };
        cell_host::atomic_json(&path, &pending)?;
        pending
    };
    let certificate: Certificate = transport::request(
        &membership.cluster,
        Some(membership.credentials()),
        Route::Renew(node_role(role)?),
        &pending.request,
    )
    .await?;
    if certificate.member.node != membership.certificate.member.node
        || certificate.member.cluster != membership.cluster.id
        || certificate.member.role != role
    {
        return Err(Error::conflict(
            "renewal certificate does not match the enrolled worker",
        ));
    }

    membership.key = pending.key;
    membership.certificate = certificate;
    publish(root, &membership, role).await?;
    let result = verify(&membership, role).await?;
    cell_host::atomic_json(&root.membership(), &membership)?;
    remove_synced(&path)?;
    Ok(result)
}

// Workers and proxies hold node credentials; controllers sign them.
pub(crate) fn node_role(role: Role) -> Result<Role> {
    if role == Role::Controller {
        return Err(Error::invalid(
            "controllers do not use worker credential flows",
        ));
    }
    Ok(role)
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
