use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_cluster_protocol::{Enrollment, Grant, TOKEN_LENGTH};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, present, remove_synced};
use capsid_identity::{Certificate, Info, MemberInfo, Membership, SigningRequest, private_read};
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use capsid_p2p::{Config, Identity, PeerId};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use serde::{Deserialize, Serialize};

use crate::{
    load_membership, lock,
    node::publish,
    p2p::{self, Network, PeerTraffic},
    peers, verify,
};

#[derive(Serialize, Deserialize)]
struct Pending {
    grant: Grant,
    node: NodeId,
    key: String,
    #[serde(with = "capsid_core::encoding")]
    csr: Vec<u8>,
}

pub(crate) fn pending_authority(root: &StateRoot) -> Result<Option<(Info, Role)>> {
    let Some(pending) = private_read::<Pending>(&root.enrollment_pending()).ignore_not_found()?
    else {
        return Ok(None);
    };
    pending.grant.cluster.validate()?;
    Ok(Some((pending.grant.cluster, pending.grant.role)))
}

pub async fn join(
    root: &StateRoot,
    grant_file: &Path,
    profile: Option<&Config>,
    role: Role,
) -> Result<MemberInfo> {
    let grant: Grant = private_read(grant_file)?;
    grant.cluster.validate()?;
    if grant.role != role || grant.token.len() != TOKEN_LENGTH {
        return Err(Error::invalid(
            "enrollment requires a valid credential for the selected node role",
        ));
    }

    let _lock = lock(root)?;
    let root = StateRoot::new(fs::canonicalize(root)?);
    prepare_enrollment(&root, &grant, profile, role)?;
    let network = Network::client(&root, &grant.cluster).await?;
    let result = join_locked(root, grant, role).await;
    Network::finish(network, result).await
}

fn prepare_enrollment(
    root: &StateRoot,
    grant: &Grant,
    supplied: Option<&Config>,
    role: Role,
) -> Result<()> {
    if present(&root.membership())? {
        return check_enrolled(root, grant, supplied, role);
    }

    check_empty_state(root, grant)?;
    capsid_worker_journal::check_controller_binding(root)?;
    capsid_worker_journal::check_enrollment_state(
        root,
        grant.cluster.id,
        &ContentDigest::of(grant.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    check_pending(root, grant)?;
    match grant.cluster.libp2p {
        Some(controller) => install_enrolled_profile(root, grant, supplied, controller),
        None => {
            if supplied.is_some() || present(&root.peer())? {
                return Err(Error::invalid("enrollment grant does not enable libp2p"));
            }
            Ok(())
        }
    }
}

fn check_enrolled(
    root: &StateRoot,
    grant: &Grant,
    supplied: Option<&Config>,
    role: Role,
) -> Result<()> {
    let membership = load_membership(root, role)?;
    if !membership.cluster.same_authority(&grant.cluster) {
        return Err(Error::conflict(
            "node already belongs to a different cluster authority",
        ));
    }

    match grant.cluster.libp2p {
        Some(_) => {
            let identity = Identity::load(&root.peer())?;
            let retained: Config = private_read(&root.peer().config())?;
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

// A node joins from fresh state; only files the node writes before enrollment
// may already exist.
fn check_empty_state(root: &StateRoot, grant: &Grant) -> Result<()> {
    let worker_db = root.worker_db();
    let mut allowed = vec![
        root.daemon_lock(),
        root.network_protection(),
        root.network_protection_lock(),
        root.enrollment_pending(),
        sidecar(&worker_db, "-wal"),
        sidecar(&worker_db, "-shm"),
        worker_db,
    ];
    if grant.cluster.libp2p.is_some() {
        allowed.push(root.peer().into());
    }

    for entry in fs::read_dir(root)? {
        if !allowed.contains(&entry?.path()) {
            return Err(Error::conflict(
                "node enrollment requires empty state; unrelated standalone state cannot be merged",
            ));
        }
    }
    Ok(())
}

fn sidecar(database: &Path, suffix: &str) -> PathBuf {
    let mut path = database.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

fn check_pending(root: &StateRoot, grant: &Grant) -> Result<()> {
    let Some(pending) = private_read::<Pending>(&root.enrollment_pending()).ignore_not_found()?
    else {
        if grant.expires_at <= UnixMillis::now() {
            return Err(Error::denied("enrollment credential has expired"));
        }
        return Ok(());
    };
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
    root: &StateRoot,
    grant: &Grant,
    supplied: Option<&Config>,
    controller: PeerId,
) -> Result<()> {
    let identity = if present(&root.peer().identity())? {
        Identity::load(&root.peer())?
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
        None => private_read(&root.peer().config()).map_err(|error| {
            let error = Error::from(error);
            Error::failure(error.category(), "libp2p enrollment requires --peer-config")
                .with_source(error)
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

async fn join_locked(root: StateRoot, grant: Grant, role: Role) -> Result<MemberInfo> {
    if present(&root.membership())? {
        return resume_enrolled(&root, &grant, role).await;
    }

    check_empty_state(&root, &grant)?;
    capsid_worker_journal::check_controller_binding(&root)?;
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    if !journal.list()?.is_empty() {
        return Err(Error::conflict("worker execution journal is not empty"));
    }

    let node = journal.node_id()?;
    journal.join_cluster(
        grant.cluster.id,
        &ContentDigest::of(grant.cluster.ca_certificate.as_bytes()),
        role,
    )?;
    drop(journal);
    let pending = pending_enrollment(&root, grant, node)?;
    let request = Enrollment {
        cluster: pending.grant.cluster.id,
        node,
        role,
        token: pending.grant.token.clone(),
        csr: pending.csr,
    };
    let certificate: Certificate =
        capsid_cluster_protocol::call(&root, &pending.grant.cluster, None, &request).await?;
    if certificate.member.cluster != pending.grant.cluster.id
        || certificate.member.node != node
        || certificate.member.role != role
    {
        return Err(Error::conflict(
            "enrollment certificate does not match the node request",
        ));
    }

    let membership = Membership {
        cluster: pending.grant.cluster,
        key: pending.key,
        certificate,
    };
    publish(&root, &membership, role).await?;
    let result = verify(&root, &membership, role).await?;
    capsid_host::atomic_json(&root.membership(), &membership)?;
    remove_synced(&root.enrollment_pending())?;
    Ok(result)
}

async fn resume_enrolled(root: &StateRoot, grant: &Grant, role: Role) -> Result<MemberInfo> {
    let member = load_membership(root, role)?;
    if !member.cluster.same_authority(&grant.cluster) {
        return Err(Error::conflict(
            "node already belongs to a different cluster",
        ));
    }

    if member.cluster.libp2p.is_some() {
        peers::bind_locked(root, role).await?;
    }

    let result = verify(root, &member, role).await?;
    remove_synced(&root.enrollment_pending()).ignore_not_found()?;
    Ok(result)
}

fn pending_enrollment(root: &StateRoot, grant: Grant, node: NodeId) -> Result<Pending> {
    let path = root.enrollment_pending();
    if let Some(pending) = private_read::<Pending>(&path).ignore_not_found()? {
        if pending.node != node
            || serde_json::to_vec(&pending.grant)? != serde_json::to_vec(&grant)?
        {
            return Err(Error::conflict(
                "resume enrollment with its original node state and credential",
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
    capsid_host::atomic_json(&path, &pending)?;
    Ok(pending)
}
