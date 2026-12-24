use capsid_cluster_protocol::{AsNode, IdentityQuery, node_role};
use capsid_core::{ErrorReport as _, IgnoreNotFound, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot, present};
use capsid_identity::{ControlTransport, MemberInfo, Membership, private_read};
use capsid_model::cluster::{Endpoint, Role};
use capsid_protocol::ContentDigest;

use crate::{
    p2p::{Network, PeerTraffic},
    peers,
    renewal::{expired, fatal, renew_locked},
};

pub(crate) fn save_controllers(root: &StateRoot, controllers: &[Endpoint]) -> Result<()> {
    let path = root.controller_endpoints();
    if private_read::<Vec<Endpoint>>(&path)
        .ignore_not_found()?
        .as_deref()
        == Some(controllers)
    {
        return Ok(());
    }
    Ok(capsid_host::atomic_json(&path, &controllers)?)
}

// Tells a stopped member where the controllers of its cluster are now. It hears of
// every later change from them.
pub fn set_controllers(
    root: &StateRoot,
    role: Role,
    controllers: Vec<Endpoint>,
) -> Result<MemberInfo> {
    let _lock = lock(root)?;
    let mut member = load_membership(root, role)?;
    if member.cluster.control_transport == ControlTransport::Libp2p {
        return Err(Error::unsupported(
            "a member that reaches its controller over libp2p finds it by its peer ID, at any address",
        ));
    }

    member.cluster.controllers.clone_from(&controllers);
    member.cluster.validate()?;
    save_controllers(root, &controllers)?;
    Ok(member.certificate.member)
}

pub fn load_membership(root: &StateRoot, role: Role) -> Result<Membership> {
    let member = read_membership(root)?;
    if member.certificate.member.role != role {
        return Err(Error::invalid("node credentials have a different role"));
    }

    check_journal(root, &member)?;
    Ok(member)
}

// The node's membership under the role its certificate names.
pub(crate) fn load_enrolled(root: &StateRoot) -> Result<Membership> {
    let member = read_membership(root)?;
    check_journal(root, &member)?;
    Ok(member)
}

fn read_membership(root: &StateRoot) -> Result<Membership> {
    let mut member: Membership = private_read(&root.membership())?;
    if let Some(controllers) = private_read::<Vec<Endpoint>>(&root.controller_endpoints())
        .ignore_not_found()?
        .filter(|controllers| !controllers.is_empty())
    {
        member.cluster.controllers = controllers;
    }

    member.cluster.validate()?;
    Ok(member)
}

fn check_journal(root: &StateRoot, member: &Membership) -> Result<()> {
    capsid_worker_journal::check_worker_cluster(
        root,
        member.node(),
        member.cluster.id,
        &ContentDigest::of(member.cluster.ca_certificate.as_bytes()),
        member.certificate.member.role,
    )?;
    Ok(())
}

pub fn lock(root: &StateRoot) -> Result<FileLock> {
    capsid_host::lock_state(root)?
        .ok_or_else(|| Error::busy("stop the daemon before changing node enrollment credentials"))
}

// One process owns a node's enrollment, and a node starts only after any
// credential recovery has finished.
pub fn lock_node(root: &StateRoot) -> Result<FileLock> {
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
pub async fn start_peer(
    root: &StateRoot,
    role: Role,
    traffic: PeerTraffic,
) -> Result<Option<Network>> {
    let member = load_membership(root, role)?;
    let network = Network::start(root, &member.cluster, traffic)?;
    let current = async {
        let expired = expired(&member);
        if expired || present(&root.renewal_pending())? {
            match renew_locked(root, role).await {
                Err(error) if !fatal(&error) => {
                    diagnostic::warning!(
                        "renewing the certificate of this {role}: {}",
                        error.report()
                    );
                    // The running node goes on trying, and binds its peer then.
                    if expired {
                        return Ok(());
                    }
                }
                renewed => drop(renewed?),
            }
        }

        if network.is_some() {
            peers::bind_locked(root, role).await?;
        }
        Ok(())
    }
    .await;
    match current {
        Ok(()) => Ok(network),
        Err(error) => Network::finish(network, Err(error)).await,
    }
}

pub async fn verify(root: &StateRoot, membership: &Membership, role: Role) -> Result<MemberInfo> {
    let actual: MemberInfo = capsid_cluster_protocol::call(
        root,
        &membership.cluster,
        Some(membership.credentials()),
        &AsNode {
            role: node_role(role)?,
            request: &IdentityQuery,
        },
    )
    .await?;
    let expected = &membership.certificate.member;
    if actual.cluster != membership.cluster.id
        || actual.node != expected.node
        || actual.role != role
        || actual.certificate_sha256 != expected.certificate_sha256
    {
        return Err(Error::conflict(
            "controller returned a different node certificate identity",
        ));
    }
    Ok(actual)
}

// A libp2p node binds its peer key with the new credentials before the
// identity check, which travels over that binding.
pub(crate) async fn publish(root: &StateRoot, membership: &Membership, role: Role) -> Result<()> {
    if membership.cluster.libp2p.is_some() {
        capsid_host::atomic_json(&root.membership(), membership)?;
        peers::bind_locked(root, role).await?;
    }
    Ok(())
}

pub async fn probe(root: &StateRoot, role: Role) -> Result<MemberInfo> {
    let membership = load_membership(root, role)?;
    let network = Network::client(root, &membership.cluster).await?;
    let result = async {
        let info = verify(root, &membership, role).await?;
        if membership.cluster.libp2p.is_some() {
            peers::local_binding(root, &membership).await?;
        }
        Ok(info)
    }
    .await;
    Network::finish(network, result).await
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_host::StateRoot;

    use crate::lock;

    #[test]
    fn test_releasing_enrollment_lock_releases_inherited_descriptor_ownership() -> Result {
        let root = tempfile::tempdir()?;
        let directory = StateRoot::new(root.path().join("worker"));
        let owner = lock(&directory)?;
        assert!(lock(&directory).is_err());
        let inherited = owner.try_clone()?;
        drop(owner);
        let _replacement = lock(&directory)?;
        drop(inherited);
        Ok(())
    }
}
