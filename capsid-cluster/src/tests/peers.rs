use std::time::Duration;

use capsid_host::StateLayout;
use capsid_identity::SigningRequest;
use capsid_model::{RequestId, cluster::Role, time::UnixMillis};
use capsid_authority::Authority;

use capsid_membership::peers::BindRequest;
use capsid_p2p::Identity as PeerIdentity;
use capsid_cluster_protocol::Renewal;
use capsid_cluster_registry::Registry;
use crate::testing::{authority, enroll};

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[test]
fn test_peer_binding_requires_both_keys_and_rejects_conflicting_ownership() -> Result {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().to_owned();
    let authority = authority()?;
    let controller = Authority::isolated(&directory.controller_db())?;
    Registry::initialize(&controller, &authority)?;
    let mut registry = Registry::open(&controller, authority.clone())?;
    let current = UnixMillis::now();
    let first = enroll(&mut registry, Role::Worker, current)?;
    let second = enroll(&mut registry, Role::Worker, current)?;
    let identity = PeerIdentity::create(&temporary.path().peer_directory())?;
    let request = BindRequest::sign(&identity, &first.member, RequestId::new())?;
    assert!(
        registry
            .bind_peer(
                &second.member.certificate_sha256,
                Role::Worker,
                &request,
                current
            )
            .is_err()
    );
    assert!(
        registry
            .bind_peer(
                &first.member.certificate_sha256,
                Role::Proxy,
                &request,
                current
            )
            .is_err()
    );
    let binding = registry.bind_peer(
        &first.member.certificate_sha256,
        Role::Worker,
        &request,
        current,
    )?;
    assert_eq!(binding.peer, identity.peer_id());
    assert_eq!(binding.generation, 1);
    let replay = registry.bind_peer(
        &first.member.certificate_sha256,
        Role::Worker,
        &request,
        current,
    )?;
    assert_eq!(serde_json::to_vec(&binding)?, serde_json::to_vec(&replay)?);
    let conflicting = BindRequest::sign(&identity, &second.member, RequestId::new())?;
    assert!(
        registry
            .bind_peer(
                &second.member.certificate_sha256,
                Role::Worker,
                &conflicting,
                current
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_peer_binding_survives_certificate_renewal_but_not_expiry_or_node_revocation() -> Result {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().to_owned();
    let authority = authority()?;
    let controller = Authority::isolated(&directory.controller_db())?;
    Registry::initialize(&controller, &authority)?;
    let mut registry = Registry::open(&controller, authority.clone())?;
    let current = UnixMillis::now();
    let member = enroll(&mut registry, Role::Worker, current)?;
    let identity = PeerIdentity::create(&temporary.path().peer_directory())?;
    let request = BindRequest::sign(&identity, &member.member, RequestId::new())?;
    registry.bind_peer(
        &member.member.certificate_sha256,
        Role::Worker,
        &request,
        current,
    )?;
    let new_key = SigningRequest::generate()?;
    let renewed = registry.renew(
        &member.member.certificate_sha256,
        &Renewal {
            request_id: RequestId::new(),
            csr: new_key.csr,
        },
        current + Duration::from_secs(1),
        Role::Worker,
    )?;
    let request = BindRequest::sign(&identity, &renewed.member, RequestId::new())?;
    let binding = registry.bind_peer(
        &renewed.member.certificate_sha256,
        Role::Worker,
        &request,
        current + Duration::from_secs(1),
    )?;
    assert_eq!(binding.peer, identity.peer_id());
    assert_eq!(binding.generation, 2);
    assert_eq!(binding.expires_at, renewed.member.expires_at);
    assert!(
        registry
            .bind_peer(
                &renewed.member.certificate_sha256,
                Role::Worker,
                &request,
                renewed.member.expires_at
            )
            .is_err()
    );
    registry.revoke(member.member.node)?;
    assert!(
        registry
            .bind_peer(
                &renewed.member.certificate_sha256,
                Role::Worker,
                &request,
                current + Duration::from_secs(2)
            )
            .is_err()
    );
    assert!(
        registry
            .peer_bindings()?
            .iter()
            .all(|binding| binding.revoked)
    );
    Ok(())
}

#[test]
fn test_peer_key_replacement_requires_explicit_expected_identity_and_retires_old_key() -> Result {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().to_owned();
    let authority = authority()?;
    let controller = Authority::isolated(&directory.controller_db())?;
    Registry::initialize(&controller, &authority)?;
    let mut registry = Registry::open(&controller, authority.clone())?;
    let current = UnixMillis::now();
    let member = enroll(&mut registry, Role::Worker, current)?;
    let old = PeerIdentity::create(&temporary.path().join("old"))?;
    let new = PeerIdentity::create(&temporary.path().join("new"))?;
    let old_request = BindRequest::sign(&old, &member.member, RequestId::new())?;
    registry.bind_peer(
        &member.member.certificate_sha256,
        Role::Worker,
        &old_request,
        current,
    )?;
    let changed = BindRequest::sign(&new, &member.member, RequestId::new())?;
    assert!(
        registry
            .bind_peer(
                &member.member.certificate_sha256,
                Role::Worker,
                &changed,
                current
            )
            .is_err()
    );
    assert!(
        registry
            .replace_peer(new.peer_id(), &changed, current)
            .is_err()
    );
    let accepted = registry.replace_peer(old.peer_id(), &changed, current)?;
    assert_eq!(accepted.peer, new.peer_id());
    assert_eq!(accepted.generation, 2);
    let replay = registry.replace_peer(old.peer_id(), &changed, current)?;
    assert_eq!(replay.generation, accepted.generation);
    let another = enroll(&mut registry, Role::Worker, current)?;
    let retired = BindRequest::sign(&old, &another.member, RequestId::new())?;
    assert!(
        registry
            .bind_peer(
                &another.member.certificate_sha256,
                Role::Worker,
                &retired,
                current
            )
            .is_err()
    );
    let conflict = BindRequest::sign(&old, &member.member, changed.request_id)?;
    assert!(
        registry
            .bind_peer(
                &member.member.certificate_sha256,
                Role::Worker,
                &conflict,
                current
            )
            .is_err()
    );
    Ok(())
}
