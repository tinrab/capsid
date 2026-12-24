use std::time::Duration;

use capsid_core::units::HOUR_MS;
use capsid_host::StateRoot;
use capsid_identity::{Certificate, Identity, SigningRequest};
use capsid_model::time::UnixMillis;

use super::*;
use crate::testing::{Cluster, enroll};

// A certificate that the registry never saw, as one renewed after a snapshot.
fn unseen(
    identity: &Identity,
    node: NodeId,
    role: Role,
    issued_at: UnixMillis,
) -> Result<Certificate> {
    Ok(capsid_identity::sign(
        identity,
        node,
        role,
        &SigningRequest::generate()?.csr,
        issued_at,
        Duration::from_hours(24),
    )?)
}

fn der(certificate: &Certificate) -> Result<Vec<u8>> {
    let [der] = capsid_identity::certificates(&certificate.certificate)?
        .try_into()
        .map_err(|_| "a member has one certificate")?;
    Ok(der.to_vec())
}

fn refused(registry: &mut Registry, certificate: &Certificate, now: UnixMillis) -> Result<String> {
    let error = registry
        .take_in(&der(certificate)?, now)
        .err()
        .ok_or("the certificate was taken in")?;
    assert_eq!(error.category(), Category::PermissionDenied);
    let digest = &certificate.member.certificate_sha256;
    assert!(
        registry
            .authorize(digest, now, certificate.member.role)
            .is_err()
    );
    Ok(error.to_string())
}

#[test]
fn test_a_certificate_the_registry_lacks_is_taken_in_once() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let worker = cluster.worker()?;
    let now = UnixMillis::now();
    let certificate = unseen(&cluster.identity, worker.node, Role::Worker, now)?;
    let digest = &certificate.member.certificate_sha256;
    assert!(registry.authorize(digest, now, Role::Worker).is_err());

    for _ in 0..2 {
        registry.take_in(&der(&certificate)?, now)?;
    }

    let member = registry.authorize(digest, now, Role::Worker)?;
    assert_eq!(member.node, worker.node);
    assert_eq!(member.expires_at, certificate.member.expires_at);
    assert!(registry.authorize(digest, now, Role::Proxy).is_err());
    // It ends when it says so.
    let later = now + Duration::from_hours(24);
    assert!(registry.authorize(digest, later, Role::Worker).is_err());
    Ok(())
}

#[test]
fn test_a_certificate_of_a_member_the_registry_refuses_is_not_taken_in() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let now = UnixMillis::now();
    let identity = &cluster.identity;

    let stranger = unseen(identity, NodeId::new(), Role::Worker, now)?;
    assert!(refused(&mut registry, &stranger, now)?.contains("unknown"));

    let worker = cluster.worker()?.node;
    let proxy = unseen(identity, worker, Role::Proxy, now)?;
    assert!(refused(&mut registry, &proxy, now)?.contains("unknown"));
    let controller = unseen(identity, identity.node, Role::Controller, now)?;
    assert!(refused(&mut registry, &controller, now)?.contains("unknown"));

    let past = now - Duration::from_hours(25);
    let ended = unseen(identity, worker, Role::Worker, past)?;
    assert!(refused(&mut registry, &ended, now)?.contains("expired"));

    let other = Cluster::create()?;
    let mut foreign = other.identity.clone();
    foreign.info.id = identity.info.id;
    let forged = unseen(&foreign, worker, Role::Worker, now)?;
    assert!(refused(&mut registry, &forged, now)?.contains("not from this cluster"));

    let certificate = unseen(identity, worker, Role::Worker, now)?;
    registry.revoke(worker, now)?;
    assert!(refused(&mut registry, &certificate, now)?.contains("revoked"));
    registry.forget(worker, now)?;
    assert!(refused(&mut registry, &certificate, now)?.contains("forgotten"));
    Ok(())
}

#[test]
fn test_a_recovery_ends_the_certificates_signed_before_it() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let identity = &cluster.identity;
    let now = UnixMillis::now();
    let hour = Duration::from_millis(HOUR_MS);
    let worker = cluster.worker()?.node;
    let before = unseen(identity, worker, Role::Worker, now - hour)?;
    let request = capsid_cluster_protocol::RecoveryRequest {
        cluster: identity.info.id,
        node: worker,
        request_id: RequestId::new(),
        csr: SigningRequest::generate()?.csr,
    };
    registry.recover_credentials(&request, now)?;
    assert!(refused(&mut registry, &before, now)?.contains("unknown"));
    let after = unseen(identity, worker, Role::Worker, now + hour)?;
    registry.take_in(&der(&after)?, now + hour)?;

    // A controller's host that enrolls again retires what its worker had.
    let host = identity.node;
    registry.enroll_host(host, &SigningRequest::generate()?.csr, now)?;
    let before = unseen(identity, host, Role::Worker, now - hour)?;
    assert!(refused(&mut registry, &before, now)?.contains("unknown"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_member_with_an_unseen_certificate_calls_its_controller() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let service = Service::new(state.clone(), Authority::isolated(&state.controller_db())?);
    service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let identity = Identity::load(&state)?;
    let mut registry = Registry::open(service.authority(), identity.clone())?;
    let now = UnixMillis::now();
    let worker = enroll(&mut registry, Role::Worker, now)?.member.node;
    let key = SigningRequest::generate()?;
    let certificate = capsid_identity::sign(
        &identity,
        worker,
        Role::Worker,
        &key.csr,
        now,
        Duration::from_hours(1),
    )?;
    let query = capsid_cluster_protocol::AsNode {
        role: Role::Worker,
        request: &capsid_cluster_protocol::IdentityQuery,
    };
    let credentials = Credentials {
        certificate: &certificate.certificate,
        key: &key.key,
    };
    let member: capsid_identity::MemberInfo =
        capsid_cluster_protocol::call(&state, &identity.info, Some(credentials), &query).await?;
    assert_eq!(member.node, worker);

    registry.revoke(worker, now)?;
    let refused: capsid_error::Result<capsid_identity::MemberInfo> =
        capsid_cluster_protocol::call(&state, &identity.info, Some(credentials), &query).await;
    assert!(refused.is_err());
    service.shutdown().await;
    Ok(())
}
