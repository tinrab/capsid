use std::time::Duration;

use capsid_authority::ReplicatedConnection;
use capsid_cluster_protocol::{LateRenewal, Renewal};
use capsid_cluster_registry::Moment;
use capsid_core::units::HOUR_MS;
use capsid_host::StateRoot;
use capsid_identity::{Certificate, CertificateAuthority, Identity, Membership, SigningRequest};
use capsid_model::time::UnixMillis;

use super::*;
use crate::testing::{Cluster, enroll};

// A certificate that the registry never saw, as one renewed after a snapshot.
fn unseen(
    ca: &CertificateAuthority,
    node: NodeId,
    role: Role,
    issued_at: UnixMillis,
) -> Result<Certificate> {
    Ok(ca.sign(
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
    let ca = registry.certificate_authority()?;
    let worker = cluster.worker()?;
    let now = UnixMillis::now();
    let certificate = unseen(&ca, worker.node, Role::Worker, now)?;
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
    let ca = registry.certificate_authority()?;
    let now = UnixMillis::now();
    let identity = &cluster.identity;

    let stranger = unseen(&ca, NodeId::new(), Role::Worker, now)?;
    assert!(refused(&mut registry, &stranger, now)?.contains("unknown"));

    let worker = cluster.worker()?.node;
    let proxy = unseen(&ca, worker, Role::Proxy, now)?;
    assert!(refused(&mut registry, &proxy, now)?.contains("unknown"));
    let controller = unseen(&ca, identity.node, Role::Controller, now)?;
    assert!(refused(&mut registry, &controller, now)?.contains("unknown"));

    let past = now - Duration::from_hours(25);
    let ended = unseen(&ca, worker, Role::Worker, past)?;
    assert!(refused(&mut registry, &ended, now)?.contains("expired"));

    let other = Cluster::create()?;
    let key = other.registry()?.certificate_authority()?.key();
    let mut info = other.identity.info;
    info.id = identity.info.id;
    let foreign = CertificateAuthority::open(&info, &key)?;
    let forged = unseen(&foreign, worker, Role::Worker, now)?;
    assert!(refused(&mut registry, &forged, now)?.contains("not from this cluster"));

    let certificate = unseen(&ca, worker, Role::Worker, now)?;
    registry.revoke(worker, now)?;
    assert!(refused(&mut registry, &certificate, now)?.contains("revoked"));
    registry.forget(worker, now)?;
    assert!(refused(&mut registry, &certificate, now)?.contains("forgotten"));
    Ok(())
}

#[test]
fn test_a_node_that_joined_between_a_snapshot_and_its_restore_is_adopted() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let ca = registry.certificate_authority()?;
    let now = UnixMillis::now();
    let hour = Duration::from_millis(HOUR_MS);
    let known = cluster.worker()?.node;
    let joined = unseen(&ca, NodeId::new(), Role::Worker, now - hour * 2)?;
    assert!(refused(&mut registry, &joined, now)?.contains("unknown"));

    let mut connection = ReplicatedConnection::open_registry(&cluster.authority)?;
    let tx = connection.write()?;
    tx.execute(
        "UPDATE controller_epoch
         SET generation = generation + (1 << 32), restored_at = ?1",
        [now - hour],
    )?;
    tx.commit()?;
    registry.take_in(&der(&joined)?, now)?;
    let digest = &joined.member.certificate_sha256;
    assert_eq!(
        registry.authorize(digest, now, Role::Worker)?.node,
        joined.member.node
    );

    let nodes = registry.list_nodes(Moment::now()?)?;
    assert_eq!(nodes.len(), 2);
    for node in nodes {
        // The known one never had a session that it could come back to.
        assert_eq!(node.adopted, node.id != known);
        assert_eq!(node.awaited, node.id != known);
    }

    // One that says it joined after the restore is unknown for another reason.
    let later = unseen(&ca, NodeId::new(), Role::Worker, now)?;
    assert!(refused(&mut registry, &later, now)?.contains("unknown"));
    let controller = unseen(&ca, NodeId::new(), Role::Controller, now - hour * 2)?;
    assert!(refused(&mut registry, &controller, now)?.contains("unknown"));

    // An operator named it with `--revoke`.
    registry.revoke(joined.member.node, now)?;
    let again = unseen(&ca, joined.member.node, Role::Worker, now - hour * 2)?;
    assert!(refused(&mut registry, &again, now)?.contains("revoked"));
    let revoked = registry.list_nodes(Moment::now()?)?;
    assert!(revoked.iter().any(|node| !node.awaited));
    Ok(())
}

#[test]
fn test_a_recovery_ends_the_certificates_signed_before_it() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let ca = registry.certificate_authority()?;
    let identity = &cluster.identity;
    let now = UnixMillis::now();
    let hour = Duration::from_millis(HOUR_MS);
    let worker = cluster.worker()?.node;
    let before = unseen(&ca, worker, Role::Worker, now - hour)?;
    let request = capsid_cluster_protocol::RecoveryRequest {
        cluster: identity.info.id,
        node: worker,
        request_id: RequestId::new(),
        csr: SigningRequest::generate()?.csr,
    };
    registry.recover_credentials(&request, now)?;
    assert!(refused(&mut registry, &before, now)?.contains("unknown"));
    let after = unseen(&ca, worker, Role::Worker, now + hour)?;
    registry.take_in(&der(&after)?, now + hour)?;

    // A controller's host that enrolls again retires what its worker had.
    let host = identity.node;
    registry.enroll_host(host, &SigningRequest::generate()?.csr, now)?;
    let before = unseen(&ca, host, Role::Worker, now - hour)?;
    assert!(refused(&mut registry, &before, now)?.contains("unknown"));
    Ok(())
}

fn renewal() -> Result<Renewal> {
    Ok(Renewal {
        request_id: RequestId::new(),
        csr: SigningRequest::generate()?.csr,
    })
}

#[test]
fn test_an_ended_certificate_is_renewed_for_the_holder_of_its_key_alone() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let now = UnixMillis::now();
    let hour = Duration::from_millis(HOUR_MS);
    let key = SigningRequest::generate()?;
    let worker = cluster.worker()?.node;
    let ca = registry.certificate_authority()?;
    let member = |node, issued_at| -> Result<Membership> {
        Ok(Membership {
            cluster: cluster.identity.info.clone(),
            key: key.key.clone(),
            certificate: ca.sign(node, Role::Worker, &key.csr, issued_at, hour)?,
        })
    };
    let ended = member(worker, now - hour * 48)?;

    // The same request gets the same certificate, as long as it is fresh.
    let request = LateRenewal::sign(&ended, renewal()?, now)?;
    let renewed = registry.renew_late(&request, now)?;
    assert_eq!(renewed.member.node, worker);
    let digest = &renewed.member.certificate_sha256;
    let again = registry.renew_late(&request, now)?;
    assert_eq!(&again.member.certificate_sha256, digest);
    assert!(registry.authorize(digest, now, Role::Worker).is_ok());
    for later in [now + hour, now - hour] {
        let error = registry.renew_late(&request, later).err();
        assert!(error.is_some_and(|error| error.to_string().contains("clock")));
    }

    let mut denied = |request: &LateRenewal| {
        registry
            .renew_late(request, now)
            .is_err_and(|error| error.category() == Category::PermissionDenied)
    };
    let mut stolen = member(worker, now - hour * 48)?;
    stolen.key = SigningRequest::generate()?.key;
    assert!(denied(&LateRenewal::sign(&stolen, renewal()?, now)?));
    let mut changed = LateRenewal::sign(&ended, renewal()?, now)?;
    changed.renewal = renewal()?;
    assert!(denied(&changed));
    let mut elsewhere = LateRenewal::sign(&ended, renewal()?, now)?;
    elsewhere.cluster = ClusterId::new();
    assert!(denied(&elsewhere));
    let stranger = member(NodeId::new(), now - hour * 48)?;
    assert!(denied(&LateRenewal::sign(&stranger, renewal()?, now)?));

    // An operator recovered it since, so this is an old copy.
    let recovery = capsid_cluster_protocol::RecoveryRequest {
        cluster: cluster.identity.info.id,
        node: worker,
        request_id: RequestId::new(),
        csr: SigningRequest::generate()?.csr,
    };
    registry.recover_credentials(&recovery, now)?;
    let old = LateRenewal::sign(&ended, renewal()?, now)?;
    assert!(registry.renew_late(&old, now).is_err());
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
    let certificate = registry.certificate_authority()?.sign(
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
