use std::time::Duration;

use capsid_cluster_protocol::{Renewal, TokenRequest};
use capsid_host::StateRoot;
use capsid_identity::SigningRequest;
use capsid_model::time::UnixMillis;

use super::*;

#[test]
fn test_enrollment_is_role_scoped_expiring_single_use_and_replays_its_certificate() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let identity = initialize(
        &state,
        &Authority::isolated(&state.controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(
        &Authority::isolated(&state.controller_db())?,
        identity.clone(),
    )?;
    let current = UnixMillis::now();
    let grant = registry.token(&TokenRequest::new(Role::Worker, 60_000), current)?;
    let mut request = enrollment(&grant, NodeId::new(), Role::Worker)?;
    let accepted = registry.enroll(&request, current)?;
    assert_eq!(
        registry
            .enroll(&request, current + Duration::from_secs(120))?
            .certificate,
        accepted.certificate
    );
    assert_eq!(
        registry
            .authorize(&accepted.member.certificate_sha256, current, Role::Worker)?
            .node,
        request.node
    );
    request.node = NodeId::new();
    assert!(registry.enroll(&request, current).is_err());
    let proxy = registry.token(&TokenRequest::new(Role::Proxy, 60_000), current)?;
    assert!(
        registry
            .enroll(&enrollment(&proxy, NodeId::new(), Role::Worker)?, current)
            .is_err()
    );
    let expired = registry.token(&TokenRequest::new(Role::Worker, 1_000), current)?;
    assert!(
        registry
            .enroll(
                &enrollment(&expired, NodeId::new(), Role::Worker)?,
                current + Duration::from_secs(1)
            )
            .is_err()
    );
    let unused = registry.token(&TokenRequest::new(Role::Worker, 60_000), current)?;
    assert!(
        registry
            .enroll(
                &enrollment(&unused, accepted.member.node, Role::Worker)?,
                current
            )
            .is_err()
    );
    assert!(
        registry
            .enroll(&enrollment(&unused, NodeId::new(), Role::Worker)?, current)
            .is_ok()
    );
    Ok(())
}

#[test]
fn test_renewal_replays_the_same_certificate_and_revocation_denies_all_generations() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let identity = initialize(
        &state,
        &Authority::isolated(&state.controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(
        &Authority::isolated(&state.controller_db())?,
        identity.clone(),
    )?;
    let current = UnixMillis::now();
    let grant = registry.token(&TokenRequest::new(Role::Worker, 60_000), current)?;
    let request = enrollment(&grant, NodeId::new(), Role::Worker)?;
    let first = registry.enroll(&request, current)?;
    let mut renewal = Renewal {
        request_id: RequestId::new(),
        csr: SigningRequest::generate()?.csr,
    };
    let second = registry.renew(
        &first.member.certificate_sha256,
        &renewal,
        current + Duration::from_secs(1),
        Role::Worker,
    )?;
    assert_ne!(
        second.member.certificate_sha256,
        first.member.certificate_sha256
    );
    assert_eq!(
        registry
            .renew(
                &first.member.certificate_sha256,
                &renewal,
                current + Duration::from_secs(2),
                Role::Worker
            )?
            .certificate,
        second.certificate
    );
    renewal.csr = SigningRequest::generate()?.csr;
    assert!(
        registry
            .renew(
                &first.member.certificate_sha256,
                &renewal,
                current + Duration::from_secs(2),
                Role::Worker
            )
            .is_err()
    );
    registry.revoke(first.member.node, UnixMillis::now())?;
    registry.revoke(first.member.node, UnixMillis::now())?;
    for certificate in [first, second] {
        assert!(
            registry
                .authorize(
                    &certificate.member.certificate_sha256,
                    current + Duration::from_secs(2),
                    Role::Worker
                )
                .is_err()
        );
        assert!(
            registry
                .renew(
                    &certificate.member.certificate_sha256,
                    &renewal,
                    current + Duration::from_secs(2),
                    Role::Worker,
                )
                .is_err()
        );
    }
    assert!(
        registry
            .enroll(&request, current + Duration::from_secs(2))
            .is_err()
    );
    Ok(())
}
