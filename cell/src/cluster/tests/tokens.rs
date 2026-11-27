use std::time::Duration;

use cell_identity::SigningRequest;
use cell_model::time::UnixMillis;

use super::*;

#[test]
fn test_enrollment_is_role_scoped_expiring_single_use_and_replays_its_certificate() -> Result {
    let root = tempfile::tempdir()?;
    let identity = initialize(
        root.path(),
        &Authority::isolated(&root.path().controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(
        &Authority::isolated(&root.path().controller_db())?,
        identity.clone(),
    )?;
    let current = UnixMillis::now();
    let grant = registry.token(Role::Worker, 60, current)?;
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
            .authenticate(&accepted.member.certificate_sha256, current, Role::Worker)?
            .node,
        request.node
    );
    request.node = NodeId::new();
    assert!(registry.enroll(&request, current).is_err());
    let proxy = registry.token(Role::Proxy, 60, current)?;
    assert!(
        registry
            .enroll(&enrollment(&proxy, NodeId::new(), Role::Worker)?, current)
            .is_err()
    );
    let expired = registry.token(Role::Worker, 1, current)?;
    assert!(
        registry
            .enroll(
                &enrollment(&expired, NodeId::new(), Role::Worker)?,
                current + Duration::from_secs(1)
            )
            .is_err()
    );
    let unused = registry.token(Role::Worker, 60, current)?;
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
fn test_rejected_certificates_do_not_consume_tokens_or_leave_partial_node_ownership() -> Result {
    let root = tempfile::tempdir()?;
    let identity = initialize(
        root.path(),
        &Authority::isolated(&root.path().controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let directory = root.path().to_owned();
    let mut registry = Registry::open(
        &Authority::isolated(&directory.controller_db())?,
        identity.clone(),
    )?;
    let current = UnixMillis::now();
    let grant = registry.token(Role::Worker, 60, current)?;
    let request = enrollment(&grant, NodeId::new(), Role::Worker)?;
    let mut corrupt = enrollment(&grant, NodeId::new(), Role::Worker)?;
    *corrupt.csr.last_mut().ok_or("missing CSR")? ^= 1;
    assert!(registry.enroll(&corrupt, current).is_err());
    let connection = rusqlite::Connection::open(root.path().join("controller.db.registry"))?;
    connection.execute_batch(
        "CREATE TRIGGER deny_acceptance BEFORE UPDATE ON tokens BEGIN SELECT
        RAISE(ABORT,'injected receipt failure'); END;",
    )?;
    assert!(registry.enroll(&request, current).is_err());
    assert_eq!(
        connection.query_row(
            "SELECT count(*) FROM nodes WHERE role<>'controller'",
            [],
            |r| r.get::<_, u32>(0)
        )?,
        0
    );
    connection.execute_batch("DROP TRIGGER deny_acceptance")?;
    assert_eq!(
        registry.enroll(&request, current)?.member.node,
        request.node
    );
    Ok(())
}

#[test]
fn test_renewal_replays_the_same_certificate_and_revocation_denies_all_generations() -> Result {
    let root = tempfile::tempdir()?;
    let identity = initialize(
        root.path(),
        &Authority::isolated(&root.path().controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(
        &Authority::isolated(&root.path().controller_db())?,
        identity.clone(),
    )?;
    let current = UnixMillis::now();
    let grant = registry.token(Role::Worker, 60, current)?;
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
    registry.revoke(first.member.node)?;
    registry.revoke(first.member.node)?;
    for certificate in [first, second] {
        assert!(
            registry
                .authenticate(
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
