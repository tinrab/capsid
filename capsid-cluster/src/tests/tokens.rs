use std::{net::SocketAddr, time::Duration};

use capsid_cluster_protocol::Renewal;
use capsid_host::StateRoot;
use capsid_identity::SigningRequest;
use capsid_model::{access, time::UnixMillis};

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
    let grant = registry.token(Role::Worker, 60_000, current)?;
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
    let proxy = registry.token(Role::Proxy, 60_000, current)?;
    assert!(
        registry
            .enroll(&enrollment(&proxy, NodeId::new(), Role::Worker)?, current)
            .is_err()
    );
    let expired = registry.token(Role::Worker, 1_000, current)?;
    assert!(
        registry
            .enroll(
                &enrollment(&expired, NodeId::new(), Role::Worker)?,
                current + Duration::from_secs(1)
            )
            .is_err()
    );
    let unused = registry.token(Role::Worker, 60_000, current)?;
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
    let state = StateRoot::new(root.path());
    let identity = initialize(
        &state,
        &Authority::isolated(&state.controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let directory = StateRoot::new(root.path());
    let mut registry = Registry::open(
        &Authority::isolated(&directory.controller_db())?,
        identity.clone(),
    )?;
    let current = UnixMillis::now();
    let grant = registry.token(Role::Worker, 60_000, current)?;
    let request = enrollment(&grant, NodeId::new(), Role::Worker)?;
    let mut corrupt = enrollment(&grant, NodeId::new(), Role::Worker)?;
    *corrupt.csr.last_mut().ok_or("missing CSR")? ^= 1;
    assert!(registry.enroll(&corrupt, current).is_err());
    registry.connection.execute_batch_unreplicated(
        "CREATE TRIGGER deny_acceptance BEFORE UPDATE ON enrollment_tokens BEGIN SELECT
        RAISE(ABORT,'injected receipt failure'); END;",
    )?;
    assert!(registry.enroll(&request, current).is_err());
    assert_eq!(
        registry.connection.query_row(
            "SELECT count(*) FROM nodes WHERE role<>'controller'",
            [],
            |r| r.get::<_, u32>(0)
        )?,
        0
    );
    registry
        .connection
        .execute_batch_unreplicated("DROP TRIGGER deny_acceptance")?;
    assert_eq!(
        registry.enroll(&request, current)?.member.node,
        request.node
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
    let grant = registry.token(Role::Worker, 60_000, current)?;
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

#[test]
fn test_controllers_keep_their_network_api_addresses_with_their_membership() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let authority = Authority::isolated(&state.controller_db())?;
    let identity = initialize(
        &state,
        &authority,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(&authority, identity.clone())?;
    assert_eq!(
        registry::api_endpoints(&registry.connection)?,
        [] as [access::ApiEndpoint; 0]
    );
    let first_api: SocketAddr = "127.0.0.1:7443".parse()?;
    registry.record_api(identity.node, Some(first_api))?;
    assert!(registry.record_api(NodeId::new(), Some(first_api)).is_err());

    let current = UnixMillis::now();
    let grant = registry.token(Role::Controller, 60_000, current)?;
    let joined = NodeId::new();
    let second_api: SocketAddr = "127.0.0.2:7443".parse()?;
    let member = registry.join_controller(
        &grant.token,
        joined,
        "127.0.0.2:7000".parse()?,
        Some(second_api),
        current,
    )?;
    let endpoints = registry::api_endpoints(&registry.connection)?;
    assert_eq!(
        endpoints
            .iter()
            .map(|endpoint| (endpoint.node, endpoint.address.as_str()))
            .collect::<Vec<_>>(),
        [
            (identity.node, "127.0.0.1:7443"),
            (joined, "127.0.0.2:7443")
        ]
    );
    assert_eq!(
        registry::controller_node(&registry.connection, member)?,
        Some(joined)
    );

    registry.record_api(identity.node, None)?;
    let endpoints = registry::api_endpoints(&registry.connection)?;
    assert_eq!(
        endpoints
            .iter()
            .map(|endpoint| endpoint.node)
            .collect::<Vec<_>>(),
        [joined]
    );
    Ok(())
}
