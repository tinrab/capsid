use std::{net::SocketAddr, time::Duration};

use capsid_cluster_protocol::{Renewal, TokenRequest};
use capsid_cluster_registry::Moment;
use capsid_host::StateRoot;
use capsid_identity::SigningRequest;
use capsid_model::{
    access,
    cluster::{MarkRequest, Marks},
    time::UnixMillis,
};

use super::*;
use crate::testing::Cluster;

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
    let grant = registry.token(&TokenRequest::new(Role::Worker, 60_000), current)?;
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
    let grant = registry.token(&TokenRequest::new(Role::Controller, 60_000), current)?;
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

#[test]
fn test_labels_and_taints_come_from_the_token_and_administrators() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    registry.next_controller_epoch()?;
    let now = UnixMillis::now();
    let marks = Marks {
        labels: "zone=a".parse()?,
        taints: "pool=acme".parse()?,
    };
    let marked = |role| TokenRequest {
        marks: marks.clone(),
        ..TokenRequest::new(role, 60_000)
    };
    assert!(registry.token(&marked(Role::Proxy), now).is_err());

    let node = NodeId::new();
    let grant = registry.token(&marked(Role::Worker), now)?;
    registry.enroll(&enrollment(&grant, node, Role::Worker)?, now)?;
    let kept = |registry: &Registry| -> Result<Marks> {
        let node = registry.node(node, Moment::now()?)?.ok_or("no worker")?;
        Ok(node.marks)
    };
    assert_eq!(kept(&registry)?, marks);

    let request = MarkRequest {
        labels: [
            ("zone".to_owned(), None),
            ("disk".to_owned(), Some("ssd".to_owned())),
        ]
        .into(),
        ..MarkRequest::default()
    };
    let changed = registry.mark(node, &request)?;
    assert_eq!(changed.labels, "disk=ssd".parse()?);
    assert_eq!(changed.taints, marks.taints);
    assert_eq!(kept(&registry)?, changed);

    // The host of a joined controller has them before its worker starts.
    let host = NodeId::new();
    let grant = registry.token(&marked(Role::Controller), now)?;
    registry.join_controller(&grant.token, host, "127.0.0.2:7000".parse()?, None, now)?;
    assert_eq!(registry.mark(host, &MarkRequest::default())?, marks);

    assert!(registry.mark(NodeId::new(), &request).is_err());
    registry.forget(node, now)?;
    assert!(registry.mark(node, &request).is_err());
    assert_eq!(kept(&registry)?, Marks::default());
    Ok(())
}
