use std::{fs, net::TcpListener, slice, time::Duration};

use capsid_authority::Authority;
use capsid_cluster_registry::Registry;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_identity::{
    CERT_TTL, CertificateAuthority, ControlTransport, Identity, ScopedGrant, SigningRequest,
    private_read,
};
use capsid_model::{
    AttemptId, ClusterId, InstanceId, NodeId, RevisionId, WorkloadId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
    versions,
};
use capsid_placement::node::Ingress;
use capsid_proxy::ingress::*;
use capsid_store::testing::publication_target;

use crate::testing::initialize;

#[test]
fn test_withdrawn_targets_release_private_credentials_while_current_routes_remain_usable() -> Result
{
    let (root, config) = fixture()?;
    let state = StateRoot::new(root.path());
    let mut next = config.target.clone();
    let abandoned = state
        .publisher(config.workload)
        .ingress_route(config.target.attempt)
        .parent()
        .ok_or("missing credential directory")?
        .join(format!(".{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&abandoned, b"incomplete private credential")?;
    next.attempt = AttemptId::new();
    next.instance = InstanceId::new();
    prepare(
        &state,
        &signing(&state)?,
        config.workload,
        &next,
        config.node,
        config.ingress,
        &["127.0.0.1:18080:8080".parse()?],
    )?;
    retain(&state, config.workload, slice::from_ref(&next))?;
    assert!(!abandoned.exists());
    assert!(
        !state
            .publisher(config.workload)
            .ingress_route(config.target.attempt)
            .exists()
    );
    let current: Configuration =
        private_read(&state.publisher(config.workload).ingress_route(next.attempt))?;
    current.validate()?;
    retain(&state, config.workload, &[])?;
    assert!(
        !state
            .publisher(config.workload)
            .ingress_route(next.attempt)
            .exists()
    );
    Ok(())
}

fn signing(state: &StateRoot) -> Result<CertificateAuthority> {
    let authority = Authority::isolated(&state.controller_db())?;
    Ok(Registry::open(&authority, Identity::load(state)?)?.certificate_authority()?)
}

fn fixture() -> Result<(tempfile::TempDir, Configuration)> {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let endpoint: Endpoint = listener.local_addr()?.try_into()?;
    let identity = initialize(
        &state,
        &Authority::isolated(&state.controller_db())?,
        NodeId::new(),
        endpoint,
        ControlTransport::Tcp,
    )?;
    let workload = WorkloadId::new();
    let target = publication_target();
    let ports = vec!["127.0.0.1:18080:8080".parse()?];
    prepare(
        &state,
        &signing(&state)?,
        workload,
        &target,
        NodeId::new(),
        Ingress::Direct {
            version: versions::CLUSTER_PROTOCOL,
            endpoint: endpoint.into(),
        },
        &ports,
    )?;
    let config: Configuration =
        private_read(&state.publisher(workload).ingress_route(target.attempt))?;
    assert_eq!(config.cluster.id, identity.info.id);
    Ok((root, config))
}

#[test]
fn test_prepared_route_credentials_are_private_idempotent_and_cover_exactly_the_declared_port()
-> Result {
    use std::os::unix::fs::PermissionsExt;
    let (root, config) = fixture()?;
    let state = StateRoot::new(root.path());
    config.validate()?;
    let file = state
        .publisher(config.workload)
        .ingress_route(config.target.attempt);
    let bytes = fs::read(&file)?;
    assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
    prepare(
        &state,
        &signing(&state)?,
        config.workload,
        &config.target,
        config.node,
        config.ingress,
        &["127.0.0.1:18080:8080".parse()?],
    )?;
    assert_eq!(fs::read(file)?, bytes);
    assert!(config.ports.contains_key(&8080.try_into()?));
    assert!(!config.ports.contains_key(&8081.try_into()?));
    Ok(())
}

#[test]
fn test_changing_any_cached_route_identity_cannot_reuse_a_certificate_for_a_different_target()
-> Result {
    let (_root, config) = fixture()?;
    for index in 0..8 {
        let mut changed = config.clone();
        match index {
            0 => changed.cluster.id = ClusterId::new(),
            1 => changed.node = NodeId::new(),
            2 => changed.workload = WorkloadId::new(),
            3 => changed.target.revision = RevisionId::new(),
            4 => changed.target.instance = InstanceId::new(),
            5 => changed.target.attempt = AttemptId::new(),
            6 => changed.expires_at = changed.expires_at + Duration::from_secs(1),
            _ => {
                let credential = changed
                    .ports
                    .remove(&8080.try_into()?)
                    .ok_or("missing credential")?;
                changed.ports.insert(8081.try_into()?, credential);
            }
        }
        assert!(
            changed.validate().is_err(),
            "accepted changed field {index}"
        );
    }
    Ok(())
}

#[test]
fn test_ordinary_worker_certificates_cannot_authorize_an_ingress_port_and_scoped_certificates_are_not_servers()
-> Result {
    let (root, config) = fixture()?;
    let key = SigningRequest::generate()?;
    let ordinary = signing(&StateRoot::new(root.path()))?.sign(
        config.node,
        Role::Worker,
        &key.csr,
        UnixMillis::now(),
        CERT_TTL,
    )?;
    let der = capsid_identity::certificates(&ordinary.certificate)?;
    assert!(IngressGrant::read(der[0].as_ref()).is_err());
    let credential = config
        .ports
        .values()
        .next()
        .ok_or("missing scoped credential")?;
    let der = capsid_identity::certificates(&credential.certificate)?;
    let parsed = capsid_identity::inspect(der[0].as_ref())?;
    assert!(parsed.client_auth && !parsed.server_auth);
    assert!(!parsed.is_ca);
    let (grant, expires_at) = IngressGrant::read(der[0].as_ref())?;
    assert_eq!(expires_at, config.expires_at);
    assert_eq!(grant.node, config.node);
    Ok(())
}
