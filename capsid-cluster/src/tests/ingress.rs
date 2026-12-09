use std::{fs, net::TcpListener, slice, time::Duration};

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_identity::{ControlTransport, Identity, ScopedGrant, SigningRequest, private_read};
use capsid_model::{
    AttemptId, ClusterId, InstanceId, NodeId, RevisionId, WorkloadId,
    cluster::{Endpoint, Role},
    publication::PublicationTarget,
    time::UnixMillis,
    versions,
};
use capsid_placement::node::Ingress;
use capsid_proxy::ingress::{credentials::IngressGrant, *};

use crate::bootstrap::initialize;

#[test]
fn test_withdrawn_targets_release_private_credentials_while_current_routes_remain_usable() -> Result
{
    let (root, config) = fixture()?;
    let mut next = config.target.clone();
    let abandoned = StateRoot::new(root.path())
        .publisher(config.workload)
        .ingress_route(config.target.attempt)
        .parent()
        .ok_or("missing credential directory")?
        .join(format!(".{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&abandoned, b"incomplete private credential")?;
    next.attempt = AttemptId::new();
    next.instance = InstanceId::new();
    prepare(
        &StateRoot::new(root.path()),
        config.workload,
        &next,
        config.node,
        config.ingress,
        &["127.0.0.1:18080:8080".parse()?],
    )?;
    retain(
        &StateRoot::new(root.path()),
        config.workload,
        slice::from_ref(&next),
    )?;
    assert!(!abandoned.exists());
    assert!(
        !StateRoot::new(root.path())
            .publisher(config.workload)
            .ingress_route(config.target.attempt)
            .exists()
    );
    let current: Configuration = private_read(
        &StateRoot::new(root.path())
            .publisher(config.workload)
            .ingress_route(next.attempt),
    )?;
    current.validate()?;
    retain(&StateRoot::new(root.path()), config.workload, &[])?;
    assert!(
        !StateRoot::new(root.path())
            .publisher(config.workload)
            .ingress_route(next.attempt)
            .exists()
    );
    Ok(())
}

fn fixture() -> Result<(tempfile::TempDir, Configuration)> {
    let root = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let endpoint: Endpoint = listener.local_addr()?.try_into()?;
    let identity = initialize(
        &StateRoot::new(root.path()),
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        NodeId::new(),
        endpoint,
        ControlTransport::Tcp,
    )?;
    let workload = WorkloadId::new();
    let target = PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    };
    let ports = vec!["127.0.0.1:18080:8080".parse()?];
    prepare(
        &StateRoot::new(root.path()),
        workload,
        &target,
        NodeId::new(),
        Ingress::Direct {
            version: versions::CLUSTER_PROTOCOL,
            endpoint: endpoint.into(),
        },
        &ports,
    )?;
    let config: Configuration = private_read(
        &StateRoot::new(root.path())
            .publisher(workload)
            .ingress_route(target.attempt),
    )?;
    assert_eq!(config.cluster.id, identity.info.id);
    Ok((root, config))
}

#[test]
fn test_prepared_route_credentials_are_private_idempotent_and_cover_exactly_the_declared_port()
-> Result {
    use std::os::unix::fs::PermissionsExt;
    let (root, config) = fixture()?;
    config.validate()?;
    let file = StateRoot::new(root.path())
        .publisher(config.workload)
        .ingress_route(config.target.attempt);
    let bytes = fs::read(&file)?;
    assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
    prepare(
        &StateRoot::new(root.path()),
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
            6 => changed.expires = changed.expires + Duration::from_secs(1),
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
    let identity: Identity = private_read(&StateRoot::new(root.path()).cluster().identity())?;
    let key = SigningRequest::generate()?;
    let ordinary = capsid_identity::sign(
        &identity,
        config.node,
        Role::Worker,
        &key.csr,
        UnixMillis::now(),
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
    let (grant, expires) = IngressGrant::read(der[0].as_ref())?;
    assert_eq!(expires, config.expires);
    assert_eq!(grant.node, config.node);
    Ok(())
}
