use super::*;
use crate::cluster::{Role, initialize};
use crate::versions;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn traffic_in_either_direction_resets_activity_and_abandoned_channels_become_idle() -> Result
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (local, mut peer) = tokio::io::duplex(64);
    let last = Arc::new(Mutex::new(
        std::time::Instant::now() - IDLE - Duration::from_secs(1),
    ));
    let mut tracked = Traffic {
        inner: local,
        last: Arc::clone(&last),
    };
    peer.write_all(b"input").await?;
    let mut input = [0; 5];
    tracked.read_exact(&mut input).await?;
    assert_eq!(&input, b"input");
    assert!(last.lock().map_err(|_| "activity lock failed")?.elapsed() < Duration::from_secs(1));
    *last.lock().map_err(|_| "activity lock failed")? =
        std::time::Instant::now() - IDLE - Duration::from_secs(1);
    tracked.write_all(b"output").await?;
    let mut output = [0; 6];
    peer.read_exact(&mut output).await?;
    assert_eq!(&output, b"output");
    assert!(last.lock().map_err(|_| "activity lock failed")?.elapsed() < Duration::from_secs(1));
    *last.lock().map_err(|_| "activity lock failed")? =
        std::time::Instant::now() - IDLE - Duration::from_secs(1);
    tokio::time::timeout(Duration::from_secs(2), idle(last)).await?;
    Ok(())
}

#[test]
fn withdrawn_targets_release_private_credentials_while_current_routes_remain_usable() -> Result {
    let (root, config) = fixture()?;
    let mut next = config.target.clone();
    let abandoned = path(root.path(), config.workload, config.target.attempt)
        .parent()
        .ok_or("missing credential directory")?
        .join(format!(".{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&abandoned, b"incomplete private credential")?;
    next.attempt = AttemptId::new();
    next.instance = InstanceId::new();
    prepare(
        root.path(),
        config.workload,
        &next,
        config.node,
        config.ingress,
        &["127.0.0.1:18080:8080".parse()?],
    )?;
    retain(root.path(), config.workload, std::slice::from_ref(&next))?;
    assert!(!abandoned.exists());
    assert!(!path(root.path(), config.workload, config.target.attempt).exists());
    let current: Configuration = private_read(&path(root.path(), config.workload, next.attempt))?;
    current.validate()?;
    retain(root.path(), config.workload, &[])?;
    assert!(!path(root.path(), config.workload, next.attempt).exists());
    Ok(())
}

fn fixture() -> std::result::Result<(tempfile::TempDir, Configuration), Box<dyn std::error::Error>>
{
    let root = tempfile::tempdir()?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint: Endpoint = listener.local_addr()?.try_into()?;
    let identity = initialize(
        root.path(),
        NodeId::new(),
        endpoint,
        crate::cluster::ControlTransport::Tcp,
    )?;
    let workload = WorkloadId::new();
    let target = crate::workload::PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    };
    let ports = vec!["127.0.0.1:18080:8080".parse()?];
    prepare(
        root.path(),
        workload,
        &target,
        NodeId::new(),
        crate::node::Ingress::Direct {
            version: versions::CLUSTER,
            endpoint: endpoint.into(),
        },
        &ports,
    )?;
    let config: Configuration = private_read(&path(root.path(), workload, target.attempt))?;
    assert_eq!(config.cluster.id, identity.info.id);
    Ok((root, config))
}

#[test]
fn prepared_route_credentials_are_private_idempotent_and_cover_exactly_the_declared_port() -> Result
{
    use std::os::unix::fs::PermissionsExt;
    let (root, config) = fixture()?;
    config.validate()?;
    let file = path(root.path(), config.workload, config.target.attempt);
    let bytes = std::fs::read(&file)?;
    assert_eq!(
        std::fs::metadata(&file)?.permissions().mode() & 0o777,
        0o600
    );
    prepare(
        root.path(),
        config.workload,
        &config.target,
        config.node,
        config.ingress,
        &["127.0.0.1:18080:8080".parse()?],
    )?;
    assert_eq!(std::fs::read(file)?, bytes);
    assert!(config.ports.contains_key(&8080.try_into()?));
    assert!(!config.ports.contains_key(&8081.try_into()?));
    Ok(())
}

#[test]
fn changing_any_cached_route_identity_cannot_reuse_a_certificate_for_a_different_target() -> Result
{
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
            6 => changed.expires += 1,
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
fn ordinary_worker_certificates_cannot_authorize_an_ingress_port_and_scoped_certificates_are_not_servers()
-> Result {
    let (root, config) = fixture()?;
    let identity: Identity = private_read(&root.path().join("cluster/identity.json"))?;
    let key = KeyPair::generate()?;
    let ordinary = pki::sign(
        &identity,
        config.node,
        Role::Worker,
        &pki::csr(&key)?,
        now()?,
    )?;
    let der = pki::certificates(&ordinary.certificate)?;
    assert!(Grant::from_certificate(der[0].as_ref()).is_err());
    let credential = config
        .ports
        .values()
        .next()
        .ok_or("missing scoped credential")?;
    let der = pki::certificates(&credential.certificate)?;
    let (_, parsed) =
        x509_parser::parse_x509_certificate(der[0].as_ref()).map_err(io::Error::other)?;
    let usage = parsed.extended_key_usage()?.ok_or("missing usage")?;
    assert!(usage.value.client_auth && !usage.value.server_auth);
    assert!(!parsed.is_ca());
    let (grant, expires) = Grant::from_certificate(der[0].as_ref())?;
    assert_eq!(expires, config.expires);
    assert_eq!(grant.node, config.node);
    Ok(())
}
