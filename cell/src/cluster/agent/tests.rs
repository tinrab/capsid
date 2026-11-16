use std::{collections::BTreeSet, net::SocketAddr};

use super::{
    super::{Endpoint, Enrollment, Role, Service, pki, registry::Registry, worker::Membership},
    *,
};
use crate::{domain::Runtime as InstanceRuntime, node::Capacity, testing::free_address};

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

async fn fixture(
    age: i64,
) -> std::result::Result<
    (tempfile::TempDir, Service, PathBuf, Inspection),
    Box<dyn std::error::Error>,
> {
    let root = tempfile::tempdir()?;
    let endpoint = free_address()?.try_into()?;
    let service = Service::default();
    let info = service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint,
            crate::cluster::ControlTransport::Tcp,
        )
        .await?;
    let identity = transport::identity(root.path())?;
    let worker = root.path().join("worker");
    crate::supervisor::private_directory(&worker)?;
    let mut journal = WorkerJournal::open(&worker.join("worker.db"))?;
    journal.join_cluster(
        info.id,
        &super::super::digest(info.ca_certificate.as_bytes()),
        Role::Worker,
    )?;
    let node = journal.node_id()?;
    drop(journal);
    let key = rcgen::KeyPair::generate()?;
    let past = now()? - age;
    let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
    let grant = registry.token(Role::Worker, 900, past)?;
    let certificate = registry.enroll(
        &Enrollment {
            cluster: info.id,
            node,
            role: Role::Worker,
            token: grant.token,
            csr: pki::csr(&key)?,
        },
        past,
    )?;
    host::atomic_json(
        &worker.join("membership.json"),
        &Membership {
            cluster: info,
            key: key.serialize_pem(),
            certificate,
        },
    )?;
    let report = Inspection {
        peer_network: None,
        ingress: None,
        scheduling: None,
        capabilities: [Capability::Execution].into(),
        execution_error: None,
        id: node,
        boot_id: host::boot_id()?,
        architecture: "x86_64".into(),
        operating_system: "linux".into(),
        runtimes: BTreeSet::from([InstanceRuntime::Firecracker]),
        diagnostic_unjailed: true,
        minimum_isolation: Default::default(),
        capacity: Capacity {
            logical_cpus: 2,
            memory_total_mib: 1024,
            memory_available_mib: 512,
            storage_total_bytes: 4096,
            storage_available_bytes: 2048,
            gpus: Default::default(),
        },
    };
    Ok((root, service, worker, report))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_worker_admission_uses_current_execution_capability() -> Result {
    let (root, service, worker, mut report) = fixture(1800).await?;
    report.scheduling = Some(crate::node::Scheduling {
        labels: Default::default(),
        public_egress: false,
        overhead_mib: 128,
        public_egress_mib: 0,
    });
    let mut client = ClientState::open(&worker)?;
    client.tick(report.clone()).await?;
    super::super::require_worker(root.path(), report.id)?;
    report.capabilities.remove(&Capability::Execution);
    client.tick(report.clone()).await?;
    assert!(super::super::require_worker(root.path(), report.id).is_err());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_heartbeats_teach_a_worker_controllers_that_joined_after_its_enrollment() -> Result {
    let (root, service, worker, report) = fixture(1800).await?;
    let identity = transport::identity(root.path())?;
    let joined: SocketAddr = "127.0.0.1:9".parse()?;
    {
        let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
        let grant = registry.token(Role::Controller, 900, now()?)?;
        registry.join_controller(&grant.token, NodeId::new(), joined, now()?)?;
    }
    let enrolled = load_membership(&worker)?.cluster.controllers;
    assert_eq!(enrolled.len(), 1);
    let mut client = ClientState::open(&worker)?;
    client.tick(report).await?;
    assert_eq!(
        load_membership(&worker)?.cluster.controllers,
        [enrolled[0], Endpoint::try_from(joined)?]
    );
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_tls_agent_renews_its_key_reconnects_and_fences_a_previous_incarnation() -> Result
{
    let (root, service, worker, report) = fixture(24 * 3600 - 1800).await?;
    let before = load_membership(&worker)?;
    let old_key = super::super::digest(before.key.as_bytes());
    let mut client = ClientState::open(&worker)?;
    let first = client.tick(report.clone()).await?;
    let after = load_membership(&worker)?;
    assert_eq!(first.session.node, report.id);
    assert_ne!(
        after.certificate.member.certificate_sha256,
        before.certificate.member.certificate_sha256
    );
    assert_ne!(super::super::digest(after.key.as_bytes()), old_key);
    assert!(!worker.join("renewal.pending.json").exists());
    assert_eq!(
        service.nodes(root.path().to_owned()).await?[0].availability,
        super::super::Availability::Online
    );
    service.shutdown().await;
    let restarted = Service::default();
    restarted
        .resume(root.path(), transport::identity(root.path())?.node)
        .await?;
    assert!(client.tick(report.clone()).await.is_err());
    let second = client.tick(report.clone()).await?;
    assert!(second.session.controller_epoch > first.session.controller_epoch);
    assert_eq!(second.session.agent, first.session.agent);
    drop(client);
    let mut newer = ClientState::open(&worker)?;
    let third = newer.tick(report.clone()).await?;
    assert!(third.session.agent.generation > second.session.agent.generation);
    let delayed = Heartbeat {
        protocol: versions::CLUSTER,
        session: second.session,
        sequence: NonZeroU64::new(2).ok_or("zero")?,
        report,
    };
    let error = transport::request::<Ack>(
        &after.cluster,
        Some((&after.certificate.certificate, &after.key)),
        Method::POST,
        "/worker/v1/heartbeat",
        &delayed,
    )
    .await
    .err()
    .ok_or("accepted stale incarnation")?;
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_ne!(third.session.agent.id, second.session.agent.id);
    newer.disconnect().await;
    assert_eq!(
        restarted.nodes(root.path().to_owned()).await?[0].availability,
        super::super::Availability::Offline
    );
    restarted.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_agent_resumes_an_accepted_pending_renewal_before_the_regular_renewal_window() -> Result
{
    let (root, service, worker, report) = fixture(0).await?;
    let before = load_membership(&worker)?;
    let key = rcgen::KeyPair::generate()?;
    let request = super::super::Renewal {
        request_id: crate::domain::RequestId::new(),
        csr: pki::csr(&key)?,
    };
    host::atomic_json(
        &worker.join("renewal.pending.json"),
        &serde_json::json!({"request":request,"key":key.serialize_pem()}),
    )?;
    let accepted: super::super::Certificate = transport::request(
        &before.cluster,
        Some((&before.certificate.certificate, &before.key)),
        Method::POST,
        "/worker/v1/renew",
        &request,
    )
    .await?;
    assert!(before.certificate.member.expires_at - now()? > RENEW_BEFORE);
    let mut client = ClientState::open(&worker)?;
    client.tick(report).await?;
    let after = load_membership(&worker)?;
    assert_eq!(
        after.certificate.member.certificate_sha256,
        accepted.member.certificate_sha256
    );
    assert!(!worker.join("renewal.pending.json").exists());
    let connection = rusqlite::Connection::open(root.path().join("controller.db.registry"))?;
    assert_eq!(
        connection.query_row("SELECT count(*) FROM certificates", [], |r| r
            .get::<_, u32>(0))?,
        2
    );
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_expired_worker_credentials_are_fenced_without_reenrollment_or_session_creation()
-> Result {
    let (root, service, worker, report) = fixture(2 * 24 * 3600).await?;
    let original = fs::read(worker.join("membership.json"))?;
    let mut client = ClientState::open(&worker)?;
    assert_eq!(
        client
            .tick(report)
            .await
            .err()
            .ok_or("accepted expired credential")?
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        super::super::digest(&fs::read(worker.join("membership.json"))?),
        super::super::digest(&original)
    );
    assert!(!worker.join("renewal.pending.json").exists());
    assert_eq!(
        service.nodes(root.path().to_owned()).await?[0].availability,
        super::super::Availability::NeverConnected
    );
    service.shutdown().await;
    Ok(())
}
