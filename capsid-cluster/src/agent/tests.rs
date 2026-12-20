use std::{collections::BTreeSet, net::SocketAddr};

use capsid_cluster_protocol::{AsNode, Enrollment, Renewal, sessions::Availability};
use capsid_cluster_registry::{Registry, placement::require_worker};
use capsid_core::{Category, files, testing::Result};
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{Certificate, ControlTransport, Identity, Membership, SigningRequest};
use capsid_membership::{RENEW_BEFORE, load_membership};
use capsid_model::{
    Runtime as InstanceRuntime, RuntimeMode,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_placement::node::{self, Capacity};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;

use super::*;
use crate::Service;

fn client_state(root: &StateRoot) -> Result<ClientState> {
    let link = MemberLink::new(root.clone(), Role::Worker);
    Ok(ClientState::open(root, link)?)
}

async fn fixture(age: Duration) -> Result<(tempfile::TempDir, Service, StateRoot, Report)> {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let endpoint = free_address()?.try_into()?;
    let service = Service::new(
        state.clone(),
        capsid_authority::Authority::isolated(&state.controller_db())?,
    );
    let info = service
        .initialize(NodeId::new(), endpoint, ControlTransport::Tcp)
        .await?;
    let identity = Identity::load(&state)?;
    let worker = StateRoot::new(root.path().join("worker"));
    files::private_directory(&worker)?;
    let mut journal = WorkerJournal::open(&worker.worker_db())?;
    journal.join_cluster(
        info.id,
        &ContentDigest::of(info.ca_certificate.as_bytes()),
        Role::Worker,
    )?;
    let node = journal.node_id()?;
    drop(journal);
    let key = SigningRequest::generate()?;
    let past = UnixMillis::now() - age;
    let mut registry = Registry::open(service.authority(), identity.clone())?;
    let grant = registry.token(Role::Worker, 900, past)?;
    let certificate = registry.enroll(
        &Enrollment {
            cluster: info.id,
            node,
            role: Role::Worker,
            token: grant.token,
            csr: key.csr,
        },
        past,
    )?;
    capsid_host::atomic_json(
        &worker.membership(),
        &Membership {
            cluster: info,
            key: key.key,
            certificate,
        },
    )?;
    let report = Report {
        restore: None,
        peer_network: None,
        edge: None,
        edge_tls: None,
        edge_addresses: None,
        ingress: None,
        scheduling: None,
        capabilities: [Capability::Execution].into(),
        execution_error: None,
        id: node,
        boot_id: capsid_host::boot_id()?,
        architecture: "x86_64".into(),
        operating_system: "linux".into(),
        runtimes: BTreeSet::from([InstanceRuntime::Firecracker]),
        guest_assets: None,
        mode: RuntimeMode::Confined,
        settled_at: Default::default(),
        capacity: Capacity {
            logical_cpus: 2,
            vcpus: 2,
            memory_total_mib: 1024,
            memory_available_mib: 512,
            storage_total_bytes: 4096,
            storage_available_bytes: 2048,
            checkpoint_total_bytes: 1 << 40,
            checkpoint_free_bytes: 1 << 40,
            gpus: Vec::new(),
        },
    };
    Ok((root, service, worker, report))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_worker_admission_uses_current_execution_capability() -> Result {
    let (root, service, worker, mut report) = fixture(Duration::from_mins(30)).await?;
    let state = StateRoot::new(root.path());
    report.scheduling = Some(node::Scheduling {
        labels: Default::default(),
        taints: Default::default(),
        public_egress: false,
        overhead_mib: 128,
        public_egress_mib: 0,
        gpu_headroom_percent: 0,
    });
    let mut client = client_state(&worker)?;
    client.tick(report.clone()).await?;
    let store = ControllerStore::open(service.authority())?;
    require_worker(&state, &store, report.id, &[Capability::Execution])?;
    report.capabilities.remove(&Capability::Execution);
    client.tick(report.clone()).await?;
    assert!(require_worker(&state, &store, report.id, &[Capability::Execution]).is_err());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_heartbeats_teach_a_worker_controllers_that_joined_after_its_enrollment() -> Result {
    let (root, service, worker, report) = fixture(Duration::from_mins(30)).await?;
    let identity = Identity::load(&StateRoot::new(root.path()))?;
    let joined: SocketAddr = "127.0.0.1:9".parse()?;
    {
        let mut registry = Registry::open(service.authority(), identity.clone())?;
        let grant = registry.token(Role::Controller, 900, UnixMillis::now())?;
        registry.join_controller(&grant.token, NodeId::new(), joined, None, UnixMillis::now())?;
    }
    let enrolled = load_membership(&worker, Role::Worker)?.cluster.controllers;
    assert_eq!(enrolled.len(), 1);
    let mut client = client_state(&worker)?;
    client.tick(report).await?;
    assert_eq!(
        load_membership(&worker, Role::Worker)?.cluster.controllers,
        [enrolled[0], Endpoint::try_from(joined)?]
    );
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_tls_agent_renews_its_key_reconnects_and_fences_a_previous_incarnation() -> Result
{
    let (root, service, worker, report) = fixture(Duration::from_mins(1410)).await?;
    let state = StateRoot::new(root.path());
    let before = load_membership(&worker, Role::Worker)?;
    let old_key = ContentDigest::of(before.key.as_bytes());
    let mut client = client_state(&worker)?;
    let first = client.tick(report.clone()).await?;
    let after = load_membership(&worker, Role::Worker)?;
    assert_eq!(first.session.node, report.id);
    assert_ne!(
        after.certificate.member.certificate_sha256,
        before.certificate.member.certificate_sha256
    );
    assert_ne!(ContentDigest::of(after.key.as_bytes()), old_key);
    assert!(!worker.renewal_pending().exists());
    assert_eq!(service.nodes().await?[0].availability, Availability::Online);
    service.shutdown().await;
    let restarted = Service::new(state.clone(), service.authority().clone());
    restarted.start(Identity::load(&state)?.node).await?;
    assert!(client.tick(report.clone()).await.is_err());
    let second = client.tick(report.clone()).await?;
    assert!(second.session.controller_epoch > first.session.controller_epoch);
    assert_eq!(second.session.agent, first.session.agent);
    drop(client);
    let mut newer = client_state(&worker)?;
    let third = newer.tick(report.clone()).await?;
    assert!(third.session.agent.generation > second.session.agent.generation);
    let delayed = Heartbeat {
        protocol: versions::CLUSTER_PROTOCOL,
        session: second.session,
        sequence: NonZeroU64::new(2).ok_or("zero")?,
        report,
    };
    let error =
        capsid_cluster_protocol::call(&worker, &after.cluster, Some(after.credentials()), &delayed)
            .await
            .err()
            .ok_or("accepted stale incarnation")?;
    assert_eq!(error.category(), Category::Conflict);
    assert_ne!(third.session.agent.id, second.session.agent.id);
    newer.disconnect().await;
    assert_eq!(
        restarted.nodes().await?[0].availability,
        Availability::Offline
    );
    restarted.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_agent_resumes_an_accepted_pending_renewal_before_the_regular_renewal_window() -> Result
{
    let (root, service, worker, report) = fixture(Duration::ZERO).await?;
    let before = load_membership(&worker, Role::Worker)?;
    let key = SigningRequest::generate()?;
    let request = Renewal {
        request_id: capsid_model::RequestId::new(),
        csr: key.csr,
    };
    capsid_host::atomic_json(
        &worker.renewal_pending(),
        &serde_json::json!({"request":request,"key":key.key}),
    )?;
    let accepted: Certificate = capsid_cluster_protocol::call(
        &worker,
        &before.cluster,
        Some(before.credentials()),
        &AsNode {
            role: Role::Worker,
            request: &request,
        },
    )
    .await?;
    assert!(
        before
            .certificate
            .member
            .expires_at
            .duration_since(UnixMillis::now())
            > RENEW_BEFORE
    );
    let mut client = client_state(&worker)?;
    client.tick(report).await?;
    let after = load_membership(&worker, Role::Worker)?;
    assert_eq!(
        after.certificate.member.certificate_sha256,
        accepted.member.certificate_sha256
    );
    assert!(!worker.renewal_pending().exists());
    let registry = Registry::open(
        service.authority(),
        Identity::load(&StateRoot::new(root.path()))?,
    )?;
    assert_eq!(
        registry
            .connection
            .query_row("SELECT count(*) FROM certificates", [], |r| r
                .get::<_, u32>(0))?,
        2
    );
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_expired_worker_credentials_are_fenced_without_reenrollment_or_session_creation()
-> Result {
    let (_root, service, worker, report) = fixture(Duration::from_hours(48)).await?;
    let original = fs::read(worker.membership())?;
    let mut client = client_state(&worker)?;
    assert_eq!(
        client
            .tick(report)
            .await
            .err()
            .ok_or("accepted expired credential")?
            .category(),
        Category::PermissionDenied
    );
    assert_eq!(
        ContentDigest::of(&fs::read(worker.membership())?),
        ContentDigest::of(&original)
    );
    assert!(!worker.renewal_pending().exists());
    assert_eq!(
        service.nodes().await?[0].availability,
        Availability::NeverConnected
    );
    service.shutdown().await;
    Ok(())
}
