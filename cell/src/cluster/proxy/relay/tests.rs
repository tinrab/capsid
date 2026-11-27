use std::collections::BTreeSet;

use cell_model::{AgentId, RequestId, Runtime, time::BootId};
use rcgen::KeyPair;
use cell_model::cluster::WorkerSession;

use super::*;
use crate::{
    cluster::{
        self, Enrollment, PeerDigest, pki,
        pki::Credentials,
        sessions::{Connect, Heartbeat},
        transport::Route,
    },
    error::Error,
    node::{Capability, Capacity, Ingress, NodeAddress, Report},
    testing::{Result, free_address},
    versions,
};

struct Fixture {
    root: tempfile::TempDir,
    identity: cluster::Identity,
    proxy: NodeId,
    proxy_peer: PeerDigest,
    worker: NodeId,
    worker_peer: PeerDigest,
    epoch: NonZeroU64,
    session: WorkerSession,
    report: Heartbeat,
}

impl Fixture {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let identity = cluster::initialize(
            root.path(),
            NodeId::new(),
            "127.0.0.1:39999".parse()?,
            cluster::ControlTransport::Tcp,
        )?;
        let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
        let epoch = registry.next_controller_epoch()?;
        let mut enroll = |role| -> Result<(NodeId, PeerDigest)> {
            let node = NodeId::new();
            let token = registry.token(role, 900, now()?)?;
            let cert = registry.enroll(
                &Enrollment {
                    cluster: identity.info.id,
                    node,
                    role,
                    token: token.token,
                    csr: pki::csr(&KeyPair::generate()?)?,
                },
                now()?,
            )?;
            Ok((node, cert.member.certificate_sha256))
        };
        let (proxy, proxy_peer) = enroll(Role::Proxy)?;
        let (worker, worker_peer) = enroll(Role::Worker)?;
        let boot_id = BootId::from(RequestId::new().to_string());
        let session = registry
            .connect(
                &worker_peer,
                &Connect {
                    protocol: versions::CLUSTER_PROTOCOL,
                    agent: tag(1)?,
                    boot_id: boot_id.clone(),
                    last_controller_epoch: 0,
                },
                epoch,
                now()?,
            )?
            .session;
        let report = Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence: NonZeroU64::MIN,
            report: Report {
                peer_network: None,
                ingress: Some(Ingress::Direct {
                    version: versions::CLUSTER_PROTOCOL,
                    endpoint: "127.0.0.1:45556".parse()?,
                }),
                capabilities: [
                    Capability::Management,
                    Capability::RemoteCopy,
                    Capability::Attachments,
                    Capability::DirectAttachments,
                    Capability::Execution,
                ]
                .into(),
                scheduling: None,
                execution_error: None,
                id: worker,
                boot_id,
                architecture: "x86_64".into(),
                operating_system: "linux".into(),
                runtimes: BTreeSet::from([Runtime::Firecracker]),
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
            },
        };
        registry.heartbeat(
            &worker_peer,
            &report,
            epoch,
            now()?,
            host::boot_time()?.ms,
        )?;
        Ok(Self {
            root,
            identity,
            proxy,
            proxy_peer,
            worker,
            worker_peer,
            epoch,
            session,
            report,
        })
    }

    fn poll(&self) -> Result<RelayPoll> {
        Ok(RelayPoll {
            version: versions::CLUSTER_PROTOCOL,
            agent: tag(1)?,
            sequence: NonZeroU64::MIN,
            last_controller_epoch: self.epoch.get(),
            workers: BTreeMap::from([(
                self.worker,
                self.report
                    .report
                    .ingress
                    .ok_or_else(|| Error::internal("endpoint"))?,
            )]),
            destination: NodeAddress::Tcp {
                endpoint: "127.0.0.1:45555".parse()?,
            },
        })
    }

    fn send(&self, poll: &RelayPoll) -> Result<Snapshot> {
        let mut registry = Registry::open(&self.root.path().join("cluster"), &self.identity)?;
        Ok(serde_json::from_slice(&execute(
            &mut registry,
            &self.proxy_peer,
            self.epoch,
            poll.clone(),
        )?)?)
    }
}

fn tag(generation: u64) -> Result<AgentTag> {
    Ok(AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(generation).ok_or_else(|| Error::internal("zero"))?,
    })
}

#[test]
fn test_peer_relay_advertisement_requires_its_own_binding_and_explicit_replacement() -> Result {
    let fixture = Fixture::create()?;
    let mut poll = fixture.poll()?;
    let peer = cell_p2p::Identity::create(&fixture.root.path().join("peer"))?;
    poll.destination = NodeAddress::Libp2p {
        peer: peer.peer_id(),
    };
    assert!(fixture.send(&poll).is_err());
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    let member = registry.authenticate_proxy(&fixture.proxy_peer, now()?)?;
    let proof = peers::BindRequest::sign(&peer, &member, RequestId::new())?;
    registry.bind_peer(&fixture.proxy_peer, Role::Proxy, &proof, now()?)?;
    fixture.send(&poll)?;
    let next = cell_p2p::Identity::create(&fixture.root.path().join("next-peer"))?;
    let proof = peers::BindRequest::sign(&next, &member, RequestId::new())?;
    poll.destination = NodeAddress::Libp2p {
        peer: next.peer_id(),
    };
    assert!(fixture.send(&poll).is_err());
    registry.replace_peer(peer.peer_id(), &proof, now()?)?;
    assert!(fixture.send(&poll).is_err());
    poll.agent = tag(2)?;
    poll.sequence = NonZeroU64::MIN;
    fixture.send(&poll)?;
    Ok(())
}

#[test]
fn test_relay_assignment_fences_incarnations_sequences_addresses_and_controller_restarts() -> Result
{
    let mut f = Fixture::create()?;
    let mut poll = f.poll()?;
    assert_eq!(
        f.send(&poll)?.workers.get(&f.worker),
        Some(&f.report.report.ingress.ok_or("endpoint")?)
    );
    f.send(&poll)?;
    let mut registry = Registry::open(&f.root.path().join("cluster"), &f.identity)?;
    let plan = select(&registry, f.worker)?.ok_or("no plan")?;
    assert_eq!(plan.proxy, f.proxy);
    assert_eq!(plan.agent, poll.agent);
    let destination = poll.destination;
    poll.destination = NodeAddress::Tcp {
        endpoint: "127.0.0.1:45557".parse()?,
    };
    assert!(f.send(&poll).is_err());
    poll.destination = destination;
    poll.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    assert!(f.send(&poll).is_err());
    poll.sequence = NonZeroU64::MIN;
    let old = poll.clone();
    poll.agent = tag(2)?;
    f.send(&poll)?;
    assert!(f.send(&old).is_err());
    assert!(check(&registry.connection, &plan).is_err());
    let plan = select(&registry, f.worker)?.ok_or("no plan")?;
    f.epoch = registry.next_controller_epoch()?;
    assert!(select(&registry, f.worker).is_err());
    assert!(check(&registry.connection, &plan).is_err());
    assert!(execute(&mut registry, &f.proxy_peer, plan.epoch, poll.clone()).is_err());
    // A retained exact request may reconnect to the newer controller, but its
    // cached worker report must reconnect before another ticket is issued.
    f.send(&poll)?;
    assert!(select(&registry, f.worker).is_err());
    assert!(
        registry
            .with_attachment_execution(&f.worker_peer, f.session, plan.epoch, Some(&plan), |_| Ok(
                ()
            ))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_relay_selection_never_falls_back_after_configuration_and_requires_live_capable_workers()
-> Result {
    let mut f = Fixture::create()?;
    let mut registry = Registry::open(&f.root.path().join("cluster"), &f.identity)?;
    assert!(select(&registry, f.worker)?.is_none());
    let mut poll = f.poll()?;
    f.send(&poll)?;
    assert!(select(&registry, f.worker)?.is_some());
    f.report.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.report
        .report
        .capabilities
        .remove(&Capability::DirectAttachments);
    registry.heartbeat(
        &f.worker_peer,
        &f.report,
        f.epoch,
        now()?,
        host::boot_time()?.ms,
    )?;
    assert!(select(&registry, f.worker).is_err());
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    assert!(f.send(&poll)?.workers.is_empty());
    registry.revoke(f.proxy)?;
    assert!(f.send(&poll).is_err());
    assert!(select(&registry, f.worker).is_err());
    assert!(!inspect(&registry)?[0].online);
    Ok(())
}

#[test]
fn test_proxy_and_worker_authorization_share_the_claim_transaction_and_expired_relay_leases_are_denied()
-> Result {
    let f = Fixture::create()?;
    let poll = f.poll()?;
    f.send(&poll)?;
    let mut registry = Registry::open(&f.root.path().join("cluster"), &f.identity)?;
    let plan = select(&registry, f.worker)?.ok_or("no plan")?;
    assert!(
        registry
            .with_attachment_execution(&f.worker_peer, f.session, f.epoch, Some(&plan), |_| Ok(()))
            .is_ok()
    );
    assert!(execute(&mut registry, &f.worker_peer, f.epoch, poll.clone()).is_err());
    registry.connection.execute_unreplicated(
        "UPDATE proxy_relays SET record=json_set(record,'$.seen',0)",
        [],
    )?;
    assert!(select(&registry, f.worker).is_err());
    assert!(check(&registry.connection, &plan).is_err());
    f.send(&poll)?;
    registry.revoke(f.proxy)?;
    let mut called = false;
    assert!(
        registry
            .with_attachment_execution(&f.worker_peer, f.session, f.epoch, Some(&plan), |_| {
                called = true;
                Ok(())
            })
            .is_err()
    );
    assert!(!called);
    Ok(())
}

#[test]
fn test_clients_require_acknowledgement_of_the_current_controller_and_exact_worker_address()
-> Result {
    let mut f = Fixture::create()?;
    let mut registry = Registry::open(&f.root.path().join("cluster"), &f.identity)?;
    let mut poll = f.poll()?;
    poll.last_controller_epoch = 0;
    poll.workers.clear();
    f.send(&poll)?;
    assert!(!inspect(&registry)?[0].online);
    assert!(select(&registry, f.worker).is_err());
    poll.last_controller_epoch = f.epoch.get();
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.send(&poll)?;
    assert!(inspect(&registry)?[0].online);
    assert_eq!(inspect(&registry)?[0].acknowledged_workers, 0);
    assert!(select(&registry, f.worker).is_err());
    poll.workers
        .insert(f.worker, f.report.report.ingress.ok_or("endpoint")?);
    poll.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    f.send(&poll)?;
    assert!(select(&registry, f.worker)?.is_some());
    let changed = "127.0.0.1:45558".parse()?;
    f.report.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.report.report.ingress = Some(Ingress::Direct {
        version: versions::CLUSTER_PROTOCOL,
        endpoint: changed,
    });
    registry.heartbeat(
        &f.worker_peer,
        &f.report,
        f.epoch,
        now()?,
        host::boot_time()?.ms,
    )?;
    assert!(select(&registry, f.worker).is_err());
    poll.workers
        .insert(f.worker, f.report.report.ingress.ok_or("endpoint")?);
    poll.sequence = NonZeroU64::new(4).ok_or("sequence")?;
    f.send(&poll)?;
    assert!(select(&registry, f.worker)?.is_some());
    Ok(())
}

#[tokio::test]
async fn test_relay_heartbeats_do_not_require_an_execution_actor_or_wait_for_image_preparation()
-> Result {
    let root = tempfile::tempdir()?;
    let endpoint = free_address()?.try_into()?;
    let service = cluster::Service::default();
    let info = service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint,
            cluster::ControlTransport::Tcp,
        )
        .await?;
    let identity: cluster::Identity =
        cluster::private_read(&root.path().join("cluster/identity.json"))?;
    let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
    let token = registry.token(Role::Proxy, 900, now()?)?;
    let node = NodeId::new();
    let key = KeyPair::generate()?;
    let cert = registry.enroll(
        &Enrollment {
            cluster: info.id,
            node,
            role: Role::Proxy,
            token: token.token,
            csr: pki::csr(&key)?,
        },
        now()?,
    )?;
    let request = RelayPoll {
        version: versions::CLUSTER_PROTOCOL,
        agent: tag(1)?,
        sequence: NonZeroU64::MIN,
        last_controller_epoch: 0,
        destination: NodeAddress::Tcp {
            endpoint: "127.0.0.1:45555".parse()?,
        },
        workers: BTreeMap::new(),
    };
    let snapshot: Snapshot = cluster::transport::request(
        &info,
        Some(Credentials {
            certificate: &cert.certificate,
            key: &key.serialize_pem(),
        }),
        Route::ProxyRelay,
        &request,
    )
    .await?;
    assert_eq!(snapshot.node, node);
    assert!(snapshot.workers.is_empty());
    assert!(snapshot.epoch.get() > 0);
    service.shutdown().await;
    Ok(())
}
