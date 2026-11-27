use std::collections::BTreeSet;

use cell_model::{AgentId, Category, RequestId, Runtime, time::BootId};

use super::{
    super::{Enrollment, initialize, now, pki},
    *,
};
use crate::{
    cluster::{Identity, PeerDigest, peers, registry::Registry},
    error::Error,
    host::StateLayout,
    node::{Capacity, Ingress},
    testing::Result,
};

#[test]
fn test_heartbeat_rejects_unknown_peer_memory_budgets_without_advancing_the_report() -> Result {
    let fixture = Fixture::create()?;
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    let epoch = registry.next_controller_epoch()?;
    let hello = fixture.hello();
    let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
    let mut report = fixture.report(connected.session, &hello.boot_id, 1)?;
    report.report.peer_network = Some(cell_p2p::MemoryReservation {
        version: 0,
        memory_mib: 64,
    });
    assert!(
        registry
            .heartbeat(&fixture.peer, &report, epoch, fixture.current, 100)
            .is_err()
    );
    assert_eq!(registry.nodes(epoch, 100)?[0].last_sequence, None);
    report
        .report
        .peer_network
        .as_mut()
        .ok_or("missing reservation")?
        .version = cell_p2p::MEMORY_RESERVATION_VERSION;
    registry.heartbeat(&fixture.peer, &report, epoch, fixture.current, 101)?;
    assert_eq!(
        registry.nodes(epoch, 101)?[0]
            .report
            .as_ref()
            .ok_or("missing report")?
            .peer_network,
        report.report.peer_network
    );
    Ok(())
}

struct Fixture {
    root: tempfile::TempDir,
    identity: Identity,
    peer: PeerDigest,
    node: NodeId,
    tag: AgentTag,
    current: i64,
}

impl Fixture {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let identity = initialize(
            root.path(),
            NodeId::new(),
            "127.0.0.1:39999".parse()?,
            crate::cluster::ControlTransport::Tcp,
        )?;
        let current = now()?;
        let node = NodeId::new();
        let mut registry = Registry::open(root.path(), identity.clone())?;
        let grant = registry.token(Role::Worker, 900, current)?;
        let certificate = registry.enroll(
            &Enrollment {
                cluster: identity.info.id,
                node,
                role: Role::Worker,
                token: grant.token,
                csr: pki::csr(&rcgen::KeyPair::generate()?)?,
            },
            current,
        )?;
        Ok(Self {
            root,
            identity,
            peer: certificate.member.certificate_sha256,
            node,
            tag: AgentTag {
                id: AgentId::new(),
                generation: NonZeroU64::new(1).ok_or("zero")?,
            },
            current,
        })
    }

    fn hello(&self) -> Connect {
        Connect {
            protocol: versions::CLUSTER_PROTOCOL,
            agent: self.tag,
            boot_id: RequestId::new().to_string().into(),
            last_controller_epoch: 0,
        }
    }

    fn report(&self, session: WorkerSession, boot: &BootId, sequence: u64) -> Result<Heartbeat> {
        Ok(Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence: NonZeroU64::new(sequence)
                .ok_or_else(|| Error::invalid("test sequence is zero"))?,
            report: Report {
                peer_network: None,
                ingress: None,
                scheduling: None,
                capabilities: [Capability::Execution].into(),
                execution_error: None,
                id: self.node,
                boot_id: boot.clone(),
                architecture: "x86_64".into(),
                operating_system: "linux".into(),
                runtimes: BTreeSet::from([Runtime::Firecracker]),
                diagnostic_unjailed: true,
                minimum_isolation: Default::default(),
                capacity: crate::node::Capacity {
                    logical_cpus: 2,
                    memory_total_mib: 1024,
                    memory_available_mib: 512,
                    storage_total_bytes: 4096,
                    storage_available_bytes: 2048,
                    gpus: Default::default(),
                },
            },
        })
    }
}

#[test]
fn test_worker_peer_destination_requires_its_own_enrolled_binding() -> Result {
    let fixture = Fixture::create()?;
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    let epoch = registry.next_controller_epoch()?;
    let hello = fixture.hello();
    let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
    let identity = cell_p2p::Identity::create(&fixture.root.path().peer_directory())?;
    let mut report = fixture.report(connected.session, &hello.boot_id, 1)?;
    report.report.peer_network = Some(cell_p2p::MemoryReservation {
        version: cell_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    });
    report.report.ingress = Some(Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer: identity.peer_id(),
        connected: true,
    });
    assert!(
        registry
            .heartbeat(&fixture.peer, &report, epoch, fixture.current, 100)
            .is_err()
    );
    let member = registry.authenticate(&fixture.peer, fixture.current, Role::Worker)?;
    let proof = peers::BindRequest::sign(&identity, &member, RequestId::new())?;
    registry.bind_peer(&fixture.peer, Role::Worker, &proof, fixture.current)?;
    registry.heartbeat(&fixture.peer, &report, epoch, fixture.current, 100)?;
    report.sequence = NonZeroU64::new(2).ok_or("zero")?;
    report.report.ingress = Some(Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer: cell_p2p::PeerId::random(),
        connected: true,
    });
    assert!(
        registry
            .heartbeat(&fixture.peer, &report, epoch, fixture.current, 101)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_duplicate_reports_do_not_refresh_liveness_and_stale_or_conflicting_reports_are_refused()
-> Result {
    let fixture = Fixture::create()?;
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    let epoch = registry.next_controller_epoch()?;
    let hello = fixture.hello();
    let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
    let first = fixture.report(connected.session, &hello.boot_id, 1)?;
    registry.heartbeat(&fixture.peer, &first, epoch, fixture.current, 100)?;
    registry.heartbeat(&fixture.peer, &first, epoch, fixture.current, 20_000)?;
    assert_eq!(
        registry.nodes(epoch, 20_000)?[0].availability,
        Availability::Offline
    );
    let second = fixture.report(connected.session, &hello.boot_id, 2)?;
    registry.heartbeat(&fixture.peer, &second, epoch, fixture.current, 20_001)?;
    assert_eq!(
        registry.nodes(epoch, 20_002)?[0].availability,
        Availability::Online
    );
    assert!(
        registry
            .heartbeat(&fixture.peer, &first, epoch, fixture.current, 20_003)
            .is_err()
    );
    let mut conflicting = second;
    conflicting.report.capacity.logical_cpus = 3;
    assert!(
        registry
            .heartbeat(&fixture.peer, &conflicting, epoch, fixture.current, 20_003)
            .is_err()
    );
    let mut foreign = fixture.report(connected.session, &hello.boot_id, 3)?;
    foreign.report.id = NodeId::new();
    assert!(
        registry
            .heartbeat(&fixture.peer, &foreign, epoch, fixture.current, 20_003)
            .is_err()
    );
    assert_eq!(
        registry.nodes(epoch, 20_004)?[0]
            .last_sequence
            .map(NonZeroU64::get),
        Some(2)
    );
    Ok(())
}

#[test]
fn test_newer_worker_incarnations_fence_delayed_messages_and_closed_sessions_cannot_revive()
-> Result {
    let fixture = Fixture::create()?;
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    let epoch = registry.next_controller_epoch()?;
    let mut hello = fixture.hello();
    let first = registry
        .connect(&fixture.peer, &hello, epoch, fixture.current)?
        .session;
    let heartbeat = fixture.report(first, &hello.boot_id, 1)?;
    registry.heartbeat(&fixture.peer, &heartbeat, epoch, fixture.current, 100)?;
    let goodbye = Disconnect {
        protocol: versions::CLUSTER_PROTOCOL,
        session: first,
        sequence: NonZeroU64::new(2).ok_or("zero")?,
    };
    registry.disconnect(&fixture.peer, &goodbye, epoch, fixture.current)?;
    registry.disconnect(&fixture.peer, &goodbye, epoch, fixture.current)?;
    assert!(
        registry
            .connect(&fixture.peer, &hello, epoch, fixture.current)
            .is_err()
    );
    assert!(
        registry
            .heartbeat(&fixture.peer, &heartbeat, epoch, fixture.current, 101)
            .is_err()
    );
    hello.agent = AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(2).ok_or("zero")?,
    };
    let second = registry
        .connect(&fixture.peer, &hello, epoch, fixture.current)?
        .session;
    registry.heartbeat(
        &fixture.peer,
        &fixture.report(second, &hello.boot_id, 1)?,
        epoch,
        fixture.current,
        102,
    )?;
    assert!(
        registry
            .disconnect(&fixture.peer, &goodbye, epoch, fixture.current)
            .is_err()
    );
    assert_eq!(registry.nodes(epoch, 103)?[0].agent, Some(hello.agent));
    assert_eq!(
        registry.nodes(epoch, 103)?[0].availability,
        Availability::Online
    );
    registry.revoke(fixture.node)?;
    assert_eq!(
        registry
            .heartbeat(
                &fixture.peer,
                &fixture.report(second, &hello.boot_id, 2)?,
                epoch,
                fixture.current,
                104
            )
            .err()
            .ok_or("accepted revoked worker")?
            .category(),
        Category::PermissionDenied
    );
    assert_eq!(
        registry.nodes(epoch, 104)?[0].availability,
        Availability::Revoked
    );
    Ok(())
}

#[test]
fn test_controller_incarnations_require_reconnection_and_reject_a_worker_with_later_history()
-> Result {
    let fixture = Fixture::create()?;
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    let first_epoch = registry.next_controller_epoch()?;
    let mut hello = fixture.hello();
    let first = registry
        .connect(&fixture.peer, &hello, first_epoch, fixture.current)?
        .session;
    let heartbeat = fixture.report(first, &hello.boot_id, 1)?;
    registry.heartbeat(&fixture.peer, &heartbeat, first_epoch, fixture.current, 100)?;
    let second_epoch = registry.next_controller_epoch()?;
    assert_eq!(
        registry.nodes(second_epoch, 101)?[0].availability,
        Availability::Offline
    );
    assert!(
        registry
            .heartbeat(&fixture.peer, &heartbeat, first_epoch, fixture.current, 101)
            .is_err()
    );
    assert!(
        registry
            .heartbeat(
                &fixture.peer,
                &heartbeat,
                second_epoch,
                fixture.current,
                101
            )
            .is_err()
    );
    hello.last_controller_epoch = second_epoch.get() + 1;
    assert!(
        registry
            .connect(&fixture.peer, &hello, second_epoch, fixture.current)
            .is_err()
    );
    hello.last_controller_epoch = first_epoch.get();
    let second = registry
        .connect(&fixture.peer, &hello, second_epoch, fixture.current)?
        .session;
    registry.heartbeat(
        &fixture.peer,
        &fixture.report(second, &hello.boot_id, 1)?,
        second_epoch,
        fixture.current,
        102,
    )?;
    assert_eq!(
        registry.nodes(second_epoch, 103)?[0].availability,
        Availability::Online
    );
    Ok(())
}
