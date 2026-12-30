use std::num::NonZeroU64;

use capsid_cluster_protocol::{BindRequest, sessions::*};
use capsid_cluster_registry::{Moment, Registry, testing::report};
use capsid_core::{Category, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_identity::PeerDigest;
use capsid_model::{
    AgentTag, AttemptId, NodeId, RequestId,
    cluster::{Role, WorkerSession},
    time::{BootId, UnixMillis},
    versions,
};
use capsid_placement::node::{Ingress, Report};

use crate::testing::{Cluster, tag};

struct Fixture {
    cluster: Cluster,

    peer: PeerDigest,

    node: NodeId,

    tag: AgentTag,

    current: UnixMillis,
}

impl Fixture {
    fn create() -> Result<Self> {
        let cluster = Cluster::create()?;
        let current = UnixMillis::now();
        let worker = cluster.worker()?;
        Ok(Self {
            peer: worker.peer,
            node: worker.node,
            cluster,
            tag: tag(1)?,
            current,
        })
    }

    fn hello(&self) -> Connect {
        Connect {
            protocol: versions::CLUSTER_PROTOCOL,
            agent: self.tag,
            boot_id: BootId::new(),
            last_controller_epoch: 0,
        }
    }

    fn at(&self, boot_ms: u64) -> Moment {
        Moment {
            wall: self.current,
            boot_ms,
        }
    }

    // A heartbeat that the leader answers without naming leases.
    fn heartbeat(
        &self,
        registry: &mut Registry,
        report: &Heartbeat,
        epoch: NonZeroU64,
        boot_ms: u64,
    ) -> Result<Ack, Error> {
        registry.heartbeat(
            &self.peer,
            report,
            epoch,
            self.at(boot_ms),
            Vec::new(),
            None,
        )
    }

    fn report(&self, session: WorkerSession, boot: &BootId, sequence: u64) -> Result<Heartbeat> {
        Ok(Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence: NonZeroU64::new(sequence)
                .ok_or_else(|| Error::invalid("test sequence is zero"))?,
            report: Report {
                boot_id: *boot,
                ..report(self.node)
            },
        })
    }
}

#[test]
fn test_worker_peer_destination_requires_its_own_enrolled_binding() -> Result {
    let fixture = Fixture::create()?;
    let mut registry = fixture.cluster.registry()?;
    let epoch = registry.next_controller_epoch()?;
    let hello = fixture.hello();
    let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.at(0))?;
    let identity = capsid_p2p::Identity::create(&StateRoot::new(fixture.cluster.path()).peer())?;
    let mut report = fixture.report(connected.session, &hello.boot_id, 1)?;
    report.report.peer_network = Some(capsid_p2p::MemoryReservation {
        version: capsid_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    });
    report.report.ingress = Some(Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer: identity.peer_id(),
        connected: true,
    });
    assert!(
        fixture
            .heartbeat(&mut registry, &report, epoch, 100)
            .is_err()
    );
    let member = registry.authorize(&fixture.peer, fixture.current, Role::Worker)?;
    let proof = BindRequest::sign(&identity, &member, RequestId::new())?;
    registry.bind_peer(&fixture.peer, Role::Worker, &proof, fixture.current)?;
    fixture.heartbeat(&mut registry, &report, epoch, 100)?;
    report.sequence = NonZeroU64::new(2).ok_or("zero")?;
    report.report.ingress = Some(Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer: capsid_p2p::PeerId::random(),
        connected: true,
    });
    assert!(
        fixture
            .heartbeat(&mut registry, &report, epoch, 101)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_newer_worker_incarnations_fence_delayed_messages_and_closed_sessions_cannot_revive()
-> Result {
    let fixture = Fixture::create()?;
    let mut registry = fixture.cluster.registry()?;
    let epoch = registry.next_controller_epoch()?;
    let mut hello = fixture.hello();
    let first = registry
        .connect(&fixture.peer, &hello, epoch, fixture.at(0))?
        .session;
    let heartbeat = fixture.report(first, &hello.boot_id, 1)?;
    fixture.heartbeat(&mut registry, &heartbeat, epoch, 100)?;
    let goodbye = Disconnect {
        protocol: versions::CLUSTER_PROTOCOL,
        session: first,
        sequence: NonZeroU64::new(2).ok_or("zero")?,
    };
    registry.disconnect(&fixture.peer, &goodbye, epoch, fixture.at(0))?;
    registry.disconnect(&fixture.peer, &goodbye, epoch, fixture.at(0))?;
    assert!(
        registry
            .connect(&fixture.peer, &hello, epoch, fixture.at(0))
            .is_err()
    );
    assert!(
        fixture
            .heartbeat(&mut registry, &heartbeat, epoch, 101)
            .is_err()
    );
    hello.agent = tag(2)?;
    let second = registry
        .connect(&fixture.peer, &hello, epoch, fixture.at(0))?
        .session;
    fixture.heartbeat(
        &mut registry,
        &fixture.report(second, &hello.boot_id, 1)?,
        epoch,
        102,
    )?;
    assert!(
        registry
            .disconnect(&fixture.peer, &goodbye, epoch, fixture.at(0))
            .is_err()
    );
    assert_eq!(
        registry.list_nodes_in(epoch, fixture.at(103))?[0].agent,
        Some(hello.agent)
    );
    assert_eq!(
        registry.list_nodes_in(epoch, fixture.at(103))?[0].availability,
        Availability::Online
    );
    registry.revoke(fixture.node, UnixMillis::now())?;
    assert_eq!(
        fixture
            .heartbeat(
                &mut registry,
                &fixture.report(second, &hello.boot_id, 2)?,
                epoch,
                104
            )
            .err()
            .ok_or("accepted revoked worker")?
            .category(),
        Category::PermissionDenied
    );
    assert_eq!(
        registry.list_nodes_in(epoch, fixture.at(104))?[0].availability,
        Availability::Revoked
    );
    Ok(())
}

#[test]
fn test_the_answer_to_a_repeated_heartbeat_renews_no_lease() -> Result {
    let fixture = Fixture::create()?;
    let mut registry = fixture.cluster.registry()?;
    let epoch = registry.next_controller_epoch()?;
    let hello = fixture.hello();
    let session = registry
        .connect(&fixture.peer, &hello, epoch, fixture.at(0))?
        .session;
    let report = fixture.report(session, &hello.boot_id, 1)?;
    let leases = vec![AttemptId::new()];
    for renewed in [leases.clone(), Vec::new()] {
        let ack = registry.heartbeat(
            &fixture.peer,
            &report,
            epoch,
            fixture.at(100),
            leases.clone(),
            None,
        )?;
        assert_eq!(ack.leases, renewed);
    }
    Ok(())
}

#[test]
fn test_controller_incarnations_require_reconnection_and_reject_a_worker_with_later_history()
-> Result {
    let fixture = Fixture::create()?;
    let mut registry = fixture.cluster.registry()?;
    let first_epoch = registry.next_controller_epoch()?;
    let mut hello = fixture.hello();
    let first = registry
        .connect(&fixture.peer, &hello, first_epoch, fixture.at(0))?
        .session;
    let heartbeat = fixture.report(first, &hello.boot_id, 1)?;
    fixture.heartbeat(&mut registry, &heartbeat, first_epoch, 100)?;
    let second_epoch = registry.next_controller_epoch()?;
    assert_eq!(
        registry.list_nodes_in(second_epoch, fixture.at(101))?[0].availability,
        Availability::Offline
    );
    assert!(
        fixture
            .heartbeat(&mut registry, &heartbeat, first_epoch, 101)
            .is_err()
    );
    assert!(
        fixture
            .heartbeat(&mut registry, &heartbeat, second_epoch, 101)
            .is_err()
    );
    hello.last_controller_epoch = second_epoch.get() + 1;
    assert!(
        registry
            .connect(&fixture.peer, &hello, second_epoch, fixture.at(0))
            .is_err()
    );
    hello.last_controller_epoch = first_epoch.get();
    let second = registry
        .connect(&fixture.peer, &hello, second_epoch, fixture.at(0))?
        .session;
    fixture.heartbeat(
        &mut registry,
        &fixture.report(second, &hello.boot_id, 1)?,
        second_epoch,
        102,
    )?;
    assert_eq!(
        registry.list_nodes_in(second_epoch, fixture.at(103))?[0].availability,
        Availability::Online
    );
    Ok(())
}
