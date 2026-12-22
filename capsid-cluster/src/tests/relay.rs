use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_authority::Authority;
use capsid_cluster_protocol::{
    BindRequest, Enrollment,
    relay::{RelayAssignment, RelayPoll},
    sessions::Heartbeat,
};
use capsid_cluster_registry::{Moment, Registry, relay::*};
use capsid_core::testing::Result;
use capsid_error::Error;
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{ControlTransport, Credentials, Identity, PeerDigest, SigningRequest};
use capsid_model::{
    AgentId, AgentTag, NodeId, RequestId,
    cluster::{Role, WorkerSession},
    time::{BootId, UnixMillis},
    versions,
};
use capsid_placement::node::{Capability, Capacity, Ingress, NodeAddress};
use capsid_store::testing::reporting;

use crate::testing::Cluster;

struct Fixture {
    cluster: Cluster,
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
        let cluster = Cluster::create()?;
        let proxy = cluster.proxy()?;
        let mut report = reporting(&[
            Capability::Management,
            Capability::RemoteCopy,
            Capability::Attachments,
            Capability::DirectAttachments,
            Capability::Execution,
        ]);
        report.boot_id = BootId::from(RequestId::new().to_string());
        report.ingress = Some(Ingress::Direct {
            version: versions::CLUSTER_PROTOCOL,
            endpoint: "127.0.0.1:45556".parse()?,
        });
        report.capacity = Capacity {
            logical_cpus: 2,
            vcpus: 2,
            memory_total_mib: 1024,
            memory_available_mib: 512,
            storage_total_bytes: 4096,
            storage_available_bytes: 2048,
            checkpoint_total_bytes: 1 << 40,
            checkpoint_free_bytes: 1 << 40,
            gpus: Vec::new(),
        };
        let worker = cluster.connected_worker(report)?;
        Ok(Self {
            cluster,
            proxy: proxy.node,
            proxy_peer: proxy.peer,
            worker: worker.member.node,
            worker_peer: worker.member.peer,
            epoch: worker.epoch,
            session: worker.session,
            report: worker.heartbeat,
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

    fn send(&self, poll: &RelayPoll) -> Result<RelayAssignment> {
        let mut registry = self.cluster.registry()?;
        Ok(registry.poll_relay(&self.proxy_peer, self.epoch, poll.clone(), Moment::now()?)?)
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
    let peer = capsid_p2p::Identity::create(&StateRoot::new(fixture.cluster.path()).peer())?;
    poll.destination = NodeAddress::Libp2p {
        peer: peer.peer_id(),
    };
    assert!(fixture.send(&poll).is_err());
    let mut registry = fixture.cluster.registry()?;
    let member = registry.authorize(&fixture.proxy_peer, UnixMillis::now(), Role::Proxy)?;
    let proof = BindRequest::sign(&peer, &member, RequestId::new())?;
    registry.bind_peer(&fixture.proxy_peer, Role::Proxy, &proof, UnixMillis::now())?;
    fixture.send(&poll)?;
    let next = capsid_p2p::Identity::create(&fixture.cluster.path().join("next-peer"))?;
    let proof = BindRequest::sign(&next, &member, RequestId::new())?;
    poll.destination = NodeAddress::Libp2p {
        peer: next.peer_id(),
    };
    assert!(fixture.send(&poll).is_err());
    registry.replace_peer(peer.peer_id(), &proof, UnixMillis::now())?;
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
    let mut registry = f.cluster.registry()?;
    let plan = registry
        .select_relay(f.worker, Moment::now()?)?
        .ok_or("no plan")?;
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
    assert!(check(&registry.connection, &plan, Moment::now()?).is_err());
    let plan = registry
        .select_relay(f.worker, Moment::now()?)?
        .ok_or("no plan")?;
    f.epoch = registry.next_controller_epoch()?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(check(&registry.connection, &plan, Moment::now()?).is_err());
    assert!(
        registry
            .poll_relay(&f.proxy_peer, plan.epoch, poll.clone(), Moment::now()?)
            .is_err()
    );
    // A retained exact request may reconnect to the newer controller, but its
    // cached worker report must reconnect before another ticket is issued.
    f.send(&poll)?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(
        registry
            .with_attachment_execution(
                &f.worker_peer,
                f.session,
                plan.epoch,
                Some(&plan),
                Moment::now()?,
                |_| Ok(())
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_relay_selection_never_falls_back_after_configuration_and_requires_live_capable_workers()
-> Result {
    let mut f = Fixture::create()?;
    let mut registry = f.cluster.registry()?;
    assert!(registry.select_relay(f.worker, Moment::now()?)?.is_none());
    let mut poll = f.poll()?;
    f.send(&poll)?;
    assert!(registry.select_relay(f.worker, Moment::now()?)?.is_some());
    f.report.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.report
        .report
        .capabilities
        .remove(&Capability::DirectAttachments);
    registry.heartbeat(
        &f.worker_peer,
        &f.report,
        f.epoch,
        UnixMillis::now(),
        capsid_host::boot_time()?.ms,
        Vec::new(),
    )?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    assert!(f.send(&poll)?.workers.is_empty());
    registry.revoke(f.proxy)?;
    assert!(f.send(&poll).is_err());
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(!registry.relays(Moment::now()?)?[0].online);
    Ok(())
}

#[test]
fn test_proxy_and_worker_authorization_share_the_claim_transaction_and_expired_relay_leases_are_denied()
-> Result {
    let f = Fixture::create()?;
    let poll = f.poll()?;
    f.send(&poll)?;
    let mut registry = f.cluster.registry()?;
    let plan = registry
        .select_relay(f.worker, Moment::now()?)?
        .ok_or("no plan")?;
    assert!(
        registry
            .with_attachment_execution(
                &f.worker_peer,
                f.session,
                f.epoch,
                Some(&plan),
                Moment::now()?,
                |_| Ok(())
            )
            .is_ok()
    );
    assert!(
        registry
            .poll_relay(&f.worker_peer, f.epoch, poll.clone(), Moment::now()?)
            .is_err()
    );
    registry.connection.execute_unreplicated(
        "UPDATE proxy_relays SET record=json_set(record,'$.seen_ms',0)",
        [],
    )?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    assert!(check(&registry.connection, &plan, Moment::now()?).is_err());
    f.send(&poll)?;
    registry.revoke(f.proxy)?;
    let mut called = false;
    assert!(
        registry
            .with_attachment_execution(
                &f.worker_peer,
                f.session,
                f.epoch,
                Some(&plan),
                Moment::now()?,
                |_| {
                    called = true;
                    Ok(())
                }
            )
            .is_err()
    );
    assert!(!called);
    Ok(())
}

#[test]
fn test_clients_require_acknowledgement_of_the_current_controller_and_exact_worker_address()
-> Result {
    let mut f = Fixture::create()?;
    let mut registry = f.cluster.registry()?;
    let mut poll = f.poll()?;
    poll.last_controller_epoch = 0;
    poll.workers.clear();
    f.send(&poll)?;
    assert!(!registry.relays(Moment::now()?)?[0].online);
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    poll.last_controller_epoch = f.epoch.get();
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.send(&poll)?;
    assert!(registry.relays(Moment::now()?)?[0].online);
    assert_eq!(registry.relays(Moment::now()?)?[0].acknowledged_workers, 0);
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    poll.workers
        .insert(f.worker, f.report.report.ingress.ok_or("endpoint")?);
    poll.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    f.send(&poll)?;
    assert!(registry.select_relay(f.worker, Moment::now()?)?.is_some());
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
        UnixMillis::now(),
        capsid_host::boot_time()?.ms,
        Vec::new(),
    )?;
    assert!(registry.select_relay(f.worker, Moment::now()?).is_err());
    poll.workers
        .insert(f.worker, f.report.report.ingress.ok_or("endpoint")?);
    poll.sequence = NonZeroU64::new(4).ok_or("sequence")?;
    f.send(&poll)?;
    assert!(registry.select_relay(f.worker, Moment::now()?)?.is_some());
    Ok(())
}

#[tokio::test]
async fn test_relay_heartbeats_do_not_require_an_execution_actor_or_wait_for_image_preparation()
-> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let endpoint = free_address()?.try_into()?;
    let service = crate::Service::new(state.clone(), Authority::isolated(&state.controller_db())?);
    let info = service
        .initialize(NodeId::new(), endpoint, ControlTransport::Tcp)
        .await?;
    let identity: Identity = capsid_identity::private_read(&state.cluster().identity())?;
    let mut registry = Registry::open(service.authority(), identity.clone())?;
    let token = registry.token(Role::Proxy, 900, UnixMillis::now())?;
    let node = NodeId::new();
    let key = SigningRequest::generate()?;
    let cert = registry.enroll(
        &Enrollment {
            cluster: info.id,
            node,
            role: Role::Proxy,
            token: token.token,
            csr: key.csr,
        },
        UnixMillis::now(),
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
    let snapshot: RelayAssignment = capsid_cluster_protocol::call(
        &state,
        &info,
        Some(Credentials {
            certificate: &cert.certificate,
            key: &key.key,
        }),
        &request,
    )
    .await?;
    assert_eq!(snapshot.node, node);
    assert!(snapshot.workers.is_empty());
    assert!(snapshot.epoch.get() > 0);
    assert_eq!(snapshot.controllers, info.controllers);
    service.shutdown().await;
    Ok(())
}
