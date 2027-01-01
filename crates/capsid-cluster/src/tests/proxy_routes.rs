use std::{collections::BTreeMap, num::NonZeroU64, time::Instant};

use capsid_authority::REPORT_TTL;
use capsid_cluster_protocol::relay;
use capsid_cluster_registry::{Moment, Registry, Worker};
use capsid_core::{Category, files, testing::Result};
use capsid_error as error;
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{Identity, PeerDigest, private_read};
use capsid_model::{
    NodeId, PublishedPort, RequestId, Valid, WorkloadId,
    publication::{Publication, Route},
    time::UnixMillis,
    versions, workload,
};
use capsid_placement::node::NodeAddress;
use capsid_proxy::routes::*;
use capsid_publication::save_route;
use capsid_store::ControllerStore;
use capsid_workload::publishers;

use crate::testing::{Cluster, tag};

struct Fixture {
    cluster: Cluster,

    store: ControllerStore,

    peer: PeerDigest,

    node: NodeId,

    epoch: NonZeroU64,

    workload: WorkloadId,

    route: Route,

    ports: Vec<PublishedPort>,
}

impl Fixture {
    fn create() -> Result<Self> {
        let cluster = Cluster::at(free_address()?.try_into()?)?;
        let state = StateRoot::new(cluster.path());
        let epoch = cluster.registry()?.next_controller_epoch()?;
        let proxy = cluster.proxy()?;
        let mut store = cluster.store()?;
        let spec: workload::Spec = serde_json::from_value(
            serde_json::json!({"name":"web","kind":"service","image":"base","egress":"none",
            "published_ports":["127.0.0.1:8000:8080"]}),
        )?;
        let workload = store
            .deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?
            .id;
        let route = Route {
            version: versions::STATE_RECORD,
            generation: 1,
            targets: Vec::new(),
            split: None,
        };
        files::private_directory(&state.publisher(workload))?;
        save_route(&state.publisher(workload).route(), &route)?;
        Ok(Self {
            cluster,
            store,
            peer: proxy.peer,
            node: proxy.node,
            epoch,
            workload,
            route,
            ports: vec!["127.0.0.1:9000:8080".parse()?],
        })
    }

    fn poll(&self) -> Result<RoutePoll> {
        Ok(RoutePoll {
            version: versions::CLUSTER_PROTOCOL,
            agent: tag(1)?,
            sequence: NonZeroU64::MIN,
            last_controller_epoch: 0,
            service: self.workload.to_string(),
            ports: self.ports.clone(),
            observation: Observation::Pending,
        })
    }

    fn send(&mut self, poll: &RoutePoll) -> error::Result<RouteAssignment> {
        let mut registry = self.cluster.registry()?;
        let worker = Worker {
            root: &StateRoot::new(self.cluster.path()),
            registry: &mut registry,
            store: &mut self.store,
            peer: &self.peer,
            epoch: self.epoch,
            now: Moment::now()?,
        };
        poll_routes(worker, poll.clone())
    }

    fn publication(&self) -> Result<Publication> {
        let mut publication = Publication {
            sampled_at: None,
            generation: Some(self.route.generation),
            targets: self.route.targets.clone(),
            bound: true,
            process: None,
            waiting: 0,
            connections: BTreeMap::new(),
            error: None,
        };
        merge(
            &StateRoot::new(self.cluster.path()),
            &self.store,
            self.workload,
            &mut publication,
        )?;
        Ok(publication)
    }

    fn close(&self, poll: &RoutePoll) -> Result<()> {
        let mut registry = self.cluster.registry()?;
        close(
            &mut registry,
            &self.peer,
            Close {
                version: versions::CLUSTER_PROTOCOL,
                agent: poll.agent,
                workload: Some(self.workload),
            },
            UnixMillis::now(),
        )?;
        Ok(())
    }
}

#[test]
fn test_proxy_and_controller_incarnations_reject_stale_messages_without_releasing_ownership()
-> Result {
    let mut fixture = Fixture::create()?;
    let mut first = fixture.poll()?;
    fixture.send(&first)?;
    let mut next: RoutePoll = serde_json::from_slice(&serde_json::to_vec(&first)?)?;
    next.agent = tag(2)?;
    fixture.send(&next)?;
    assert!(fixture.send(&first).is_err());
    assert!(fixture.close(&first).is_err());
    assert!(!stopped(
        &StateRoot::new(fixture.cluster.path()),
        &fixture.store,
        fixture.workload
    )?);
    let old_epoch = fixture.epoch;
    let mut registry = fixture.cluster.registry()?;
    fixture.epoch = registry.next_controller_epoch()?;
    drop(registry);
    first = next;
    first.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    first.last_controller_epoch = old_epoch.get();
    first.observation = Observation::Serving {
        epoch: old_epoch,
        route: fixture.route.clone(),
        admission: 0,
        waiting: 0,
        connections: BTreeMap::new(),
    };
    fixture.send(&first)?;
    assert!(!fixture.publication()?.bound);
    first.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    first.last_controller_epoch = fixture.epoch.get();
    first.observation = Observation::Serving {
        epoch: fixture.epoch,
        route: fixture.route.clone(),
        admission: 0,
        waiting: 0,
        connections: BTreeMap::new(),
    };
    fixture.send(&first)?;
    assert!(fixture.publication()?.bound);
    let current = fixture.epoch;
    fixture.epoch = old_epoch;
    first.sequence = NonZeroU64::new(4).ok_or("sequence")?;
    first.last_controller_epoch = old_epoch.get();
    first.observation = Observation::Pending;
    assert!(fixture.send(&first).is_err());
    fixture.epoch = current;
    assert!(fixture.publication()?.bound);
    Ok(())
}

#[test]
fn test_revocation_denies_new_routes_but_preserves_idempotent_listener_release_proof() -> Result {
    let mut fixture = Fixture::create()?;
    let poll = fixture.poll()?;
    fixture.send(&poll)?;
    fixture
        .store
        .remove_workload(fixture.workload, RequestId::new(), false, UnixMillis::now())?;
    assert!(!publishers::stopped(
        &StateRoot::new(fixture.cluster.path()),
        &fixture.store,
        fixture.workload
    )?);
    let mut registry = fixture.cluster.registry()?;
    registry.revoke(fixture.node, UnixMillis::now())?;
    drop(registry);
    assert_eq!(
        fixture
            .send(&poll)
            .err()
            .ok_or("revoked routes accepted")?
            .category(),
        Category::PermissionDenied
    );
    fixture.close(&poll)?;
    fixture.close(&poll)?;
    let mut never_started = fixture.poll()?;
    never_started.agent.generation = NonZeroU64::new(2).ok_or("generation")?;
    fixture.close(&never_started)?;
    assert!(publishers::stopped(
        &StateRoot::new(fixture.cluster.path()),
        &fixture.store,
        fixture.workload
    )?);
    Ok(())
}

#[test]
fn test_a_lost_initial_reply_can_release_only_the_same_nodes_accepted_actor() -> Result {
    let mut fixture = Fixture::create()?;
    let poll = fixture.poll()?;
    // The server commits ownership; the client never publishes the returned workload ID.
    let _ = fixture.send(&poll)?;
    let mut registry = fixture.cluster.registry()?;
    let mut request = Close {
        version: versions::CLUSTER_PROTOCOL,
        agent: tag(poll.agent.generation.get())?,
        workload: None,
    };
    assert!(
        close(
            &mut registry,
            &fixture.peer,
            request.clone(),
            UnixMillis::now()
        )
        .is_err()
    );
    assert!(!stopped(
        &StateRoot::new(fixture.cluster.path()),
        &fixture.store,
        fixture.workload
    )?);
    request.agent = poll.agent;
    close(
        &mut registry,
        &fixture.peer,
        request.clone(),
        UnixMillis::now(),
    )?;
    close(
        &mut registry,
        &fixture.peer,
        request.clone(),
        UnixMillis::now(),
    )?;
    assert!(stopped(
        &StateRoot::new(fixture.cluster.path()),
        &fixture.store,
        fixture.workload
    )?);
    Ok(())
}

// Late enough that the proxy's last poll says nothing about it any more.
fn later() -> Instant {
    Instant::now() + REPORT_TTL
}

fn fencing_request(snapshot: &fencing::Ownership) -> fencing::FenceRequest {
    fencing::FenceRequest {
        expected_sha256: snapshot.sha256.clone(),
        evidence: "hypervisor power-off receipt test-42; all proxy relays stopped".into(),
    }
}

#[test]
fn test_external_fencing_releases_only_the_inspected_actor_and_persists_exact_replay() -> Result {
    let mut fixture = Fixture::create()?;
    let identity: Identity =
        private_read(&StateRoot::new(fixture.cluster.path()).cluster().identity())?;
    let mut poll = fixture.poll()?;
    fixture.send(&poll)?;
    let mut registry = Registry::open(&fixture.cluster.authority, identity.clone())?;
    let old = fencing::inspect(&mut registry, fixture.node)?;
    assert!(old.reporting);
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    fixture.send(&poll)?;
    assert_eq!(
        fencing::fence(
            &mut registry,
            fixture.node,
            fencing_request(&old),
            Instant::now()
        )
        .err()
        .ok_or("a proxy that still polls was fenced")?
        .category(),
        Category::Conflict
    );
    let current = fencing::inspect(&mut registry, fixture.node)?;
    assert!(!current.closed && !current.revoked && current.fence.is_none());
    let receipt = fencing::fence(
        &mut registry,
        fixture.node,
        fencing_request(&current),
        later(),
    )?;
    assert_eq!(receipt.agent, poll.agent);
    assert_eq!(receipt.workload, fixture.workload);
    assert_eq!(receipt.node, fixture.node);
    assert!(stopped(
        &StateRoot::new(fixture.cluster.path()),
        &fixture.store,
        fixture.workload
    )?);
    assert!(fixture.publication()?.bound);
    assert!(fixture.send(&poll).is_err());
    poll.agent = tag(2)?;
    poll.sequence = NonZeroU64::MIN;
    assert!(fixture.send(&poll).is_err());
    drop(registry);
    let mut registry = Registry::open(&fixture.cluster.authority, identity.clone())?;
    registry.next_controller_epoch()?;
    assert_eq!(
        fencing::fence(
            &mut registry,
            fixture.node,
            fencing_request(&current),
            later()
        )?,
        receipt
    );
    let after = fencing::inspect(&mut registry, fixture.node)?;
    assert!(after.closed && after.revoked);
    assert_eq!(after.fence, Some(receipt));
    let mut different = fencing_request(&current);
    different.evidence.push_str(" changed");
    assert_eq!(
        fencing::fence(&mut registry, fixture.node, different, later())
            .err()
            .ok_or("changed retry accepted")?
            .category(),
        Category::Conflict
    );
    Ok(())
}

#[test]
fn test_a_proxy_identity_cannot_change_between_service_and_attachment_relay_assignments() -> Result
{
    let mut fixture = Fixture::create()?;
    let mut registry = fixture.cluster.registry()?;
    let relay = relay::RelayPoll {
        version: versions::CLUSTER_PROTOCOL,
        workers: BTreeMap::new(),
        agent: fixture.poll()?.agent,
        sequence: NonZeroU64::MIN,
        last_controller_epoch: 0,
        destination: NodeAddress::Tcp {
            endpoint: "127.0.0.1:45555".parse()?,
        },
    };
    registry.poll_relay(&fixture.peer, fixture.epoch, relay.clone(), Moment::now()?)?;
    drop(registry);
    assert!(fixture.send(&fixture.poll()?).is_err());
    let mut fixture = Fixture::create()?;
    fixture.send(&fixture.poll()?)?;
    let mut registry = fixture.cluster.registry()?;
    assert!(
        registry
            .poll_relay(&fixture.peer, fixture.epoch, relay.clone(), Moment::now()?)
            .is_err()
    );
    Ok(())
}
