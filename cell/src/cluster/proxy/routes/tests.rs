use std::sync::Arc;

use super::*;
use crate::cluster::{self, Enrollment, pki};
use crate::domain::{AgentId, RequestId};
use rcgen::KeyPair;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

struct Fixture {
    root: tempfile::TempDir,
    identity: Identity,
    store: ControllerStore,
    peer: String,
    node: NodeId,
    epoch: NonZeroU64,
    workload: WorkloadId,
    route: Route,
    ports: Vec<PublishedPort>,
}
impl Fixture {
    fn new() -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
        let endpoint = socket.local_addr()?.try_into()?;
        drop(socket);
        let identity = cluster::initialize(
            root.path(),
            NodeId::new(),
            endpoint,
            cluster::ControlTransport::Tcp,
        )?;
        let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
        let epoch = registry.next_controller_epoch()?;
        let grant = registry.token(Role::Proxy, 900, now()?)?;
        let node = NodeId::new();
        let certificate = registry.enroll(
            &Enrollment {
                cluster: identity.info.id,
                node,
                role: Role::Proxy,
                token: grant.token,
                csr: pki::csr(&KeyPair::generate()?)?,
            },
            now()?,
        )?;
        drop(registry);
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let spec = serde_json::from_value(
            serde_json::json!({"name":"web","kind":"service","image":"base","egress":"none",
            "publish":["127.0.0.1:8000:8080"],"placement":{"mode":"cluster"}}),
        )?;
        let workload = store.deploy_workload(RequestId::new(), spec)?.id;
        let route = Route {
            version: crate::publication::ROUTE_SET_VERSION,
            generation: 1,
            targets: Vec::new(),
        };
        crate::supervisor::private_directory(
            &root.path().join("publishers").join(workload.to_string()),
        )?;
        route.write(
            &root
                .path()
                .join("publishers")
                .join(workload.to_string())
                .join("route.json"),
        )?;
        Ok(Self {
            root,
            identity,
            store,
            peer: certificate.member.certificate_sha256,
            node,
            epoch,
            workload,
            route,
            ports: vec!["127.0.0.1:9000:8080".parse()?],
        })
    }
    fn poll(&self) -> Poll {
        Poll {
            version: VERSION,
            agent: AgentTag {
                id: AgentId::new(),
                generation: NonZeroU64::MIN,
            },
            sequence: NonZeroU64::MIN,
            last_controller_epoch: 0,
            service: self.workload.to_string(),
            ports: self.ports.clone(),
            observation: Observation::Pending,
        }
    }
    fn send(&mut self, poll: &Poll) -> io::Result<Snapshot> {
        let mut registry = Registry::open(&self.root.path().join("cluster"), &self.identity)?;
        let bytes = execute(
            self.root.path(),
            &self.store,
            &mut registry,
            &self.peer,
            self.epoch,
            &serde_json::to_vec(poll)?,
            false,
        )?;
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }
    fn publication(&self) -> io::Result<Publication> {
        let mut publication = Publication {
            sampled_at: None,
            http: None,
            route_set_version: Some(crate::publication::ROUTE_SET_VERSION),
            generation: Some(self.route.generation),
            targets: self.route.targets.clone(),
            route_fencing_version: Some(crate::publication::FENCING_VERSION),
            bound: true,
            process: None,
            connections: BTreeMap::new(),
            error: None,
        };
        merge(self.root.path(), self.workload, &mut publication)?;
        Ok(publication)
    }
    fn close(&mut self, poll: &Poll) -> io::Result<()> {
        let mut registry = Registry::open(&self.root.path().join("cluster"), &self.identity)?;
        close(
            &mut registry,
            &self.peer,
            &serde_json::to_vec(&Close {
                version: VERSION,
                agent: poll.agent,
                workload: Some(self.workload),
            })?,
        )?;
        Ok(())
    }
}

#[test]
fn proxy_ownership_fences_route_changes_and_retains_captured_connection_counts() -> Result {
    let mut fixture = Fixture::new()?;
    let mut poll = fixture.poll();
    fixture.send(&poll)?;
    assert!(!fixture.publication()?.bound);
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    poll.last_controller_epoch = fixture.epoch.get();
    let old = AttemptId::new();
    poll.observation = Observation::Serving {
        epoch: fixture.epoch,
        route: fixture.route.clone(),
        connections: BTreeMap::from([(old, 3)]),
    };
    fixture.send(&poll)?;
    assert_eq!(fixture.publication()?.connections.get(&old), Some(&3));
    assert!(fixture.publication()?.bound);
    fixture.send(&poll)?;
    let mut conflicting: Poll = serde_json::from_slice(&serde_json::to_vec(&poll)?)?;
    conflicting.observation = Observation::Pending;
    assert!(fixture.send(&conflicting).is_err());
    assert_eq!(fixture.publication()?.connections.get(&old), Some(&3));
    fixture.route.generation = 2;
    fixture.route.write(
        &fixture
            .root
            .path()
            .join("publishers")
            .join(fixture.workload.to_string())
            .join("route.json"),
    )?;
    assert!(!fixture.publication()?.bound);
    poll.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    poll.observation = Observation::Serving {
        epoch: fixture.epoch,
        route: fixture.route.clone(),
        connections: BTreeMap::from([(old, 1)]),
    };
    fixture.send(&poll)?;
    assert!(fixture.publication()?.bound);
    assert_eq!(fixture.publication()?.connections.get(&old), Some(&1));
    Ok(())
}

#[test]
fn proxy_and_controller_incarnations_reject_stale_messages_without_releasing_ownership() -> Result {
    let mut fixture = Fixture::new()?;
    let mut first = fixture.poll();
    fixture.send(&first)?;
    let mut next: Poll = serde_json::from_slice(&serde_json::to_vec(&first)?)?;
    next.agent = AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(2).ok_or("generation")?,
    };
    fixture.send(&next)?;
    assert!(fixture.send(&first).is_err());
    assert!(fixture.close(&first).is_err());
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    let old_epoch = fixture.epoch;
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    fixture.epoch = registry.next_controller_epoch()?;
    drop(registry);
    first = next;
    first.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    first.last_controller_epoch = old_epoch.get();
    first.observation = Observation::Serving {
        epoch: old_epoch,
        route: fixture.route.clone(),
        connections: BTreeMap::new(),
    };
    fixture.send(&first)?;
    assert!(!fixture.publication()?.bound);
    first.sequence = NonZeroU64::new(3).ok_or("sequence")?;
    first.last_controller_epoch = fixture.epoch.get();
    first.observation = Observation::Serving {
        epoch: fixture.epoch,
        route: fixture.route.clone(),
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
fn revocation_denies_new_routes_but_preserves_idempotent_listener_release_proof() -> Result {
    let mut fixture = Fixture::new()?;
    let poll = fixture.poll();
    fixture.send(&poll)?;
    fixture
        .store
        .remove_workload(&fixture.workload.to_string(), RequestId::new())?;
    assert!(!crate::publication::stopped(
        fixture.root.path(),
        fixture.workload
    )?);
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    registry.revoke(fixture.node)?;
    drop(registry);
    assert_eq!(
        fixture
            .send(&poll)
            .err()
            .ok_or("revoked routes accepted")?
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    fixture.close(&poll)?;
    fixture.close(&poll)?;
    let mut never_started = fixture.poll();
    never_started.agent.generation = NonZeroU64::new(2).ok_or("generation")?;
    fixture.close(&never_started)?;
    assert!(crate::publication::stopped(
        fixture.root.path(),
        fixture.workload
    )?);
    Ok(())
}

#[test]
fn proxy_bindings_and_guest_ports_cannot_change_an_accepted_assignment() -> Result {
    let mut fixture = Fixture::new()?;
    let mut poll = fixture.poll();
    poll.ports = vec!["127.0.0.1:9000:8081".parse()?];
    assert_eq!(
        fixture
            .send(&poll)
            .err()
            .ok_or("undeclared port accepted")?
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    poll.ports = vec!["127.0.0.1:9000:8080".parse()?];
    fixture.send(&poll)?;
    poll.agent = AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(2).ok_or("generation")?,
    };
    poll.ports = vec!["127.0.0.1:9001:8080".parse()?];
    assert!(fixture.send(&poll).is_err());
    let registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    assert_eq!(
        load(&registry.connection, fixture.node)?
            .ok_or("ownership lost")?
            .ports[0]
            .host_port
            .get(),
        9000
    );
    Ok(())
}

#[test]
fn a_lost_initial_reply_can_release_only_the_same_nodes_accepted_actor() -> Result {
    let mut fixture = Fixture::new()?;
    let poll = fixture.poll();
    // The server commits ownership; the client never publishes the returned workload ID.
    let _ = fixture.send(&poll)?;
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    let mut request = Close {
        version: VERSION,
        agent: AgentTag {
            id: AgentId::new(),
            generation: poll.agent.generation,
        },
        workload: None,
    };
    assert!(close(&mut registry, &fixture.peer, &serde_json::to_vec(&request)?).is_err());
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    request.agent = poll.agent;
    close(&mut registry, &fixture.peer, &serde_json::to_vec(&request)?)?;
    close(&mut registry, &fixture.peer, &serde_json::to_vec(&request)?)?;
    assert!(stopped(fixture.root.path(), fixture.workload)?);
    Ok(())
}

#[test]
fn a_newer_stopped_actor_can_release_older_ownership_but_cannot_reopen_its_close_receipt() -> Result
{
    let mut fixture = Fixture::new()?;
    let first = fixture.poll();
    fixture.send(&first)?;
    let mut restarted = fixture.poll();
    restarted.agent.generation = NonZeroU64::new(2).ok_or("generation")?;
    // Startup can publish a new local actor and crash before its first upstream request.
    fixture.close(&restarted)?;
    assert!(stopped(fixture.root.path(), fixture.workload)?);
    assert!(fixture.send(&restarted).is_err());
    fixture.close(&first)?;
    restarted.agent = AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(3).ok_or("generation")?,
    };
    fixture.send(&restarted)?;
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    assert!(fixture.close(&first).is_err());
    Ok(())
}

fn fencing_request(snapshot: &fencing::Ownership) -> fencing::FenceRequest {
    fencing::FenceRequest {
        expected_sha256: snapshot.sha256.clone(),
        evidence: "hypervisor power-off receipt test-42; all proxy relays stopped".into(),
    }
}

#[test]
fn external_fencing_releases_only_the_inspected_actor_and_persists_exact_replay() -> Result {
    let mut fixture = Fixture::new()?;
    let identity: Identity = private_read(&fixture.root.path().join("cluster/identity.json"))?;
    let mut poll = fixture.poll();
    fixture.send(&poll)?;
    let directory = fixture.root.path().join("cluster");
    let mut registry = Registry::open(&directory, &identity)?;
    let old = fencing::inspect(&mut registry, fixture.node)?;
    poll.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    fixture.send(&poll)?;
    assert_eq!(
        fencing::fence(&mut registry, fixture.node, fencing_request(&old))
            .err()
            .ok_or("stale fence accepted")?
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    let current = fencing::inspect(&mut registry, fixture.node)?;
    assert!(!current.closed && !current.revoked && current.fence.is_none());
    let receipt = fencing::fence(&mut registry, fixture.node, fencing_request(&current))?;
    assert_eq!(receipt.agent, poll.agent);
    assert_eq!(receipt.workload, fixture.workload);
    assert_eq!(receipt.node, fixture.node);
    assert!(stopped(fixture.root.path(), fixture.workload)?);
    assert!(fixture.publication()?.bound);
    assert!(fixture.send(&poll).is_err());
    poll.agent = AgentTag {
        id: AgentId::new(),
        generation: NonZeroU64::new(2).ok_or("generation")?,
    };
    poll.sequence = NonZeroU64::MIN;
    assert!(fixture.send(&poll).is_err());
    drop(registry);
    let mut registry = Registry::open(&directory, &identity)?;
    registry.next_controller_epoch()?;
    assert_eq!(
        fencing::fence(&mut registry, fixture.node, fencing_request(&current))?,
        receipt
    );
    let after = fencing::inspect(&mut registry, fixture.node)?;
    assert!(after.closed && after.revoked);
    assert_eq!(after.fence, Some(receipt));
    let mut different = fencing_request(&current);
    different.evidence.push_str(" changed");
    assert_eq!(
        fencing::fence(&mut registry, fixture.node, different)
            .err()
            .ok_or("changed retry accepted")?
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    Ok(())
}

#[test]
fn external_fencing_validation_and_failed_receipt_commit_leave_authority_and_ownership_unchanged()
-> Result {
    let mut fixture = Fixture::new()?;
    let identity: Identity = private_read(&fixture.root.path().join("cluster/identity.json"))?;
    let poll = fixture.poll();
    fixture.send(&poll)?;
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &identity)?;
    let before = fencing::inspect(&mut registry, fixture.node)?;
    for (sha, evidence) in [
        ("x".repeat(64), "power-off".to_owned()),
        (before.sha256.to_uppercase(), "power-off".into()),
        (before.sha256.clone(), "   ".into()),
        (before.sha256.clone(), "bad\nevidence".into()),
        (before.sha256.clone(), "x".repeat(1025)),
    ] {
        assert!(
            fencing::fence(
                &mut registry,
                fixture.node,
                fencing::FenceRequest {
                    expected_sha256: sha,
                    evidence
                }
            )
            .is_err()
        );
    }
    assert!(fencing::inspect(&mut registry, NodeId::new()).is_err());
    assert!(fencing::fence(&mut registry, NodeId::new(), fencing_request(&before)).is_err());
    registry.connection.execute_batch("CREATE TRIGGER fail_fence BEFORE INSERT ON proxy_fences BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END;")?;
    assert!(fencing::fence(&mut registry, fixture.node, fencing_request(&before)).is_err());
    let after = fencing::inspect(&mut registry, fixture.node)?;
    assert_eq!(after.sha256, before.sha256);
    assert!(!after.closed && !after.revoked && after.fence.is_none());
    fixture.send(&poll)?;
    registry
        .connection
        .execute_batch("DROP TRIGGER fail_fence;")?;
    registry.revoke(fixture.node)?;
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    fencing::fence(&mut registry, fixture.node, fencing_request(&before))?;
    assert!(stopped(fixture.root.path(), fixture.workload)?);
    Ok(())
}

#[test]
fn external_fencing_never_releases_workers_unassigned_proxies_or_already_closed_actors() -> Result {
    let mut fixture = Fixture::new()?;
    let identity: Identity = private_read(&fixture.root.path().join("cluster/identity.json"))?;
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &identity)?;
    assert!(fencing::inspect(&mut registry, fixture.node).is_err());
    let poll = fixture.poll();
    fixture.send(&poll)?;
    let snapshot = fencing::inspect(&mut registry, fixture.node)?;
    registry.connection.execute(
        "UPDATE nodes SET role='worker' WHERE id=?1",
        [fixture.node.to_string()],
    )?;
    assert!(fencing::inspect(&mut registry, fixture.node).is_err());
    assert!(fencing::fence(&mut registry, fixture.node, fencing_request(&snapshot)).is_err());
    registry.connection.execute(
        "UPDATE nodes SET role='proxy' WHERE id=?1",
        [fixture.node.to_string()],
    )?;
    fixture.close(&poll)?;
    let snapshot = fencing::inspect(&mut registry, fixture.node)?;
    assert!(fencing::fence(&mut registry, fixture.node, fencing_request(&snapshot)).is_err());
    assert!(!fencing::inspect(&mut registry, fixture.node)?.revoked);
    Ok(())
}

#[test]
fn registry_five_migration_retains_proxy_routes_and_adds_empty_fencing_history_atomically() -> Result
{
    let mut fixture = Fixture::new()?;
    let identity: Identity = private_read(&fixture.root.path().join("cluster/identity.json"))?;
    let poll = fixture.poll();
    fixture.send(&poll)?;
    let directory = fixture.root.path().join("cluster");
    let mut registry = Registry::open(&directory, &identity)?;
    let before = fencing::inspect(&mut registry, fixture.node)?;
    registry.connection.execute_batch(
        "DROP TABLE peer_binding_receipts;DROP TABLE retired_peer_keys;DROP TABLE peer_bindings;DROP TABLE proxy_relays; DROP TABLE proxy_fences; PRAGMA user_version=5;",
    )?;
    drop(registry);
    let mut registry = Registry::open(&directory, &identity)?;
    assert_eq!(
        registry
            .connection
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
        cluster::REGISTRY_SCHEMA_VERSION
    );
    let after = fencing::inspect(&mut registry, fixture.node)?;
    assert_eq!(before.sha256, after.sha256);
    assert!(!after.closed && !after.revoked && after.fence.is_none());
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    fixture.send(&poll)?;
    Ok(())
}

#[test]
fn concurrent_registry_openers_recheck_schema_after_acquiring_the_migration_lock() -> Result {
    let mut fixture = Fixture::new()?;
    let poll = fixture.poll();
    fixture.send(&poll)?;
    let directory = fixture.root.path().join("cluster");
    let mut registry = Registry::open(&directory, &fixture.identity)?;
    let before = fencing::inspect(&mut registry, fixture.node)?;
    registry.connection.execute_batch(
        "DROP TABLE peer_binding_receipts;DROP TABLE retired_peer_keys;DROP TABLE peer_bindings;DROP TABLE proxy_relays; DROP TABLE proxy_fences; PRAGMA user_version=5;",
    )?;
    drop(registry);
    let gate = Arc::new(std::sync::Barrier::new(9));
    let mut threads = Vec::new();
    for _ in 0..8 {
        let directory = directory.clone();
        let gate = Arc::clone(&gate);
        threads.push(std::thread::spawn(move || -> io::Result<()> {
            let identity: Identity = private_read(&directory.join("identity.json"))?;
            gate.wait();
            let registry = Registry::open(&directory, &identity)?;
            let version: u32 = registry
                .connection
                .pragma_query_value(None, "user_version", |r| r.get(0))
                .map_err(io::Error::other)?;
            if version != cluster::REGISTRY_SCHEMA_VERSION {
                return Err(io::Error::other("concurrent migration did not complete"));
            }
            Ok(())
        }));
    }
    gate.wait();
    for thread in threads {
        thread.join().map_err(|_| "migration opener panicked")??;
    }
    let mut registry = Registry::open(&directory, &fixture.identity)?;
    assert_eq!(
        fencing::inspect(&mut registry, fixture.node)?.sha256,
        before.sha256
    );
    assert!(!stopped(fixture.root.path(), fixture.workload)?);
    Ok(())
}

#[test]
fn failure_in_the_last_registry_migration_rolls_back_all_earlier_schema_steps() -> Result {
    let fixture = Fixture::new()?;
    let directory = fixture.root.path().join("cluster");
    let registry = Registry::open(&directory, &fixture.identity)?;
    registry.connection.execute_batch("DROP TABLE peer_binding_receipts;DROP TABLE retired_peer_keys;DROP TABLE peer_bindings;DROP TABLE proxy_relays; DROP TABLE proxy_fences; DROP TABLE proxy_routes; DROP TABLE credential_recoveries; DROP TABLE worker_sessions; DROP TABLE controller_epoch; CREATE TABLE proxy_relays(unrecognized TEXT); PRAGMA user_version=1;")?;
    assert!(Registry::open(&directory, &fixture.identity).is_err());
    assert_eq!(
        registry
            .connection
            .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))?,
        1
    );
    for name in [
        "proxy_fences",
        "proxy_routes",
        "credential_recoveries",
        "worker_sessions",
        "controller_epoch",
    ] {
        assert_eq!(
            registry.connection.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name=?1",
                [name],
                |r| r.get::<_, u32>(0)
            )?,
            0
        );
    }
    Ok(())
}

#[test]
fn a_proxy_identity_cannot_change_between_service_and_attachment_relay_assignments() -> Result {
    let mut fixture = Fixture::new()?;
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    let relay = cluster::proxy::relay::Poll {
        version: cluster::proxy::relay::VERSION,
        workers: BTreeMap::new(),
        agent: fixture.poll().agent,
        sequence: NonZeroU64::MIN,
        last_controller_epoch: 0,
        destination: crate::node::Destination::Tcp {
            endpoint: "127.0.0.1:45555".parse()?,
        },
    };
    cluster::proxy::relay::execute(
        &mut registry,
        &fixture.peer,
        fixture.epoch,
        &serde_json::to_vec(&relay)?,
    )?;
    drop(registry);
    assert!(fixture.send(&fixture.poll()).is_err());
    let mut fixture = Fixture::new()?;
    fixture.send(&fixture.poll())?;
    let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
    assert!(
        cluster::proxy::relay::execute(
            &mut registry,
            &fixture.peer,
            fixture.epoch,
            &serde_json::to_vec(&relay)?
        )
        .is_err()
    );
    Ok(())
}
