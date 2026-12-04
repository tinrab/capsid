use capsid_egress::access;
use capsid_identity::PeerDigest;
use capsid_model::{
    AgentId, AgentTag, Category, EgressPolicy, Instance, InstanceSpec, NodeId, ObservedState,
    OperationKind, RequestId, Valid,
    cluster::WorkerSession,
    execution::{self, Command},
    time::UnixMillis,
    versions,
};
use capsid_placement::node::{Capability, Capacity};
use capsid_store::{
    NewInstance,
    testing::{spec, valid_name},
};

use super::*;
use crate::testing::Cluster;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

use capsid_cluster_protocol::sessions;
use capsid_cluster_registry::Worker;
use capsid_error as error;
use capsid_store::testing::reporting;

struct Fixture {
    cluster: Cluster,
    peer: PeerDigest,
    epoch: NonZeroU64,
    session: WorkerSession,
    store: ControllerStore,
    instance: Instance,
    command: Command,
}

impl Fixture {
    fn create() -> Result<Self> {
        let cluster = Cluster::create()?;
        let mut report = reporting(&[Capability::Execution, Capability::RestrictedEgress]);
        report.boot_id = capsid_host::boot_id()?;
        report.capacity = Capacity {
            logical_cpus: 2,
            memory_total_mib: 2048,
            memory_available_mib: 1024,
            storage_total_bytes: 4096,
            storage_available_bytes: 2048,
            gpus: Default::default(),
        };
        let worker = cluster.connected_worker(report)?;
        let node = worker.member.node;
        let mut store = cluster.store()?;
        let policy = store.put_egress(
            RequestId::new(),
            "agent",
            None,
            Valid::create(access::Definition::Policy(access::Policy {
                permissions: vec![access::Permission {
                    destination: access::Destination::authority("example.com:443", None)?,
                    operation: access::Operation::Connect,
                }],
                brokers: Default::default(),
                limits: access::Limits {
                    concurrent: 2,
                    requests: 10,
                    bytes: 1024,
                    lifetime_seconds: 60,
                    idle_seconds: 10,
                },
            }))?,
        )?;
        let spec = InstanceSpec {
            argv: vec!["/bin/true".to_owned()],
            egress: EgressPolicy::Restricted(policy.reference),
            ..spec("agent")
        };
        let instance = store
            .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
            .instance;
        let command = store.worker_command(node, None)?.ok_or("missing command")?;
        Ok(Self {
            cluster,
            peer: worker.member.peer,
            epoch: worker.epoch,
            session: worker.session,
            store,
            instance,
            command,
        })
    }

    fn launch(&self) -> Action {
        Action::Launch {
            instance: self.instance.id,
            attempt: self.instance.attempt,
            command: self.command.sequence,
        }
    }

    fn request(&mut self, action: Action) -> error::Result<Vec<u8>> {
        let channel = if matches!(&action, Action::Credential { .. }) {
            Channel::Credential
        } else {
            Channel::Grant
        };
        let mut registry = self.cluster.registry()?;
        let worker = Worker {
            root: self.cluster.path(),
            registry: &mut registry,
            store: &mut self.store,
            peer: &self.peer,
            epoch: self.epoch,
            now: UnixMillis::now(),
        };
        execute(
            worker,
            AuthorityRequest {
                version: versions::CLUSTER_PROTOCOL,
                session: self.session,
                action,
            },
            channel,
            None,
        )?
        .encode()
    }

    fn accept(&mut self) -> Result {
        self.store.worker_command(
            self.session.node,
            Some(&execution::command_receipt(&self.command)?),
        )?;
        Ok(())
    }

    fn another_worker(&mut self) -> Result {
        let (_, nodes) =
            capsid_cluster_registry::placement::worker_inventory(&self.store, self.cluster.path())?
                .ok_or("missing inventory")?;
        let report = nodes
            .into_iter()
            .find(|node| node.id == self.session.node)
            .and_then(|node| node.report)
            .ok_or("missing report")?;
        let worker = self.cluster.connect_worker(self.epoch, report)?;
        self.peer = worker.member.peer;
        self.session = worker.session;
        Ok(())
    }
}

#[test]
fn test_original_owner_cleanup_survives_replacement_on_another_node_without_restoring_authority()
-> Result {
    let mut fixture = Fixture::create()?;
    fixture.accept()?;
    let owner_peer = fixture.peer.clone();
    let owner_session = fixture.session;
    let launch = fixture.launch();
    let original = fixture.instance.clone();
    let handle: Handle = serde_json::from_slice(&fixture.request(launch)?)?;
    let operation = RequestId::new();
    let target = grants::Target::Proxy {
        destination: access::Destination::authority("example.com:443", None)?,
        operation: access::Operation::Connect,
    };
    for action in [
        grants::Action::Reserve {
            id: operation,
            target: target.clone(),
        },
        grants::Action::Credit {
            id: operation,
            through_bytes: 17,
        },
        grants::Action::Dispatch { id: operation },
    ] {
        fixture.request(Action::Account {
            request: grants::Request {
                handle: handle.clone(),
                action,
            },
        })?;
    }
    fixture.store.observe_instance(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    fixture
        .store
        .request_operation(original.id, RequestId::new(), OperationKind::Remove)?;
    fixture.another_worker()?;
    let mut spec = original.spec.clone();
    spec.name = valid_name("replacement");
    fixture.instance = fixture
        .store
        .create_instance(NewInstance::new(RequestId::new(), spec).on(fixture.session.node))?
        .instance;
    fixture.command = fixture
        .store
        .worker_command(fixture.session.node, None)?
        .ok_or("missing replacement command")?;
    fixture.accept()?;
    let replacement: Handle = serde_json::from_slice(&fixture.request(fixture.launch())?)?;
    let replacement_before = fixture.store.find_egress_grant(replacement.grant)?;
    let boot = capsid_host::boot_id()?;
    let terminated = |owner| Action::Terminated {
        owner,
        proof: Termination {
            instance: original.id,
            attempt: original.attempt,
            host_boot_id: boot.clone(),
            supervisor: None,
            cleanup: CleanupState::TerminationConfirmed,
        },
    };
    let mut forged = handle.scope.clone();
    forged.node = fixture.session.node;
    assert!(fixture.request(terminated(forged)).is_err());
    assert_eq!(
        fixture.store.find_egress_grant(handle.grant)?.usage.active,
        1
    );
    fixture.peer = owner_peer;
    fixture.session = owner_session;
    // Reopen the store over the running authority.
    fixture.store = fixture.cluster.store()?;
    for _ in 0..2 {
        fixture.request(terminated(handle.scope.clone()))?;
    }
    let old = fixture.store.find_egress_grant(handle.grant)?;
    assert_eq!(
        old.usage,
        grants::Usage {
            requests: 1,
            bytes: 17,
            active: 0
        }
    );
    assert!(matches!(old.state, grants::State::Revoked { .. }));
    assert_eq!(
        fixture.store.find_egress_grant(replacement.grant)?,
        replacement_before
    );
    for action in [
        grants::Action::Check,
        grants::Action::Reserve {
            id: RequestId::new(),
            target: target.clone(),
        },
        grants::Action::Renew {
            request_id: RequestId::new(),
        },
    ] {
        assert!(
            fixture
                .request(Action::Account {
                    request: grants::Request {
                        handle: handle.clone(),
                        action
                    }
                })
                .is_err()
        );
    }
    let cleanup: grants::Response = serde_json::from_slice(&fixture.request(Action::Account {
        request: grants::Request {
            handle,
            action: grants::Action::Cancel {
                id: operation,
                target,
            },
        },
    })?)?;
    assert!(matches!(cleanup.reply, grants::Reply::Reservation(value)
        if value.id == operation && value.state == grants::OperationState::Closed { outcome: grants::Outcome::Uncertain }));
    assert!(
        fixture
            .request(Action::Launch {
                instance: original.id,
                attempt: original.attempt,
                command: NonZeroU64::MIN
            })
            .is_err()
    );
    Ok(())
}

#[test]
fn test_launch_requires_accepted_command_and_recovers_one_grant() -> Result {
    let mut fixture = Fixture::create()?;
    assert!(fixture.request(fixture.launch()).is_err());
    fixture.accept()?;
    let handle: Handle = serde_json::from_slice(&fixture.request(fixture.launch())?)?;
    let replay: Handle = serde_json::from_slice(&fixture.request(fixture.launch())?)?;
    assert_eq!(handle.grant, replay.grant);
    assert_eq!(handle.scope.cluster, Some(fixture.cluster.identity.info.id));
    assert_eq!(handle.scope.node, fixture.session.node);
    let mut foreign = handle.clone();
    foreign.scope.node = NodeId::new();
    assert!(
        fixture
            .request(Action::Account {
                request: grants::Request {
                    handle: foreign,
                    action: grants::Action::Check
                }
            })
            .is_err()
    );
    let mut foreign = handle.clone();
    foreign.scope.cluster = None;
    assert!(
        fixture
            .request(Action::Account {
                request: grants::Request {
                    handle: foreign,
                    action: grants::Action::Check
                }
            })
            .is_err()
    );
    fixture.request(Action::Account {
        request: grants::Request {
            handle,
            action: grants::Action::Check,
        },
    })?;
    // An unrelated authenticated transport identity cannot claim this session.
    fixture.peer = PeerDigest::of(b"foreign-certificate");
    assert!(fixture.request(fixture.launch()).is_err());
    Ok(())
}

#[test]
fn test_confirmed_termination_fences_a_delayed_launch_even_without_a_grant() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.accept()?;
    let owner = Scope {
        cluster: Some(fixture.cluster.identity.info.id),
        node: fixture.session.node,
        instance: fixture.instance.id,
        attempt: fixture.instance.attempt,
    };
    for _ in 0..2 {
        fixture.request(Action::Terminated {
            owner: owner.clone(),
            proof: Termination {
                instance: owner.instance,
                attempt: owner.attempt,
                host_boot_id: capsid_host::boot_id()?,
                supervisor: None,
                cleanup: CleanupState::TerminationConfirmed,
            },
        })?;
    }
    assert!(fixture.request(fixture.launch()).is_err());
    assert!(
        fixture
            .store
            .get_attempt_egress_grant(owner.attempt)?
            .is_none()
    );
    Ok(())
}

#[test]
fn test_termination_fences_a_committed_grant_without_replacing_or_restoring_it() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.accept()?;
    let handle: Handle = serde_json::from_slice(&fixture.request(fixture.launch())?)?;
    fixture.request(Action::Terminated {
        owner: handle.scope.clone(),
        proof: Termination {
            instance: handle.scope.instance,
            attempt: handle.scope.attempt,
            host_boot_id: capsid_host::boot_id()?,
            supervisor: None,
            cleanup: CleanupState::TerminationConfirmed,
        },
    })?;
    assert!(fixture.request(fixture.launch()).is_err());
    let retained = fixture
        .store
        .get_attempt_egress_grant(handle.scope.attempt)?
        .ok_or("grant forgotten")?;
    assert_eq!(retained.id, handle.grant);
    assert!(matches!(retained.state, grants::State::Revoked { .. }));
    assert_eq!(retained.usage.active, 0);
    Ok(())
}

#[test]
fn test_replaced_worker_session_cannot_issue_a_grant() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.accept()?;
    let mut registry = fixture.cluster.registry()?;
    registry.connect(
        &fixture.peer,
        &sessions::Connect {
            protocol: versions::CLUSTER_PROTOCOL,
            agent: AgentTag {
                id: AgentId::new(),
                generation: NonZeroU64::new(2).ok_or("zero generation")?,
            },
            boot_id: capsid_host::boot_id()?,
            last_controller_epoch: fixture.epoch.get(),
        },
        fixture.epoch,
        UnixMillis::now(),
    )?;
    drop(registry);
    let stale = fixture
        .request(fixture.launch())
        .err()
        .ok_or("stale session admitted")?;
    assert_eq!(stale.category(), Category::Busy);
    assert!(
        fixture
            .store
            .get_attempt_egress_grant(fixture.instance.attempt)?
            .is_none()
    );
    Ok(())
}

#[test]
fn test_controller_restart_keeps_preparation_pending_until_a_fresh_session_heartbeat() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.accept()?;
    let previous = fixture.epoch;
    let (_, nodes) = capsid_cluster_registry::placement::worker_inventory(
        &fixture.store,
        fixture.cluster.path(),
    )?
    .ok_or("missing inventory")?;
    let report = nodes
        .into_iter()
        .find(|node| node.id == fixture.session.node)
        .and_then(|node| node.report)
        .ok_or("missing report")?;
    let mut registry = fixture.cluster.registry()?;
    let epoch = registry.next_controller_epoch()?;
    drop(registry);
    let stale_controller = fixture
        .request(fixture.launch())
        .err()
        .ok_or("old controller admitted")?;
    assert_eq!(stale_controller.category(), Category::Busy);
    fixture.epoch = epoch;
    let stale_session = fixture
        .request(fixture.launch())
        .err()
        .ok_or("old session admitted")?;
    assert_eq!(stale_session.category(), Category::Busy);
    let mut registry = fixture.cluster.registry()?;
    fixture.session = registry
        .connect(
            &fixture.peer,
            &sessions::Connect {
                protocol: versions::CLUSTER_PROTOCOL,
                agent: fixture.session.agent,
                boot_id: capsid_host::boot_id()?,
                last_controller_epoch: previous.get(),
            },
            epoch,
            UnixMillis::now(),
        )?
        .session;
    drop(registry);
    let not_reported = fixture
        .request(fixture.launch())
        .err()
        .ok_or("session without heartbeat admitted")?;
    assert_eq!(not_reported.category(), Category::Busy);
    let mut registry = fixture.cluster.registry()?;
    registry.heartbeat(
        &fixture.peer,
        &sessions::Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session: fixture.session,
            sequence: NonZeroU64::MIN,
            report,
        },
        epoch,
        UnixMillis::now(),
        capsid_host::boot_time()?.ms,
    )?;
    drop(registry);
    let grant: Handle = serde_json::from_slice(&fixture.request(fixture.launch())?)?;
    assert_eq!(grant.scope.attempt, fixture.instance.attempt);
    fixture.session.node = NodeId::new();
    let foreign = fixture
        .request(fixture.launch())
        .err()
        .ok_or("foreign node admitted")?;
    assert_eq!(foreign.category(), Category::PermissionDenied);
    Ok(())
}

#[test]
fn test_enrolled_quota_rejection_keeps_its_category_and_does_not_consume_another_request() -> Result
{
    use capsid_model::Category;
    let mut fixture = Fixture::create()?;
    fixture.accept()?;
    let handle: Handle = serde_json::from_slice(&fixture.request(fixture.launch())?)?;
    for index in 0..3 {
        let result = fixture.request(Action::Account {
            request: grants::Request {
                handle: handle.clone(),
                action: grants::Action::Reserve {
                    id: RequestId::new(),
                    target: grants::Target::Proxy {
                        destination: access::Destination::authority("example.com:443", None)?,
                        operation: access::Operation::Connect,
                    },
                },
            },
        });
        if index < 2 {
            result?;
        } else {
            let error = result.err().ok_or("over-capacity request was admitted")?;
            assert_eq!(error.category(), Category::QuotaExceeded);
            let forwarded = Error::response(
                error.category().status(),
                b"authority denied or unavailable",
            );
            assert_eq!(forwarded.category(), Category::QuotaExceeded);
        }
    }
    let grant = fixture.store.find_egress_grant(handle.grant)?;
    assert_eq!(grant.usage.requests, 2);
    assert_eq!(grant.usage.active, 2);
    Ok(())
}
