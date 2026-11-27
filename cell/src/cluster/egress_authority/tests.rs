use std::{mem, path::Path};

use cell_model::{
    AgentId, AgentTag, Category, EgressPolicy, Instance, NodeId, ObservedState, OperationKind,
    RequestId, cluster::Role, time::UnixMillis,
};

use super::*;
use crate::{
    cluster::{self, Enrollment, PeerDigest, dispatch::Worker, pki, registry::Registry, sessions},
    egress::access,
    error,
    execution::{self, Command},
    host,
    host::StateLayout,
    store::NewInstance,
    testing::{Result, valid_name},
    versions,
};

struct Fixture {
    root: tempfile::TempDir,
    identity: cluster::Identity,
    peer: PeerDigest,
    epoch: NonZeroU64,
    session: WorkerSession,
    store: ControllerStore,
    instance: Instance,
    command: Command,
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
        let node = NodeId::new();
        let mut registry = Registry::open(root.path(), identity.clone())?;
        let now = cluster::now()?;
        let token = registry.token(Role::Worker, 900, now)?;
        let certificate = registry.enroll(
            &Enrollment {
                cluster: identity.info.id,
                node,
                role: Role::Worker,
                token: token.token,
                csr: pki::csr(&rcgen::KeyPair::generate()?)?,
            },
            now,
        )?;
        let peer = certificate.member.certificate_sha256;
        let epoch = registry.next_controller_epoch()?;
        let boot_id = host::boot_id()?;
        let session = registry
            .connect(
                &peer,
                &sessions::Connect {
                    protocol: versions::CLUSTER_PROTOCOL,
                    agent: AgentTag {
                        id: AgentId::new(),
                        generation: NonZeroU64::MIN,
                    },
                    boot_id: boot_id.clone(),
                    last_controller_epoch: 0,
                },
                epoch,
                now,
            )?
            .session;
        registry.heartbeat(
            &peer,
            &sessions::Heartbeat {
                protocol: versions::CLUSTER_PROTOCOL,
                session,
                sequence: NonZeroU64::MIN,
                report: serde_json::from_value(serde_json::json!({
                    "id":node, "boot_id":boot_id, "architecture":"x86_64",
                    "operating_system":"linux", "runtimes":["firecracker"],
                    "diagnostic_unjailed":true,
                    "capabilities":["execution", "restricted_egress"],
                    "capacity": {
                        "logical_cpus":2, "memory_total_mib":2048,
                        "memory_available_mib":1024, "storage_total_bytes":4096,
                        "storage_available_bytes":2048
                    }
                }))?,
            },
            epoch,
            now,
            host::boot_time()?.ms,
        )?;
        drop(registry);
        let mut store = ControllerStore::open(&root.path().controller_db())?;
        let policy = store.put_egress(
            RequestId::new(),
            "agent",
            None,
            access::Definition::Policy(access::Policy {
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
            }),
        )?;
        let spec = serde_json::from_value(serde_json::json!({
            "name":"agent", "image":"fixture", "argv":["/bin/true"], "environment":{},
            "resources":cell_model::Resources::default(),
            "egress":EgressPolicy::Restricted(policy.reference)
        }))?;
        let instance = store
            .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
            .instance;
        let command = store.worker_command(node, None)?.ok_or("missing command")?;
        Ok(Self {
            root,
            identity,
            peer,
            epoch,
            session,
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
        let mut registry = Registry::open(self.root.path(), self.identity.clone())?;
        let worker = Worker {
            root: self.root.path(),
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
        let (_, nodes) = cluster::worker_inventory(self.root.path())?.ok_or("missing inventory")?;
        let mut report = nodes
            .into_iter()
            .find(|node| node.id == self.session.node)
            .and_then(|node| node.report)
            .ok_or("missing report")?;
        let node = NodeId::new();
        report.id = node;
        let mut registry = Registry::open(self.root.path(), self.identity.clone())?;
        let now = cluster::now()?;
        let token = registry.token(Role::Worker, 900, now)?;
        let certificate = registry.enroll(
            &Enrollment {
                cluster: self.identity.info.id,
                node,
                role: Role::Worker,
                token: token.token,
                csr: pki::csr(&rcgen::KeyPair::generate()?)?,
            },
            now,
        )?;
        self.peer = certificate.member.certificate_sha256;
        self.session = registry
            .connect(
                &self.peer,
                &sessions::Connect {
                    protocol: versions::CLUSTER_PROTOCOL,
                    agent: AgentTag {
                        id: AgentId::new(),
                        generation: NonZeroU64::MIN,
                    },
                    boot_id: host::boot_id()?,
                    last_controller_epoch: 0,
                },
                self.epoch,
                now,
            )?
            .session;
        registry.heartbeat(
            &self.peer,
            &sessions::Heartbeat {
                protocol: versions::CLUSTER_PROTOCOL,
                session: self.session,
                sequence: NonZeroU64::MIN,
                report,
            },
            self.epoch,
            now,
            host::boot_time()?.ms,
        )?;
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
    let boot = host::boot_id()?;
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
    // Reopen from disk; the previous owner must close the state first.
    let path = fixture.root.path().controller_db();
    drop(mem::replace(
        &mut fixture.store,
        ControllerStore::open(Path::new(":memory:"))?,
    ));
    fixture.store = ControllerStore::open(&path)?;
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
    assert_eq!(handle.scope.cluster, Some(fixture.identity.info.id));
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
        cluster: Some(fixture.identity.info.id),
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
                host_boot_id: host::boot_id()?,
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
            host_boot_id: host::boot_id()?,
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
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    registry.connect(
        &fixture.peer,
        &sessions::Connect {
            protocol: versions::CLUSTER_PROTOCOL,
            agent: AgentTag {
                id: AgentId::new(),
                generation: NonZeroU64::new(2).ok_or("zero generation")?,
            },
            boot_id: host::boot_id()?,
            last_controller_epoch: fixture.epoch.get(),
        },
        fixture.epoch,
        cluster::now()?,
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
    let (_, nodes) = cluster::worker_inventory(fixture.root.path())?.ok_or("missing inventory")?;
    let report = nodes
        .into_iter()
        .find(|node| node.id == fixture.session.node)
        .and_then(|node| node.report)
        .ok_or("missing report")?;
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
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
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    fixture.session = registry
        .connect(
            &fixture.peer,
            &sessions::Connect {
                protocol: versions::CLUSTER_PROTOCOL,
                agent: fixture.session.agent,
                boot_id: host::boot_id()?,
                last_controller_epoch: previous.get(),
            },
            epoch,
            cluster::now()?,
        )?
        .session;
    drop(registry);
    let not_reported = fixture
        .request(fixture.launch())
        .err()
        .ok_or("session without heartbeat admitted")?;
    assert_eq!(not_reported.category(), Category::Busy);
    let mut registry = Registry::open(fixture.root.path(), fixture.identity.clone())?;
    registry.heartbeat(
        &fixture.peer,
        &sessions::Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session: fixture.session,
            sequence: NonZeroU64::MIN,
            report,
        },
        epoch,
        cluster::now()?,
        host::boot_time()?.ms,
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
    use cell_model::Category;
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
