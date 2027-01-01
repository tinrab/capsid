use capsid_core::testing::Result;
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, OperationKind, StartupStage,
    ledger::{self, Claimant, LedgerReport, ShardUse},
    private_network::ConnectRequest,
    time::UnixMillis,
    workload::Spec,
};

use crate::{
    WorkerContact,
    controller::private_network::*,
    testing::{
        self, new_instance,
        sleepers::{self, NOW},
        valid_name,
    },
};

#[test]
fn test_worker_routes_name_each_end_and_apply_destination_rules() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let source_node = NodeId::new();
    let destination_node = NodeId::new();
    let source = store
        .create_instance(
            new_instance(
                RequestId::new(),
                attached(
                    network.id,
                    "source",
                    serde_json::json!({"allow":["db:5432"]}),
                )?,
            )
            .on(source_node),
        )?
        .instance;
    let mut backends = Vec::new();
    for (name, callers) in [
        ("open", vec![]),
        ("listed", vec!["instance/source"]),
        ("closed", vec!["workload/web"]),
    ] {
        let mut attachment = serde_json::json!({"provide":["db:5432"],"callers":callers});
        if name == "listed" {
            attachment["http"] = serde_json::json!([{"service":"db:5432","path":"/v1/*"}]);
        }
        let backend = store
            .create_instance(
                new_instance(RequestId::new(), attached(network.id, name, attachment)?)
                    .on(destination_node),
            )?
            .instance;
        store.observe_instance(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
                sidecars: Vec::new(),
                changes: 0,
            },
            UnixMillis::now(),
        )?;
        backends.push(backend);
    }
    let endpoint = |instance: &Instance, node| Endpoint {
        instance: instance.id,
        attempt: instance.attempt,
        node,
    };
    let request = ConnectRequest {
        instance: source.id,
        attempt: source.attempt,
        address: network.services[0].address,
        port: 5432.try_into()?,
    };
    let routes = store.private_routes(source_node)?;
    assert_eq!(routes.serves, []);
    let call = routes.call(&request).ok_or("missing the caller's route")?;
    assert_eq!(call.service, network.services[0].id);
    // Routes list backends by instance ID.
    let mut admitted = vec![
        endpoint(&backends[0], destination_node),
        endpoint(&backends[1], destination_node),
    ];
    admitted.sort();
    assert_eq!(call.backends, admitted);

    let routes = store.private_routes(destination_node)?;
    assert_eq!(routes.calls, []);
    let caller = endpoint(&source, source_node);
    for (backend, admitted) in backends.iter().zip([true, true, false]) {
        let serve = routes
            .serve(backend.id, backend.attempt, call.service, request.port)
            .ok_or("missing a backend's route")?;
        assert_eq!(serve.callers.contains(&caller), admitted);
        // Only the port with rules names its callers.
        let named = serve.identities.get(&source.id).map(ToString::to_string);
        if backend.spec.name.as_str() == "listed" {
            assert_eq!(serve.http.len(), 1);
            assert_eq!(named.as_deref(), Some("instance/source"));
        } else {
            assert!(serve.http.is_empty() && named.is_none());
        }
    }
    assert_eq!(store.private_routes(destination_node)?, routes);
    assert_eq!(store.private_routes(NodeId::new())?, Routes::default());

    store.request_operation(
        source.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert_eq!(store.private_routes(source_node)?.calls, []);
    assert!(
        store
            .private_routes(destination_node)?
            .serves
            .iter()
            .all(|serve| serve.callers.is_empty())
    );
    Ok(())
}

// The instances that `request` may reach, by the routes of its caller's worker.
fn backends(store: &ControllerStore, request: &ConnectRequest) -> Result<Vec<InstanceId>> {
    let caller = store.find_instance(request.instance)?;
    let routes = store.private_routes(caller.worker)?;
    Ok(routes.call(request).map_or_else(Vec::new, |way| {
        way.backends
            .iter()
            .map(|backend| backend.instance)
            .collect()
    }))
}

// An instance spec named `name` with `attachment`, a private network
// attachment without its network, on `network`.
fn attached(
    network: NetworkId,
    name: &str,
    mut attachment: serde_json::Value,
) -> Result<InstanceSpec, serde_json::Error> {
    attachment["network"] = serde_json::json!(network);
    serde_json::from_value(serde_json::json!({
        "name":name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["app"],"environment":{},
        "resources":capsid_model::Resources::default(),"private_network":attachment
    }))
}

fn spec() -> Result<NetworkSpec> {
    Ok(NetworkSpec {
        name: "app".parse()?,
        services: vec!["db:5432".parse()?],
        holders: Default::default(),
        addresses: Default::default(),
        imports: Default::default(),
    })
}

#[test]
fn test_authorization_checks_the_current_caller_network_port_and_ready_target() -> Result {
    let mut store = testing::store()?;
    let mut definition = spec()?;
    definition.services.push("db:5433".parse()?);
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let binding: ServicePort = "db:5432".parse()?;
    let make = |name: &str,
                provide: Vec<_>,
                allow: Vec<_>|
     -> Result<InstanceSpec, serde_json::Error> {
        serde_json::from_value(serde_json::json!({
            "name": name, "image":format!("sha256:{}", "a".repeat(64)), "argv":["app"], "environment":{},
            "resources":capsid_model::Resources::default(),
            "private_network":{"network":network.id,"provide":provide,"allow":allow}
        }))
    };
    let caller = store
        .create_instance(new_instance(
            RequestId::new(),
            make("caller", vec![], vec![binding.clone()])?,
        ))?
        .instance;
    let mut backend_spec = make("backend", vec![binding.clone()], vec![])?;
    backend_spec.process.readiness = Some(capsid_protocol::Probe::File {
        path: "/tmp/ready".into(),
    });
    let backend = store
        .create_instance(new_instance(RequestId::new(), backend_spec))?
        .instance;
    store.observe_instance(
        caller.id,
        caller.attempt,
        ObservedState::Pending {
            stage: StartupStage::Application,
            reason: None,
        },
        UnixMillis::now(),
    )?;
    let mut connect = ConnectRequest {
        instance: caller.id,
        attempt: caller.attempt,
        address: network.services[0].address,
        port: binding.port,
    };
    assert_eq!(backends(&store, &connect)?, []);
    store.observe_instance(
        backend.id,
        backend.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: false,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    assert_eq!(backends(&store, &connect)?, []);
    store.observe_instance(
        backend.id,
        backend.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    assert_eq!(backends(&store, &connect)?, [backend.id]);
    connect.port = 5433.try_into()?;
    assert_eq!(backends(&store, &connect)?, []);
    connect.port = binding.port;
    connect.attempt = AttemptId::new();
    assert_eq!(backends(&store, &connect)?, []);
    connect.attempt = caller.attempt;
    let outsider = store
        .create_instance(new_instance(
            RequestId::new(),
            make("outsider", vec![], vec![])?,
        ))?
        .instance;
    store.observe_instance(
        outsider.id,
        outsider.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    connect.instance = outsider.id;
    connect.attempt = outsider.attempt;
    assert_eq!(backends(&store, &connect)?, []);
    connect.instance = caller.id;
    connect.attempt = caller.attempt;
    store.request_operation(
        backend.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert_eq!(backends(&store, &connect)?, []);
    let without_probe = store
        .create_instance(new_instance(
            RequestId::new(),
            make("no-probe", vec![binding], vec![])?,
        ))?
        .instance;
    store.observe_instance(
        without_probe.id,
        without_probe.attempt,
        ObservedState::Running {
            application_ready: false,
            readiness: None,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    assert_eq!(backends(&store, &connect)?, [without_probe.id]);
    Ok(())
}

#[test]
fn test_retained_attachments_block_removal() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let instance = InstanceSpec {
        private_network: Some(Attachment {
            network: network.id,
            provide: vec!["db:5432".parse()?],
            allow: vec![],
            callers: vec![],
            http: Vec::new(),
        }),
        argv: vec!["postgres".into()],
        ..testing::spec("db")
    };
    store.create_instance(new_instance(RequestId::new(), instance))?;
    assert!(store.remove_private_network("app").is_err());
    Ok(())
}

#[test]
fn test_a_network_below_reaches_a_shared_service_at_its_own_address() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let app = testing::project(&mut store, "team/app")?;
    store.set_scope(Scope::Project(team));
    let mut definition = spec()?;
    definition.name = "team".parse()?;
    definition.services.push("admin:80".parse()?);
    let source = store.create_private_network(
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let db = source
        .services
        .iter()
        .find(|service| service.name.as_str() == "db")
        .ok_or("missing db")?;
    store.share_private_service("team", &"db".parse()?, true)?;
    let backend_node = NodeId::new();
    let backend = store
        .create_instance(
            new_instance(
                RequestId::new(),
                attached(
                    source.id,
                    "database",
                    serde_json::json!({
                        "provide": ["db:5432"],
                        "callers": ["workload/web"],
                        "http": [{"service": "db:5432", "path": "/", "callers": ["instance/caller"]}],
                    }),
                )?,
            )
            .on(backend_node),
        )?
        .instance;
    store.observe_instance(
        backend.id,
        backend.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;

    store.set_scope(Scope::Project(app));
    let mut importing = spec()?;
    importing.services.clear();
    importing.imports = vec!["team/admin".parse()?];
    assert!(
        store
            .create_private_network(
                RequestId::new(),
                Valid::create(importing.clone())?,
                UnixMillis::now()
            )
            .is_err()
    );
    importing.imports = vec!["team/db".parse()?];
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(importing)?,
        UnixMillis::now(),
    )?;
    let imported = &network.services[0];
    assert_eq!(imported.name, db.name);
    assert_eq!(imported.ports, db.ports);
    assert_eq!(
        imported.source.as_ref().map(|source| source.network),
        Some(source.id)
    );
    assert!(
        store
            .share_private_service("app", &"db".parse()?, true)
            .is_err()
    );

    let caller_node = NodeId::new();
    let caller = store
        .create_instance(
            new_instance(
                RequestId::new(),
                attached(
                    network.id,
                    "caller",
                    serde_json::json!({"allow":["db:5432"]}),
                )?,
            )
            .on(caller_node),
        )?
        .instance;
    store.observe_instance(
        caller.id,
        caller.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    let providing = attached(
        network.id,
        "provider",
        serde_json::json!({"provide":["db:5432"]}),
    )?;
    assert!(
        store
            .create_instance(new_instance(RequestId::new(), providing))
            .is_err()
    );
    let request = ConnectRequest {
        instance: caller.id,
        attempt: caller.attempt,
        address: imported.address,
        port: 5432.try_into()?,
    };
    let routes = store.private_routes(caller_node)?;
    let call = routes.call(&request).ok_or("missing the caller's route")?;
    // The worker matches a call to a backend by the source's service ID.
    assert_eq!(call.service, db.id);
    assert_eq!(backends(&store, &request)?, [backend.id]);
    // The backend's callers list applies only within its own network.
    let serve = store
        .private_routes(backend_node)?
        .serve(backend.id, backend.attempt, db.id, request.port)
        .ok_or("missing the backend's route")?
        .clone();
    assert_eq!(serve.callers.len(), 1);
    // A rule that names a caller of its own project doesn't mean one of the
    // same name in a project below.
    let importer = &serve.identities[&caller.id];
    assert_eq!(importer.to_string(), "team/app/instance/caller");
    assert!(!importer.is(&serve.http[0].callers[0]));
    assert!(importer.is(&"team/app/instance/caller".parse()?));

    store.set_scope(Scope::Project(team));
    assert!(store.remove_private_network("team").is_err());
    store.share_private_service("team", &"db".parse()?, false)?;
    store.set_scope(Scope::Project(app));
    assert_eq!(backends(&store, &request)?, []);
    let inspection = store.inspect_private_network("app")?;
    let member = inspection
        .members
        .iter()
        .find(|member| member.instance == caller.id)
        .ok_or("missing the caller")?;
    assert!(matches!(
        member.connections[0].denial,
        Some(Denial::NotShared)
    ));
    Ok(())
}

#[test]
fn test_both_instances_of_a_replica_take_calls_at_their_own_addresses() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let caller = store
        .create_instance(new_instance(
            RequestId::new(),
            attached(
                network.id,
                "caller",
                serde_json::json!({"allow":["db:5432"]}),
            )?,
        ))?
        .instance;
    let service = |version: &str| -> Result<Spec> {
        Ok(serde_json::from_value(serde_json::json!({
            "name": "db", "kind": "service", "image": "mutable", "egress": "none",
            "replicas": 1, "argv": [version],
            "private_network": {"network": network.id, "provide": ["db:5432"]},
        }))?)
    };
    let (_, old) = sleepers::service(&mut store, service("old")?)?;
    let workload = store.deploy_workload(RequestId::new(), Valid::create(service("new")?)?, NOW)?;
    let new = sleepers::candidate(&mut store, &workload)?;

    let own = |instance: &Instance| instance.private_address.ok_or("no address of its own");
    let (old_address, new_address) = (own(&old)?, own(&new)?);
    let address = network.services[0].address;
    let numbered = private_network::of_first_replica(address);
    let reached = |store: &ControllerStore, address| {
        backends(
            store,
            &ConnectRequest {
                instance: caller.id,
                attempt: caller.attempt,
                address,
                port: 5432.try_into()?,
            },
        )
    };
    let listed = |store: &ControllerStore| -> Result<Vec<_>> {
        let view = store.private_service_view(caller.id, "db", &BTreeMap::new())?;
        assert_eq!(view.ready, 1);
        let replicas = view.replicas.iter();
        Ok(replicas.map(|r| (r.ordinal, r.address, r.state)).collect())
    };
    for address in [address, numbered, old_address] {
        assert_eq!(reached(&store, address)?, [old.id]);
    }

    assert_eq!(reached(&store, new_address)?, [new.id]);
    assert_eq!(
        listed(&store)?,
        [
            (Some(0), old_address, ReplicaState::Serving),
            (Some(0), new_address, ReplicaState::Starting),
        ]
    );

    let replica = &workload.replicas[0];
    store.advance_rollout(
        workload.id,
        replica.id,
        replica.rollout.as_ref().ok_or("no rollout")?,
        UpdatePhase::Switching,
        Some(new.id),
        NOW,
    )?;
    for address in [address, numbered, new_address] {
        assert_eq!(reached(&store, address)?, [new.id]);
    }

    assert_eq!(reached(&store, old_address)?, [old.id]);
    assert_eq!(
        listed(&store)?,
        [
            (Some(0), new_address, ReplicaState::Serving),
            (Some(0), old_address, ReplicaState::Stopping),
        ]
    );
    Ok(())
}

// Reports `holder` as the writer holding the claim of `ledger`'s shard 0, from
// its sequencer.
fn report_holder(
    store: &mut ControllerStore,
    ledger: LedgerId,
    holder: &Instance,
    sequence: u64,
) -> Result {
    let found = store.find_shard(ledger, 0)?;
    let sequencer = found.sequencer.ok_or("no sequencer")?;
    let report = LedgerReport {
        sequence,
        shards: vec![ShardUse {
            shard: found.id,
            generation: found.generation,
            first: 1,
            next: 2,
            epoch: sequence,
            holder: Some(Claimant {
                index: 1,
                writer: Writer::Attempt {
                    instance: holder.id,
                    attempt: holder.attempt,
                },
                data: None,
            }),
            ended: None,
            stored_bytes: 0,
            snapshots: Vec::new(),
            damaged: Vec::new(),
            appends: 0,
            append_bytes: 0,
        }],
    };
    store.report_ledgers(sequencer, &report, UnixMillis::now())?;
    Ok(())
}

#[test]
fn test_a_holder_name_reaches_only_the_backend_holding_the_ledgers_claim() -> Result {
    let mut store = testing::store()?;
    let ledger = store
        .create_ledger(
            RequestId::new(),
            Valid::create(ledger::Spec::new(valid_name("orders")))?,
            UnixMillis::now(),
        )?
        .id;
    let keeper = NodeId::new();
    store.assign_ledgers(
        UnixMillis::now(),
        &[WorkerContact {
            node: keeper,
            online: true,
            silent_ms: 0,
            labels: Default::default(),
            ingress: true,
        }],
    )?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(NetworkSpec {
            holders: [("db".parse()?, "orders".parse()?)].into(),
            ..spec()?
        })?,
        UnixMillis::now(),
    )?;
    let service = &network.services[0];
    assert_eq!(service.holder, Some(ledger));
    let holder = private_network::of_holder(service.address);

    let caller = store
        .create_instance(new_instance(
            RequestId::new(),
            attached(
                network.id,
                "caller",
                serde_json::json!({"allow":["db:5432"]}),
            )?,
        ))?
        .instance;
    let running = ObservedState::Running {
        readiness: None,
        application_ready: true,
        sidecars: Vec::new(),
        changes: 0,
    };
    let mut providers = Vec::new();
    for name in ["first", "second"] {
        let backend = store
            .create_instance(new_instance(
                RequestId::new(),
                attached(network.id, name, serde_json::json!({"provide":["db:5432"]}))?,
            ))?
            .instance;
        store.observe_instance(
            backend.id,
            backend.attempt,
            running.clone(),
            UnixMillis::now(),
        )?;
        providers.push(backend);
    }
    let request = ConnectRequest {
        instance: caller.id,
        attempt: caller.attempt,
        address: holder,
        port: 5432.try_into()?,
    };

    // No claim, no holder.
    assert_eq!(backends(&store, &request)?, Vec::<InstanceId>::new());
    let unheld = store.private_service_view(caller.id, "db", &BTreeMap::new())?;
    let view = unheld.holder.clone().ok_or("the view has no holder")?;
    assert_eq!(view.address, holder);
    assert_eq!(view.replica, None);

    report_holder(&mut store, ledger, &providers[1], 1)?;
    assert_eq!(backends(&store, &request)?, [providers[1].id]);
    let held = store.private_service_view(caller.id, "db", &BTreeMap::new())?;
    let named = held.holder.as_ref().and_then(|view| view.replica);
    assert_eq!(named, providers[1].private_address);
    assert_ne!(held.version, unheld.version);

    report_holder(&mut store, ledger, &providers[0], 2)?;
    assert_eq!(backends(&store, &request)?, [providers[0].id]);
    assert_ne!(
        store
            .private_service_view(caller.id, "db", &BTreeMap::new())?
            .version,
        held.version
    );
    Ok(())
}
