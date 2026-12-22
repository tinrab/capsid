use std::collections::BTreeSet;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, Name, NamedCreation, OperationKind, Runtime, Standby,
    StartupStage,
    ledger::{self, LedgerReport, LedgerUse},
    private_network::ConnectRequest,
    project::CreateRequest,
    time::UnixMillis,
    workload::{AcquisitionState, Spec, State, UpdatePhase},
};

use crate::{
    WorkerContact,
    controller::private_network::*,
    testing::{self, new_instance, valid_name},
};

#[test]
fn test_rollout_candidates_can_call_but_only_promoted_replicas_can_serve() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let definition: Spec = serde_json::from_value(serde_json::json!({
        "name":"database","kind":"service","image":"hello","egress":"none",
        "private_network":{"network":network.id,"provide":["db:5432"],"allow":["db:5432"]}
    }))?;
    let bind = |store: &mut ControllerStore,
                revision: RevisionId,
                request: RequestId|
     -> Result<Instance> {
        let revision = store.find_workload_revision(revision)?;
        let mut run = revision.spec.run(revision.id);
        run.name = Name::workload_run(request.as_uuid());
        let resolved: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":run.name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["application"],"environment":{},
            "resources":capsid_model::Resources::default(),"private_network":revision.spec.launch.private_network
        }))?;
        let source = store.request_revision_source(revision.id)?;
        let manifest = ContentDigest::read(b"private rollout".as_slice())?;
        store.observe_revision_source(
            &source,
            AcquisitionState::Ready {
                manifest: manifest.clone(),
                resolved: Box::new(resolved.clone()),
            },
        )?;
        let instance = store
            .create_instance(new_instance(request, resolved).run(NamedCreation { run, manifest }))?
            .instance;
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
            },
            UnixMillis::now(),
        )?;
        Ok(store.find_instance(instance.id)?)
    };
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition.clone())?,
        UnixMillis::now(),
    )?;
    let replica = &workload.replicas[0];
    let old = bind(&mut store, workload.revision, replica.run_request)?;
    store.observe_replica(
        workload.id,
        replica.id,
        &State::Pending,
        State::Bound { instance: old.id },
        UnixMillis::now(),
    )?;
    let port: NonZeroU16 = 5432.try_into()?;
    let request = |instance: &Instance| ConnectRequest {
        instance: instance.id,
        attempt: instance.attempt,
        address: network.services[0].address,
        port,
    };
    assert_eq!(backends(&store, &request(&old))?, [old.id]);
    let mut next = definition;
    next.template.launch.argv = vec!["replacement".into()];
    let updated =
        store.deploy_workload(RequestId::new(), Valid::create(next)?, UnixMillis::now())?;
    let rollout = updated.replicas[0]
        .rollout
        .as_ref()
        .ok_or("missing rollout")?;
    let candidate = bind(
        &mut store,
        rollout.selection.revision,
        rollout.selection.run_request,
    )?;
    assert_eq!(backends(&store, &request(&candidate))?, [old.id]);
    store.advance_rollout(
        workload.id,
        replica.id,
        rollout,
        UpdatePhase::Switching,
        Some(candidate.id),
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_instance(old.id)?.desired, DesiredState::Running);
    assert_eq!(backends(&store, &request(&old))?, []);
    assert_eq!(backends(&store, &request(&candidate))?, [candidate.id]);
    store.remove_workload("database", RequestId::new(), false, UnixMillis::now())?;
    assert_eq!(backends(&store, &request(&candidate))?, []);
    Ok(())
}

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

    let inspection = store.inspect_private_network("app")?;
    let member = inspection
        .members
        .iter()
        .find(|member| member.instance == source.id)
        .ok_or("missing the caller")?;
    assert_eq!(
        member.connections[0].ready_backends,
        admitted.iter().map(|e| e.instance).collect::<Vec<_>>()
    );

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

#[test]
fn test_inspection_names_a_caller_every_backend_refuses() -> Result {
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
    let backend = store
        .create_instance(new_instance(
            RequestId::new(),
            attached(
                network.id,
                "backend",
                serde_json::json!({"provide":["db:5432"],"callers":["workload/web"]}),
            )?,
        ))?
        .instance;
    for instance in [&caller, &backend] {
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
                sidecars: Vec::new(),
            },
            UnixMillis::now(),
        )?;
    }
    let request = ConnectRequest {
        instance: caller.id,
        attempt: caller.attempt,
        address: network.services[0].address,
        port: 5432.try_into()?,
    };
    assert_eq!(backends(&store, &request)?, []);
    let inspection = store.inspect_private_network("app")?;
    let member = inspection
        .members
        .iter()
        .find(|member| member.instance == caller.id)
        .ok_or("missing the caller")?;
    assert!(matches!(
        member.connections[0].denial,
        Some(Denial::NotACaller)
    ));
    Ok(())
}

// The instances that `request` may reach, by the routes of its caller's worker.
fn backends(store: &ControllerStore, request: &ConnectRequest) -> Result<Vec<InstanceId>> {
    let caller = store.find_instance(request.instance)?;
    let routes = store.private_routes(caller.worker)?;
    Ok(routes.call(request).map_or_else(Vec::new, |route| {
        route
            .backends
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
        ordinals: Default::default(),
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
        },
        UnixMillis::now(),
    )?;
    assert_eq!(backends(&store, &connect)?, [without_probe.id]);
    let inspection = store.inspect_private_network("app")?;
    assert_eq!(inspection.members.len(), 4);
    let stopped = inspection
        .members
        .iter()
        .find(|m| m.instance == backend.id)
        .ok_or("missing retained backend")?;
    assert!(!stopped.active && !stopped.ready);
    let ready = inspection
        .members
        .iter()
        .find(|m| m.instance == without_probe.id)
        .ok_or("missing ready backend")?;
    assert!(ready.active && ready.ready);
    assert!(
        ready
            .attachment
            .provide
            .iter()
            .any(|p| p.to_string() == "db:5432")
    );

    store.validate_private_attachment(caller.spec.private_network.as_ref())?;
    Ok(())
}

#[test]
fn test_workload_declarations_pin_networks_before_launch_and_reject_unknown_references() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let mut workload: Spec = serde_json::from_value(serde_json::json!({
        "name":"api", "kind":"service", "image":"hello", "egress":"none",
        "private_network":{"network":NetworkId::new(),"allow":["db:5432"]}
    }))?;
    assert!(
        store
            .deploy_workload(
                RequestId::new(),
                Valid::create(workload.clone())?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.list_workloads()?, []);
    workload
        .template
        .launch
        .private_network
        .as_mut()
        .ok_or("missing attachment")?
        .network = network.id;
    let selected = store.deploy_workload(
        RequestId::new(),
        Valid::create(workload)?,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .find_workload_revision(selected.revision)?
            .spec
            .launch
            .private_network
            .as_ref()
            .ok_or("missing attachment")?
            .network,
        network.id
    );
    assert!(store.remove_private_network("app").is_err());
    Ok(())
}

#[test]
fn test_catalogue_reopens_and_replays_without_reusing_names() -> Result {
    let dir = tempfile::tempdir()?;
    let path = StateRoot::new(dir.path()).controller_db();
    let create = RequestId::new();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let first = store.create_private_network(create, Valid::create(spec()?)?, UnixMillis::now())?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.create_private_network(create, Valid::create(spec()?)?, UnixMillis::now())?,
        first
    );
    assert!(
        store
            .create_private_network(
                create,
                Valid::create(NetworkSpec {
                    name: "other".parse()?,
                    ..spec()?
                })?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(
        store
            .create_private_network(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())
            .is_err()
    );
    store.remove_private_network("app")?;
    let second = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    assert_ne!(first.id, second.id);
    assert_ne!(first.services[0].id, second.services[0].id);
    assert_eq!(store.find_private_network("app")?, second);
    assert_eq!(
        store.create_private_network(create, Valid::create(spec()?)?, UnixMillis::now())?,
        first
    );
    assert!(store.find_private_network(first.id.to_string()).is_err());
    Ok(())
}

#[test]
fn test_invalid_attachments_do_not_reserve_instances_and_retained_attachments_block_removal()
-> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let mut instance = InstanceSpec {
        datasets: Vec::new(),
        tags: Default::default(),
        image_mib: 0,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: Some(Attachment {
            network: network.id,
            provide: vec!["db:5433".parse()?],
            allow: vec![],
            callers: vec![],
            http: Vec::new(),
        }),
        secrets: Default::default(),
        buckets: Vec::new(),
        kms: Default::default(),
        ca: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: vec![],
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: vec![],
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: valid_name("db"),
        image: testing::image_id('a'),
        argv: vec!["postgres".into()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
    };
    assert!(
        store
            .create_instance(new_instance(RequestId::new(), instance.clone()))
            .is_err()
    );
    assert_eq!(store.list_instances()?, []);
    if let Some(attachment) = &mut instance.private_network {
        attachment.provide = vec!["db:5432".parse()?];
    }
    store.create_instance(new_instance(RequestId::new(), instance))?;
    assert!(store.remove_private_network("app").is_err());
    Ok(())
}

#[test]
fn test_an_ordinal_name_reaches_only_the_replica_with_that_ordinal() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(NetworkSpec {
            ordinals: [("db".parse()?, 2)].into(),
            ..spec()?
        })?,
        UnixMillis::now(),
    )?;
    let service = &network.services[0];
    assert_eq!(service.ordinals.len(), 2);
    let addresses: BTreeSet<_> = service.addresses().map(|(address, _)| address).collect();
    assert_eq!(addresses.len(), 3);

    let definition: Spec = serde_json::from_value(serde_json::json!({
        "name":"database","kind":"service","image":"hello","egress":"none","replicas":2,
        "private_network":{"network":network.id,"provide":["db:5432"],"allow":["db:5432"]}
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let node = NodeId::new();
    let mut bound = Vec::new();
    for replica in &workload.replicas {
        let spec = attached(
            network.id,
            &format!("replica-{}", replica.ordinal),
            serde_json::json!({"provide":["db:5432"],"allow":["db:5432"]}),
        )?;
        let instance = store
            .create_instance(new_instance(replica.run_request, spec).on(node))?
            .instance;
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
            },
            UnixMillis::now(),
        )?;
        store.observe_replica(
            workload.id,
            replica.id,
            &State::Pending,
            State::Bound {
                instance: instance.id,
            },
            UnixMillis::now(),
        )?;
        bound.push((replica.ordinal, store.find_instance(instance.id)?));
    }

    let routes = store.private_routes(node)?;
    let (_, caller) = &bound[0];
    let backends = |address| -> Result<Vec<InstanceId>> {
        let request = ConnectRequest {
            instance: caller.id,
            attempt: caller.attempt,
            address,
            port: 5432.try_into()?,
        };
        let call = routes.call(&request).ok_or("missing the caller's route")?;
        Ok(call
            .backends
            .iter()
            .map(|backend| backend.instance)
            .collect())
    };
    for (ordinal, instance) in &bound {
        let address = service.ordinals[usize::from(*ordinal)];
        assert_eq!(backends(address)?, [instance.id]);
    }
    assert_eq!(backends(service.address)?.len(), 2);
    Ok(())
}

#[test]
fn test_a_caller_sees_how_many_backends_are_ready_and_nothing_it_may_not_call() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(NetworkSpec {
            services: vec!["db:5432".parse()?, "cache:6379".parse()?],
            ordinals: [("db".parse()?, 2)].into(),
            ..spec()?
        })?,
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
    let mut backends = Vec::new();
    for name in ["first", "second"] {
        let backend = store
            .create_instance(new_instance(
                RequestId::new(),
                attached(network.id, name, serde_json::json!({"provide":["db:5432"]}))?,
            ))?
            .instance;
        backends.push(backend);
    }
    let running = ObservedState::Running {
        readiness: None,
        application_ready: true,
        sidecars: Vec::new(),
    };
    store.observe_instance(
        backends[0].id,
        backends[0].attempt,
        running.clone(),
        UnixMillis::now(),
    )?;

    let one = store.private_service_view(caller.id, "db")?;
    assert_eq!(one.ready, 1);
    assert_eq!(one.ports, [5432.try_into()?]);
    // Ordinal names reach only replicas of a workload, which these are not.
    assert_eq!(one.ordinals.len(), 2);
    assert!(one.ordinals.iter().all(|ordinal| !ordinal.ready));

    store.observe_instance(
        backends[1].id,
        backends[1].attempt,
        running,
        UnixMillis::now(),
    )?;
    let two = store.private_service_view(caller.id, "db")?;
    assert_eq!(two.ready, 2);
    assert_ne!(two.version, one.version);
    assert_eq!(store.private_service_view(caller.id, "db")?, two);

    // A declared service the caller does not allow reads as missing.
    for name in ["cache", "absent"] {
        let error = store
            .private_service_view(caller.id, name)
            .err()
            .ok_or("expected an error")?;
        assert_eq!(error.category(), capsid_core::Category::NotFound, "{name}");
    }
    Ok(())
}

#[test]
fn test_only_a_caller_that_the_template_admits_can_wake_a_service() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(spec()?)?,
        UnixMillis::now(),
    )?;
    let mut definition: Spec = serde_json::from_value(serde_json::json!({
        "name":"database","kind":"service","image":"hello","egress":"none","replicas":0,
        "private_network":{
            "network":network.id,"provide":["db:5432"],"callers":["instance/friend"]
        },
        "autoscale":{"min_replicas":0,"max_replicas":2}
    }))?;
    let mut callers = Vec::new();
    for name in ["friend", "stranger"] {
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["application"],
            "environment":{},"resources":capsid_model::Resources::default(),
            "private_network":{"network":network.id,"allow":["db:5432"]}
        }))?;
        callers.push(
            store
                .create_instance(new_instance(RequestId::new(), spec))?
                .instance,
        );
    }
    let wakes = |store: &ControllerStore, caller: &Instance| -> Result<Option<Wakes>> {
        Ok(store
            .private_routes(caller.worker)?
            .calls
            .iter()
            .find(|route| route.caller.instance == caller.id)
            .ok_or("missing route")?
            .wakes)
    };
    assert_eq!(wakes(&store, &callers[0])?, None);

    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition.clone())?,
        UnixMillis::now(),
    )?;
    let held = Some(Wakes::Workload(workload.id));
    assert_eq!(wakes(&store, &callers[0])?, held);
    assert_eq!(wakes(&store, &callers[1])?, None);

    definition
        .template
        .launch
        .private_network
        .as_mut()
        .ok_or("missing attachment")?
        .callers
        .clear();
    store.deploy_workload(
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    assert_eq!(wakes(&store, &callers[1])?, held);
    store.remove_workload("database", RequestId::new(), false, UnixMillis::now())?;
    assert_eq!(wakes(&store, &callers[1])?, None);
    Ok(())
}

#[test]
fn test_service_addresses_are_numbered_within_each_network() -> Result {
    let mut store = testing::store()?;
    let mut first = spec()?;
    first.services.push("cache:6379".parse()?);
    first.ordinals.insert("db".parse()?, 2);
    let first =
        store.create_private_network(RequestId::new(), Valid::create(first)?, UnixMillis::now())?;
    let mut second = spec()?;
    second.name = "other".parse()?;
    let second = store.create_private_network(
        RequestId::new(),
        Valid::create(second)?,
        UnixMillis::now(),
    )?;
    assert_eq!(second.services[0].address, first.services[0].address);

    let like = NetworkSpec::like("copy".parse()?, &first);
    let copy =
        store.create_private_network(RequestId::new(), Valid::create(like)?, UnixMillis::now())?;
    for (copied, source) in copy.services.iter().zip(&first.services) {
        assert_eq!(copied.name, source.name);
        assert_eq!(copied.ports, source.ports);
        assert_eq!(copied.address, source.address);
        assert_eq!(copied.ordinals, source.ordinals);
    }
    assert_eq!(copy.services.len(), first.services.len());
    Ok(())
}

#[test]
fn test_a_network_below_reaches_a_shared_service_at_its_own_address() -> Result {
    let mut store = testing::store()?;
    let team = project(&mut store, "team")?;
    let app = project(&mut store, "team/app")?;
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
                    serde_json::json!({"provide":["db:5432"],"callers":["workload/web"]}),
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

fn project(store: &mut ControllerStore, path: &str) -> Result<ProjectId> {
    Ok(store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: path.into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            UnixMillis::now(),
        )?
        .id)
}

// Reports `holder` as the writer holding `ledger`'s claim, from its sequencer.
fn report_holder(
    store: &mut ControllerStore,
    ledger: LedgerId,
    holder: &Instance,
    sequence: u64,
) -> Result {
    let found = store.find_ledger(ledger.to_string())?;
    let sequencer = found.sequencer.ok_or("no sequencer")?;
    let report = LedgerReport {
        sequence,
        ledgers: vec![LedgerUse {
            ledger,
            generation: found.generation,
            first: 1,
            next: 2,
            epoch: sequence,
            holder: Some(Writer::Attempt {
                instance: holder.id,
                attempt: holder.attempt,
            }),
            stored_bytes: 0,
            snapshots: Vec::new(),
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
            Valid::create(ledger::Spec {
                name: valid_name("orders"),
                max_mib: None,
                spread: None,
                keep_snapshots: None,
            })?,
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
    let missing = NetworkSpec {
        holders: [("db".parse()?, "absent".parse()?)].into(),
        ..spec()?
    };
    assert!(
        store
            .create_private_network(RequestId::new(), Valid::create(missing)?, UnixMillis::now())
            .is_err()
    );
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(NetworkSpec {
            holders: [("db".parse()?, "orders".parse()?)].into(),
            ..spec()?
        })?,
        UnixMillis::now(),
    )?;
    let service = &network.services[0];
    let holder = service.holder.ok_or("the service has no holder name")?;
    assert_eq!(holder.ledger, ledger);
    assert_ne!(holder.address, service.address);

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
        address: holder.address,
        port: 5432.try_into()?,
    };

    // No claim, no holder.
    assert_eq!(backends(&store, &request)?, Vec::<InstanceId>::new());
    let unheld = store.private_service_view(caller.id, "db")?;
    let view = unheld.holder.clone().ok_or("the view has no holder")?;
    assert_eq!(view.address, holder.address);
    assert!(!view.ready);

    report_holder(&mut store, ledger, &providers[1], 1)?;
    assert_eq!(backends(&store, &request)?, [providers[1].id]);
    let held = store.private_service_view(caller.id, "db")?;
    assert!(held.holder.as_ref().is_some_and(|view| view.ready));
    assert_ne!(held.version, unheld.version);

    report_holder(&mut store, ledger, &providers[0], 2)?;
    assert_eq!(backends(&store, &request)?, [providers[0].id]);
    assert_ne!(
        store.private_service_view(caller.id, "db")?.version,
        held.version
    );
    Ok(())
}
