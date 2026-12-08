use std::collections::BTreeSet;

use capsid_authority::Authority;
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, InstanceSpec, Name, NamedCreation, OperationKind, Runtime, StartupStage,
    time::UnixMillis,
    workload::{AcquisitionState, Spec, State, UpdatePhase},
};

use crate::{
    NewInstance,
    controller::private_network::*,
    testing::{self, Result, valid_name},
};

#[test]
fn test_rollout_candidates_can_call_but_only_promoted_replicas_can_serve() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(RequestId::new(), Valid::create(spec()?)?)?;
    let definition: Spec = serde_json::from_value(serde_json::json!({
        "name":"database","kind":"service","image":"hello","egress":"none",
        "private_network":{"network":network.id,"provide":["db:5432"],"allow":["db:5432"]}
    }))?;
    let bind = |store: &mut ControllerStore,
                revision: capsid_model::RevisionId,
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
        let manifest = capsid_protocol::ContentDigest::read(b"private rollout".as_slice())?;
        store.observe_revision_source(
            &source,
            AcquisitionState::Ready {
                manifest: manifest.clone(),
                resolved: Box::new(resolved.clone()),
            },
        )?;
        let instance = store
            .create_instance(
                NewInstance::new(request, resolved).run(NamedCreation { run, manifest }),
            )?
            .instance;
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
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
    let port: std::num::NonZeroU16 = 5432.try_into()?;
    let request = |instance: &Instance| ConnectRequest {
        instance: instance.id,
        attempt: instance.attempt,
        address: network.services[0].address,
        port,
    };
    assert_eq!(
        store.private_destination(&request(&old))?.instance.id,
        old.id
    );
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
    assert_eq!(
        store.private_destination(&request(&candidate))?.instance.id,
        old.id
    );
    store.advance_rollout(
        workload.id,
        replica.id,
        rollout,
        UpdatePhase::Switching,
        Some(candidate.id),
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_instance(old.id)?.desired, DesiredState::Running);
    assert!(store.private_destination(&request(&old)).is_err());
    assert_eq!(
        store.private_destination(&request(&candidate))?.instance.id,
        candidate.id
    );
    store.remove_workload(
        "database",
        RequestId::new(),
        UnixMillis::now(),
        &testing::boot(),
    )?;
    assert!(store.private_destination(&request(&candidate)).is_err());
    Ok(())
}

#[test]
fn test_worker_routes_name_each_end_and_apply_destination_rules() -> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(RequestId::new(), Valid::create(spec()?)?)?;
    let source_node = NodeId::new();
    let destination_node = NodeId::new();
    let make = |name: &str,
                provide: Vec<&str>,
                allow: Vec<&str>,
                callers: Vec<&str>|
     -> Result<InstanceSpec, serde_json::Error> {
        serde_json::from_value(serde_json::json!({
            "name":name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["app"],"environment":{},
            "resources":capsid_model::Resources::default(),
            "private_network":{"network":network.id,"provide":provide,"allow":allow,"callers":callers}
        }))
    };
    let source = store
        .create_instance(
            NewInstance::new(
                RequestId::new(),
                make("source", vec![], vec!["db:5432"], vec![])?,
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
        let backend = store
            .create_instance(
                NewInstance::new(
                    RequestId::new(),
                    make(name, vec!["db:5432"], vec![], callers)?,
                )
                .on(destination_node),
            )?
            .instance;
        store.observe_instance(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
            },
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
    // A caller on a worker connects through its worker's routes.
    assert!(store.private_destination(&request).is_err());

    let routes = store.private_routes(source_node)?;
    assert!(routes.serves.is_empty());
    let call = routes.call(&request).ok_or("missing the caller's route")?;
    assert_eq!(call.service, network.services[0].id);
    assert_eq!(
        call.backends,
        vec![
            endpoint(&backends[0], destination_node),
            endpoint(&backends[1], destination_node)
        ]
    );

    let routes = store.private_routes(destination_node)?;
    assert!(routes.calls.is_empty());
    let caller = endpoint(&source, source_node);
    for (backend, admitted) in backends.iter().zip([true, true, false]) {
        let serve = routes
            .serve(backend.id, backend.attempt, call.service, request.port)
            .ok_or("missing a backend's route")?;
        assert_eq!(serve.callers.contains(&caller), admitted);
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
        vec![backends[0].id, backends[1].id]
    );

    store.request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
    assert!(store.private_routes(source_node)?.calls.is_empty());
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
    let network = store.create_private_network(RequestId::new(), Valid::create(spec()?)?)?;
    let make = |name: &str,
                attachment: serde_json::Value|
     -> Result<InstanceSpec, serde_json::Error> {
        let mut attachment = attachment;
        attachment["network"] = serde_json::json!(network.id);
        serde_json::from_value(serde_json::json!({
            "name":name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["app"],"environment":{},
            "resources":capsid_model::Resources::default(),"private_network":attachment
        }))
    };
    let caller = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            make("caller", serde_json::json!({"allow":["db:5432"]}))?,
        ))?
        .instance;
    let backend = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            make(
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
            },
        )?;
    }
    let request = ConnectRequest {
        instance: caller.id,
        attempt: caller.attempt,
        address: network.services[0].address,
        port: 5432.try_into()?,
    };
    assert!(
        store
            .private_destination(&request)
            .err()
            .is_some_and(|error| error.to_string().contains("do not list this caller"))
    );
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

fn spec() -> Result<NetworkSpec> {
    Ok(NetworkSpec {
        name: "app".parse()?,
        services: vec!["db:5432".parse()?],
    })
}

#[test]
fn test_authorization_checks_the_current_caller_network_port_and_ready_target() -> Result {
    let mut store = testing::store()?;
    let mut definition = spec()?;
    definition.services.push("db:5433".parse()?);
    let network = store.create_private_network(RequestId::new(), Valid::create(definition)?)?;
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
        .create_instance(NewInstance::new(
            RequestId::new(),
            make("caller", vec![], vec![binding.clone()])?,
        ))?
        .instance;
    let mut backend_spec = make("backend", vec![binding.clone()], vec![])?;
    backend_spec.process.readiness = Some(capsid_protocol::Probe::File {
        path: "/tmp/ready".into(),
    });
    let backend = store
        .create_instance(NewInstance::new(RequestId::new(), backend_spec))?
        .instance;
    store.observe_instance(
        caller.id,
        caller.attempt,
        ObservedState::Pending {
            stage: StartupStage::Application,
            reason: None,
        },
    )?;
    let mut connect = ConnectRequest {
        instance: caller.id,
        attempt: caller.attempt,
        address: network.services[0].address,
        port: binding.port,
    };
    assert!(store.private_destination(&connect).is_err());
    store.observe_instance(
        backend.id,
        backend.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: false,
        },
    )?;
    assert!(store.private_destination(&connect).is_err());
    store.observe_instance(
        backend.id,
        backend.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
        },
    )?;
    assert_eq!(store.private_destination(&connect)?.instance.id, backend.id);
    connect.port = 5433.try_into()?;
    assert!(
        store
            .private_destination(&connect)
            .err()
            .is_some_and(|error| error.to_string().contains("access denied"))
    );
    connect.port = binding.port;
    connect.attempt = AttemptId::new();
    assert!(store.private_destination(&connect).is_err());
    connect.attempt = caller.attempt;
    let outsider = store
        .create_instance(NewInstance::new(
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
        },
    )?;
    connect.instance = outsider.id;
    connect.attempt = outsider.attempt;
    assert!(store.private_destination(&connect).is_err());
    connect.instance = caller.id;
    connect.attempt = caller.attempt;
    store.request_operation(backend.id, RequestId::new(), OperationKind::Stop)?;
    assert!(store.private_destination(&connect).is_err());
    let without_probe = store
        .create_instance(NewInstance::new(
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
        },
    )?;
    assert_eq!(
        store.private_destination(&connect)?.instance.id,
        without_probe.id
    );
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
    let network = store.create_private_network(RequestId::new(), Valid::create(spec()?)?)?;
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
    assert!(store.list_workloads()?.is_empty());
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
    assert!(
        store
            .remove_private_network("app", RequestId::new())
            .is_err()
    );
    Ok(())
}

#[test]
fn test_catalogue_reopens_and_replays_without_reusing_names_or_addresses() -> Result {
    let dir = tempfile::tempdir()?;
    let path = dir.path().controller_db();
    let create = RequestId::new();
    let remove = RequestId::new();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let first = store.create_private_network(create, Valid::create(spec()?)?)?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.create_private_network(create, Valid::create(spec()?)?)?,
        first
    );
    assert!(
        store
            .create_private_network(
                create,
                Valid::create(NetworkSpec {
                    name: "other".parse()?,
                    ..spec()?
                })?
            )
            .is_err()
    );
    assert!(
        store
            .create_private_network(RequestId::new(), Valid::create(spec()?)?)
            .is_err()
    );
    store.remove_private_network("app", remove)?;
    let second = store.create_private_network(RequestId::new(), Valid::create(spec()?)?)?;
    assert_ne!(first.id, second.id);
    assert_ne!(first.services[0].id, second.services[0].id);
    assert_ne!(first.services[0].address, second.services[0].address);
    assert_eq!(store.remove_private_network("app", remove)?, first);
    assert_eq!(store.find_private_network("app")?, second);
    assert_eq!(
        store.create_private_network(create, Valid::create(spec()?)?)?,
        first
    );
    assert!(store.find_private_network(first.id.to_string()).is_err());
    Ok(())
}

#[test]
fn test_invalid_attachments_do_not_reserve_instances_and_retained_attachments_block_removal()
-> Result {
    let mut store = testing::store()?;
    let network = store.create_private_network(RequestId::new(), Valid::create(spec()?)?)?;
    let mut instance = InstanceSpec {
        lifetime_ms: None,
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: Some(Attachment {
            network: network.id,
            provide: vec!["db:5433".parse()?],
            allow: vec![],
            callers: Vec::new(),
        }),
        secrets: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: vec![],
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: vec![],
        exposed_ports: Vec::new(),
        script_host: false,
        name: valid_name("db"),
        image: testing::image_id('a'),
        argv: vec!["postgres".into()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
        identity: Default::default(),
    };
    assert!(
        store
            .create_instance(NewInstance::new(RequestId::new(), instance.clone()))
            .is_err()
    );
    assert!(store.list_instances()?.is_empty());
    if let Some(attachment) = &mut instance.private_network {
        attachment.provide = vec!["db:5432".parse()?];
    }
    store.create_instance(NewInstance::new(RequestId::new(), instance))?;
    assert!(
        store
            .remove_private_network("app", RequestId::new())
            .is_err()
    );
    Ok(())
}

#[test]
fn test_shuffled_backends_keep_every_backend_and_put_each_one_first() {
    let mut first = BTreeSet::new();
    for _ in 0..200 {
        let mut backends = [0, 1, 2, 3];
        shuffle(&mut backends);
        first.insert(backends[0]);
        backends.sort_unstable();
        assert_eq!(backends, [0, 1, 2, 3]);
    }
    assert_eq!(first, BTreeSet::from([0, 1, 2, 3]));
}
