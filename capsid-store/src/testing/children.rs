use std::result;

use capsid_core::testing::Result;
use capsid_model::{
    ChildBudget, Instance, InstanceSpec, Name, NamedCreation, RequestId, Runtime, Standby,
    ledger::{Access, Binding},
    workload::{AcquisitionState, Spec, Workload},
};
use serde_json::json;

use crate::{
    ControllerStore,
    testing::{image_id, new_instance, valid_name},
};

pub fn parent(
    store: &mut ControllerStore,
    children: Option<ChildBudget>,
) -> capsid_database::Result<Instance> {
    parent_on(store, children, Runtime::Firecracker)
}

pub fn parent_on(
    store: &mut ControllerStore,
    children: Option<ChildBudget>,
    runtime: Runtime,
) -> capsid_database::Result<Instance> {
    let spec = InstanceSpec {
        image_mib: 0,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        runtime,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        buckets: Vec::new(),
        kms: Default::default(),
        ca: Default::default(),
        ledgers: vec![Binding {
            name: valid_name("results"),
            access: Access::Read,
            ledger: None,
        }],
        children,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: valid_name("coordinator"),
        image: image_id('0'),
        argv: vec!["/app/run".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
        datasets: Vec::new(),
        tags: Default::default(),
    };
    Ok(store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance)
}

pub fn budget() -> ChildBudget {
    ChildBudget {
        max: 2,
        vcpus: 2,
        memory_mib: 1024,
        images: vec!["crawler:1".into()],
    }
}

pub fn child(name: &str) -> result::Result<Spec, serde_json::Error> {
    serde_json::from_value(json!({
        "name": name, "kind": "job", "image": "crawler:1", "egress": "none",
        "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
    }))
}

pub fn bind(
    store: &mut ControllerStore,
    child: &Workload,
    children: Option<ChildBudget>,
) -> Result<Instance> {
    let revision = store.find_workload_revision(child.revision)?;
    let request = child.replicas[0].run_request;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    let mut resolved: InstanceSpec = serde_json::from_value(json!({
        "name": run.name, "image": format!("sha256:{}", "a".repeat(64)), "argv": ["/bin/true"], "environment": {},
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
    }))?;
    resolved.children = children;
    let manifest = capsid_protocol::ContentDigest::read(b"fixed manifest".as_slice())?;
    let source = store.request_revision_source(revision.id)?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            manifest: manifest.clone(),
            resolved: Box::new(resolved.clone()),
        },
    )?;
    let created = store
        .create_instance(new_instance(request, resolved).run(NamedCreation { run, manifest }))?
        .instance;
    Ok(store.find_instance(created.id)?)
}
