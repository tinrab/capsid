use capsid_model::{
    Instance, InstanceSpec, ObservedState, OperationKind, RequestId,
    checkpoint::Artifact,
    run::RunSource,
    template::{CreateRequest, Manifest, State, Template},
    versions,
};

use crate::{
    ControllerStore, NewInstance,
    testing::{Result, image_id, valid_name},
};

pub fn stopped(store: &mut ControllerStore) -> Result<Instance> {
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"source","image":image_id('a'),"argv":["/bin/sh"],"environment":{"TOKEN":"not-copied"},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    Ok(store.find_instance("source")?)
}

pub fn capture(store: &mut ControllerStore) -> Result<(CreateRequest, Template)> {
    stopped(store)?;
    let request = CreateRequest {
        request_id: RequestId::new(),
        instance: "source".into(),
        name: Some("python".into()),
    };
    let record = store.create_template(&request, 128 * 1024 * 1024)?;
    Ok((request, record))
}

pub fn ready(store: &mut ControllerStore, record: &Template) -> Result<Template> {
    let artifact = Artifact {
        size_bytes: 32 * 1024 * 1024,
        digest: image_id('b'),
    };
    let mut next = record.clone();
    next.state = State::Ready;
    next.manifest = Some(Manifest {
        version: versions::STATE_RECORD,
        id: next.id,
        image: next.image.clone(),
        private_disk: artifact.clone(),
        kernel: artifact.clone(),
        runtime: artifact.clone(),
        application: artifact,
    });
    assert!(store.observe_template(record, &next)?);
    Ok(next)
}

pub fn job_source(
    store: &ControllerStore,
    record: &Template,
    name: &str,
) -> Result<(capsid_model::workload::Spec, RunSource)> {
    let definition = serde_json::from_value(serde_json::json!({
        "name":name,"kind":"job","template":"python","egress":"none",
        "argv":["/bin/true"],"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let mut spec = store.find_instance("source")?.spec;
    spec.name = valid_name(name);
    spec.environment.clear();
    spec.argv = vec!["/bin/true".into()];
    Ok((
        definition,
        RunSource::Template {
            template: record.id,
            manifest: capsid_protocol::ContentDigest::read(b"pinned template manifest".as_slice())?,
            spec: Box::new(spec),
        },
    ))
}
