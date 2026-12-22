use std::{slice, time::Instant};

use capsid_core::testing::Result;
use capsid_model::{
    NamedCreation, NodeId, RequestId, RunSpec, Valid, load::Usage, run::RunSource,
    time::UnixMillis, workload::Spec,
};
use capsid_placement::Candidate;
use capsid_protocol::ContentDigest;

use crate::{
    NewInstance,
    controller::top::*,
    testing::{self, candidate},
};

fn start(
    store: &mut ControllerStore,
    worker: &Candidate,
    request: RequestId,
    name: &str,
) -> Result<Option<Instance>> {
    let spec = testing::small_spec(name);
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name": name, "image": "test", "resources": spec.resources, "egress": spec.egress,
    }))?;
    let named = NamedCreation {
        run,
        manifest: ContentDigest::of(b"manifest"),
    };
    if workloads::get_launched(&store.connection, request)?.is_none() {
        let source = RunSource::Resolved {
            manifest: named.manifest.clone(),
            spec: Box::new(spec.clone()),
        };
        store.begin_run(request, named.run.clone(), source, UnixMillis::now())?;
    }
    let new = NewInstance::new(request, spec, UnixMillis::now())
        .run(named)
        .scheduled(slice::from_ref(worker));
    Ok(store.create_instance(new).ok().map(|made| made.instance))
}

#[test]
fn test_sandboxes_count_for_what_they_belong_to() -> Result {
    let mut store = testing::store()?;
    let mut worker = candidate(NodeId::new());
    worker.report.capacity.vcpus = 2;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "nightly", "kind": "job", "image": "test", "egress": "none",
    }))?;
    let job = store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    start(&mut store, &worker, job.replicas[0].run_request, "replica")?.ok_or("no job")?;
    let shell = start(&mut store, &worker, RequestId::new(), "shell")?.ok_or("no run")?;
    assert!(start(&mut store, &worker, RequestId::new(), "late")?.is_none());

    let now = Instant::now();
    let used = Usage {
        cpu_milli: 250,
        memory_mib: 90,
    };
    store
        .commits()
        .loads()
        .record_usage(worker.node, BTreeMap::from([(shell.attempt, used)]), now);
    let gpus = BTreeMap::from([(
        shell.id,
        Gpus {
            count: 2,
            busy_percent: 150,
            memory_mib: 4096,
        },
    )]);
    let groups = store.resident_groups(&gpus, UnixMillis::now(), now)?;
    let held: u32 = groups.iter().map(|group| group.held().gpus.count).sum();
    assert_eq!(held, 2);
    let seen: Vec<_> = groups
        .iter()
        .map(|group| {
            let held = group.held();
            (
                group.kind,
                group.name.as_str(),
                held.starting,
                group.waiting,
                held.used,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            (Kind::Job, "nightly", 1, 0, Usage::default()),
            (Kind::Run, "late", 0, 1, Usage::default()),
            (Kind::Run, "shell", 1, 0, used),
        ]
    );
    Ok(())
}
