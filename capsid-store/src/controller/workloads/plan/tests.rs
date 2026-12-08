use std::collections::BTreeSet;

use capsid_database::StoreError;
use capsid_model::{
    NodeId,
    cluster::Labels,
    placement::{Rejection, Resource},
    workload::Expectation,
};
use capsid_placement::node::{Capability, Scheduling};
use serde_json::{Value, json};

use super::*;
use crate::{
    NewInstance,
    testing::{self, Result},
};

fn worker(memory_mib: u64) -> Candidate {
    let mut report = testing::reporting(&[Capability::Execution]);
    report.capacity.logical_cpus = 8;
    report.capacity.memory_total_mib = memory_mib;
    report.capacity.memory_available_mib = memory_mib;
    report.capacity.storage_total_bytes = 64 << 30;
    report.capacity.storage_available_bytes = 64 << 30;
    report.scheduling = Some(Scheduling {
        labels: Labels::default(),
        taints: Default::default(),
        public_egress: false,
        overhead_mib: 0,
        public_egress_mib: 0,
    });
    Candidate {
        node: report.id,
        report,
    }
}

fn service(fields: Value) -> Result<Valid<Spec>> {
    let mut spec = json!({
        "name": "web",
        "kind": "service",
        "image": "hello",
        "egress": "none",
        "placement": {"mode": "cluster"},
        "resources": {"memory_mib": 512},
    });
    if let (Some(spec), Some(fields)) = (spec.as_object_mut(), fields.as_object()) {
        spec.extend(fields.clone());
    }
    Ok(Valid::create(serde_json::from_value::<Spec>(spec)?)?)
}

#[test]
fn test_a_plan_for_a_new_service_spreads_its_replicas_and_writes_nothing() -> Result {
    let mut store = testing::store()?;
    let workers = [worker(4096), worker(4096)];
    let plan = store.plan_workload(
        service(json!({"replicas": 3}))?,
        Some(&workers),
        UnixMillis::now(),
    )?;
    assert_eq!(plan.action, Action::Create);
    assert_eq!(plan.generation, None);
    assert_eq!((plan.replicas_before, plan.replicas_after), (0, 3));
    assert!(plan.image_unresolved);
    assert!(
        plan.replicas
            .iter()
            .all(|replica| replica.change == Change::Launch && replica.blocked.is_none())
    );
    let used = plan
        .replicas
        .iter()
        .filter_map(|replica| replica.worker)
        .collect::<BTreeSet<NodeId>>();
    assert_eq!(used.len(), 2, "replicas of one service spread over workers");
    assert!(store.list_workloads()?.is_empty());
    Ok(())
}

#[test]
fn test_a_plan_says_why_each_worker_refuses_a_replica() -> Result {
    let mut store = testing::store()?;
    let workers = [worker(1024), worker(1024)];
    let plan = store.plan_workload(
        service(json!({"resources": {"memory_mib": 2048}}))?,
        Some(&workers),
        UnixMillis::now(),
    )?;
    let blocked = plan.replicas[0]
        .blocked
        .as_ref()
        .ok_or("the replica fits nowhere")?;
    assert!(blocked.reason.contains("lack unreserved memory"));
    assert_eq!(blocked.workers.len(), 2);
    assert!(blocked.workers.iter().all(|worker| worker.rejection
        == Rejection::Capacity {
            resource: Resource::Memory,
        }));
    assert_eq!(plan.replicas[0].worker, None);
    Ok(())
}

#[test]
fn test_a_plan_names_the_replicas_a_higher_priority_launch_would_preempt() -> Result {
    let mut store = testing::store()?;
    let workers = [worker(2048)];
    let batch = store.deploy_workload(
        RequestId::new(),
        service(json!({"name": "batch", "priority": 10}))?,
        UnixMillis::now(),
    )?;
    let mut spec = testing::small_spec("batch-0");
    spec.resources.memory_mib = 1280;
    spec.priority = 10.try_into()?;
    let victim = store
        .create_instance(NewInstance::new(batch.replicas[0].run_request, spec).scheduled(&workers))?
        .instance;
    store.observe_replica(
        batch.id,
        batch.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: victim.id,
        },
        UnixMillis::now(),
    )?;
    let plan = store.plan_workload(
        service(json!({"priority": 90, "resources": {"memory_mib": 1024}}))?,
        Some(&workers),
        UnixMillis::now(),
    )?;
    let replica = &plan.replicas[0];
    assert!(replica.blocked.is_some());
    assert_eq!(replica.worker, Some(workers[0].node));
    assert_eq!(replica.preempts, vec![victim.id]);
    let equal = store.plan_workload(
        service(json!({"priority": 10, "resources": {"memory_mib": 1024}}))?,
        Some(&workers),
        UnixMillis::now(),
    )?;
    assert!(equal.replicas[0].preempts.is_empty());
    assert_eq!(equal.replicas[0].worker, None);
    Ok(())
}

#[test]
fn test_a_plan_tells_an_update_from_a_scale_and_from_no_change() -> Result {
    let mut store = testing::store()?;
    let deployed =
        store.deploy_workload(RequestId::new(), service(json!({}))?, UnixMillis::now())?;
    let plan = |store: &mut ControllerStore, fields: Value| -> Result<DeployPlan> {
        Ok(store.plan_workload(service(fields)?, Some(&[]), UnixMillis::now())?)
    };

    let unchanged = plan(&mut store, json!({}))?;
    assert_eq!(unchanged.action, Action::Unchanged);
    assert_eq!(unchanged.generation, Some(deployed.generation));
    assert!(unchanged.changes.is_empty());

    let scaled = plan(&mut store, json!({"replicas": 2}))?;
    assert_eq!(scaled.action, Action::Scale);
    assert!(scaled.changes.is_empty());
    assert_eq!(
        scaled
            .replicas
            .iter()
            .map(|replica| replica.change)
            .collect::<Vec<_>>(),
        vec![Change::Launch, Change::Launch]
    );

    let updated = plan(&mut store, json!({"argv": ["serve"]}))?;
    assert_eq!(updated.action, Action::Update);
    assert_eq!(updated.changes, vec!["argv"]);
    assert_eq!(store.find_workload("web")?, deployed);
    Ok(())
}

#[test]
fn test_a_deploy_fails_when_the_workload_changed_since_its_plan() -> Result {
    let mut store = testing::store()?;
    let deploy = |store: &mut ControllerStore, spec, expect| {
        store.deploy_workload_expecting(RequestId::new(), spec, Some(expect), UnixMillis::now())
    };
    let created = deploy(&mut store, service(json!({}))?, Expectation::New)?;
    assert!(matches!(
        deploy(&mut store, service(json!({}))?, Expectation::New),
        Err(StoreError::Conflict(_))
    ));
    let seen = Expectation::Generation {
        generation: created.generation,
    };
    let scaled = deploy(&mut store, service(json!({"replicas": 2}))?, seen)?;
    assert_ne!(scaled.generation, created.generation);
    assert!(matches!(
        deploy(&mut store, service(json!({"replicas": 3}))?, seen),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn test_changed_paths_name_nested_fields_up_to_a_bound() {
    let before = json!({"argv": ["serve"], "resources": {"memory_mib": 128, "vcpus": 1}});
    let after = json!({
        "argv": ["serve"],
        "egress": "none",
        "resources": {"memory_mib": 256, "vcpus": 1},
    });
    assert_eq!(
        changed_paths(&before, &after),
        vec!["egress", "resources.memory_mib"]
    );
    let many = Value::Object(
        (0..100)
            .map(|field| (format!("f{field:03}"), json!(field)))
            .collect(),
    );
    let paths = changed_paths(&json!({}), &many);
    assert_eq!(paths.len(), MAX_CHANGES);
    assert_eq!(paths.last().map(String::as_str), Some("and 37 more"));
}
