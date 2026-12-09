use std::collections::BTreeMap;

use capsid_core::testing::Result;
use capsid_model::{
    NodeId, RequestId, Valid,
    cluster::Labels,
    drain::DrainRequest,
    time::UnixMillis,
    workload::{Spec, State, Workload},
};
use capsid_placement::{
    Candidate,
    node::{Capability, Scheduling},
};

use crate::{ControllerStore, testing};

fn labels(pairs: &[(&str, &str)]) -> Result<Labels> {
    Ok(Labels::try_from(
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<BTreeMap<_, _>>(),
    )?)
}

fn worker(labels: Labels, taints: Labels) -> Candidate {
    let mut report = testing::reporting(&[Capability::Execution]);
    report.scheduling = Some(Scheduling {
        labels,
        taints,
        public_egress: false,
        overhead_mib: 0,
        public_egress_mib: 0,
    });
    Candidate {
        node: report.id,
        report,
    }
}

fn deploy(store: &mut ControllerStore, placement: serde_json::Value) -> Result<Workload> {
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "agent", "kind": "system", "image": "mutable", "egress": "none",
        "placement": placement,
    }))?;
    Ok(store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?)
}

fn reconcile(store: &mut ControllerStore, candidates: &[Candidate]) -> Result<Workload> {
    let workload = store.find_workload("agent")?;
    store.reconcile_system(workload.id, candidates, UnixMillis::now())?;
    Ok(store.find_workload("agent")?)
}

fn nodes(workload: &Workload) -> Vec<NodeId> {
    let mut nodes: Vec<NodeId> = workload
        .replicas
        .iter()
        .filter(|replica| replica.state == State::Pending)
        .filter_map(|replica| replica.node)
        .collect();
    nodes.sort();
    nodes
}

#[test]
fn test_a_system_workload_runs_one_replica_on_each_covered_worker() -> Result {
    let mut store = testing::store()?;
    let workload = deploy(
        &mut store,
        serde_json::json!({"mode": "cluster", "labels": {"zone": "a"}}),
    )?;
    assert!(workload.system);
    assert!(workload.replicas.is_empty());

    let gpu = labels(&[("gpu", "yes")])?;
    let workers = [
        worker(labels(&[("zone", "a")])?, Labels::default()),
        worker(labels(&[("zone", "a")])?, Labels::default()),
        worker(labels(&[("zone", "b")])?, Labels::default()),
        worker(labels(&[("zone", "a")])?, gpu),
    ];
    let workload = reconcile(&mut store, &workers)?;
    let mut expected = vec![workers[0].node, workers[1].node];
    expected.sort();
    assert_eq!(nodes(&workload), expected);
    assert_eq!(workload.desired_replicas, 2);

    // A second pass finds every covered worker held.
    let again = reconcile(&mut store, &workers)?;
    assert_eq!(again.replicas.len(), 2);
    assert!(
        store
            .scale_workload("agent", RequestId::new(), 3, UnixMillis::now())
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_system_workload_tolerates_the_taints_it_names() -> Result {
    let mut store = testing::store()?;
    deploy(
        &mut store,
        serde_json::json!({"mode": "cluster", "tolerate": {"gpu": "yes"}}),
    )?;
    let workers = [
        worker(Labels::default(), Labels::default()),
        worker(Labels::default(), labels(&[("gpu", "yes")])?),
        worker(Labels::default(), labels(&[("gpu", "no")])?),
    ];
    let workload = reconcile(&mut store, &workers)?;
    let mut expected = vec![workers[0].node, workers[1].node];
    expected.sort();
    assert_eq!(nodes(&workload), expected);
    Ok(())
}

#[test]
fn test_system_replicas_follow_workers_but_stay_through_drains_and_outages() -> Result {
    let mut store = testing::store()?;
    deploy(
        &mut store,
        serde_json::json!({"mode": "cluster", "labels": {"zone": "a"}}),
    )?;
    let zone = labels(&[("zone", "a")])?;
    let mut workers = vec![
        worker(zone.clone(), Labels::default()),
        worker(zone.clone(), Labels::default()),
        worker(zone.clone(), Labels::default()),
        worker(zone, Labels::default()),
    ];
    let workload = reconcile(&mut store, &workers)?;
    assert_eq!(nodes(&workload).len(), 4);

    let draining = workers[0].node;
    store.drain_node(
        draining,
        DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 10_000,
        },
        UnixMillis::now(),
    )?;
    // The worker that loses its label gives up its replica; the one that
    // drains, the one out of reach, and the one forgotten after it went out
    // of reach differ.
    workers[1].report.scheduling = Some(Scheduling {
        labels: labels(&[("zone", "b")])?,
        taints: Labels::default(),
        public_egress: false,
        overhead_mib: 0,
        public_egress_mib: 0,
    });
    let unreachable = workers.remove(2).node;
    let forgotten = workers.remove(2).node;
    store.forget_worker(forgotten, RequestId::new(), UnixMillis::now())?;
    let workload = reconcile(&mut store, &workers)?;
    let kept = |node: NodeId| {
        workload
            .replicas
            .iter()
            .any(|replica| replica.node == Some(node) && replica.state == State::Pending)
    };
    assert!(kept(draining));
    assert!(!kept(workers[1].node));
    assert!(kept(unreachable));
    assert!(!kept(forgotten));
    assert_eq!(workload.desired_replicas, 0);
    Ok(())
}
