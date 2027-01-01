use capsid_core::testing::Result;
use capsid_model::{
    AttemptId, DesiredState, RequestId,
    time::UnixMillis,
    workload::{Handover, HandoverStage, Spec, State, StopReason},
};

use crate::{
    ControllerStore, testing,
    testing::sleepers::{NOW, service},
};

fn spec(handover_ms: u64) -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": "db", "kind": "service", "image": "mutable", "egress": "none",
        "replicas": 1, "disruption": {"handover_ms": handover_ms},
    }))?)
}

// Scales `db` to nothing and returns the request that stops its replica.
fn retire(store: &mut ControllerStore) -> Result<RequestId> {
    let workload = store.find_workload("db")?;
    store.scale_workload("db", RequestId::new(), 0, NOW)?;
    store.reconcile_workload(workload.id, NOW)?;
    match store.find_workload("db")?.replicas[0].state {
        State::Retiring { stop, .. } => Ok(stop),
        ref other => Err(format!("the replica is {other:?}, not retiring").into()),
    }
}

#[test]
fn test_a_retired_replica_stops_once_its_attempt_answers() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store, spec(60_000)?)?;
    let stop = retire(&mut store)?;
    assert!(store.stop_replica(instance.id, stop, NOW)?.is_none());
    let told = store.find_instance(instance.id)?;
    assert_eq!(
        told.handover,
        Some(Handover {
            reason: StopReason::Retire,
            stage: HandoverStage::Told,
            deadline_at: NOW.after(60_000),
        })
    );
    assert_eq!(told.desired, DesiredState::Running);
    // Asking again waits on the same handover.
    assert!(
        store
            .stop_replica(instance.id, stop, NOW.after(1_000))?
            .is_none()
    );
    assert!(
        store
            .answer_handover(instance.id, AttemptId::new(), UnixMillis::now())
            .is_err(),
        "another attempt answered"
    );

    let answered = store.answer_handover(instance.id, instance.attempt, UnixMillis::now())?;
    assert_eq!(answered.stage, HandoverStage::Answered);
    assert!(
        store
            .stop_replica(instance.id, stop, NOW.after(1_000))?
            .is_some()
    );
    assert_eq!(
        store.find_instance(instance.id)?.desired,
        DesiredState::Stopped
    );
    Ok(())
}
