use capsid_core::testing::Result;
use capsid_model::{
    AttemptId, DesiredState, Instance, LedgerId, NodeId, RequestId, Valid,
    cluster::Labels,
    ledger::{self, LedgerReport, LedgerSettled, LedgerUse, Writer},
    time::UnixMillis,
    workload::{Handover, Spec, State, StopReason},
};

use crate::{
    ControllerStore, WorkerContact, testing,
    testing::sleepers::{NOW, bind_replica, service},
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
            deadline_at: NOW.after(60_000),
            answered: false,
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

    assert!(
        store
            .answer_handover(instance.id, instance.attempt, UnixMillis::now())?
            .answered
    );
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

#[test]
fn test_a_replica_that_never_answers_stops_at_its_deadline() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store, spec(60_000)?)?;
    let stop = retire(&mut store)?;
    assert!(store.stop_replica(instance.id, stop, NOW)?.is_none());
    assert!(
        store
            .stop_replica(instance.id, stop, NOW.after(59_999))?
            .is_none()
    );
    assert!(
        store
            .stop_replica(instance.id, stop, NOW.after(60_000))?
            .is_some()
    );
    Ok(())
}

#[test]
fn test_a_workload_without_a_handover_and_a_move_without_a_workload_stop_at_once() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store, spec(0)?)?;
    let stop = retire(&mut store)?;
    assert!(store.stop_replica(instance.id, stop, NOW)?.is_some());
    assert_eq!(store.find_instance(instance.id)?.handover, None);

    let mut other = testing::store()?;
    let (_, moving) = service(&mut other, spec(60_000)?)?;
    assert!(!other.hand_over(moving.id, StopReason::Move, NOW)?);
    assert!(
        store
            .answer_handover(instance.id, instance.attempt, UnixMillis::now())
            .is_err(),
        "a replica that was told of no stop answered"
    );
    other.answer_handover(moving.id, moving.attempt, UnixMillis::now())?;
    assert!(other.hand_over(moving.id, StopReason::Move, NOW)?);
    Ok(())
}

// Makes `instance` the holder of `ledger`'s claim, as its sequencer reports.
fn hold(store: &mut ControllerStore, ledger: LedgerId, instance: &Instance) -> Result {
    let contacts: Vec<WorkerContact> = (0..3)
        .map(|_| WorkerContact {
            node: NodeId::new(),
            online: true,
            silent_ms: 0,
            labels: Labels::default(),
            ingress: true,
        })
        .collect();
    store.assign_ledgers(NOW, &contacts)?;
    let assigned = store.find_ledger(ledger.to_string())?;
    let sequencer = assigned.sequencer.ok_or("the ledger has no sequencer")?;
    store.settle_ledgers(
        sequencer,
        &[LedgerSettled {
            ledger,
            generation: assigned.generation,
            end: 0,
        }],
        NOW,
    )?;
    let report = LedgerReport {
        sequence: 1,
        ledgers: vec![LedgerUse {
            ledger,
            generation: assigned.generation,
            first: 1,
            next: 2,
            epoch: 1,
            holder: Some(Writer::Attempt {
                instance: instance.id,
                attempt: instance.attempt,
            }),
            stored_bytes: 0,
            snapshots: Vec::new(),
            appends: 1,
            append_bytes: 0,
        }],
    };
    store.report_ledgers(sequencer, &report, NOW)?;
    Ok(())
}

#[test]
fn test_the_replica_that_holds_the_ledger_retires_after_the_others() -> Result {
    let mut store = testing::store()?;
    let spec = ledger::Spec {
        name: "kv".parse()?,
        max_mib: None,
        spread: None,
        keep_snapshots: None,
    };
    let ledger = store.create_ledger(RequestId::new(), Valid::create(spec)?, NOW)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "kv", "kind": "service", "image": "mutable", "egress": "none",
        "replicas": 2, "ledgers": [{"name": "kv", "access": "append"}],
        "disruption": {"ledger": "kv"},
    }))?;
    let workload = store.deploy_workload(RequestId::new(), Valid::create(spec)?, NOW)?;
    bind_replica(&mut store, &workload, 0)?;
    let second = bind_replica(&mut store, &workload, 1)?;
    hold(&mut store, ledger.id, &second)?;

    // Ordinal 1 would go first, as the highest, but it holds the claim.
    store.scale_workload("kv", RequestId::new(), 1, NOW)?;
    store.reconcile_workload(workload.id, NOW)?;
    let retiring: Vec<(u16, bool)> = store
        .find_workload("kv")?
        .replicas
        .iter()
        .map(|replica| {
            (
                replica.ordinal,
                matches!(replica.state, State::Retiring { .. }),
            )
        })
        .collect();
    assert_eq!(retiring, [(0, true), (1, false)]);
    Ok(())
}

#[test]
fn test_the_worker_hears_of_a_handover_in_a_new_command() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store, spec(60_000)?)?;
    let first = store
        .worker_command(instance.worker, None)?
        .ok_or("no command")?;
    let stop = retire(&mut store)?;
    assert!(store.stop_replica(instance.id, stop, NOW)?.is_none());
    let next = store
        .worker_command(instance.worker, Some(&first.receipt()?))?
        .ok_or("no command with the handover")?;
    assert_eq!(
        next.instance.handover.map(|handover| handover.reason),
        Some(StopReason::Retire)
    );
    Ok(())
}
