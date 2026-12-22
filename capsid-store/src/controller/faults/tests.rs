use std::collections::BTreeSet;

use capsid_core::{Category, testing::Result};
use capsid_model::{
    NodeId, RequestId, Valid,
    cluster::Labels,
    event::{Detail, Kind as EventKind},
    fault::{EndReason, InstanceAction, Spec, State},
    ledger::{LedgerSettled, SegmentReason, Spec as LedgerSpec},
    workload::Spec as WorkloadSpec,
};

use crate::{
    ControllerStore, EventFilter, WorkerContact,
    controller::{faults::*, ledgers::ledger_routes},
    scope::Scope,
    testing::{
        self,
        sleepers::{NOW, service},
        valid_name,
    },
};

fn workload(name: &str) -> Result<WorkloadSpec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": name, "kind": "service", "image": "mutable", "egress": "none", "replicas": 1,
    }))?)
}

fn fault(value: serde_json::Value) -> Result<Valid<Spec>> {
    Ok(Valid::create(serde_json::from_value(value)?)?)
}

fn create(store: &mut ControllerStore, value: serde_json::Value) -> Result<Fault> {
    Ok(store.create_fault(RequestId::new(), fault(value)?, NOW)?)
}

// A ledger with three replicas, settled at its first generation.
fn ledger(store: &mut ControllerStore) -> Result<Ledger> {
    let spec = LedgerSpec {
        name: valid_name("log"),
        max_mib: None,
        spread: None,
        keep_snapshots: None,
    };
    let ledger = store.create_ledger(RequestId::new(), Valid::create(spec)?, NOW)?;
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
    let assigned = store.find_ledger(ledger.id)?;
    store.settle_ledgers(
        assigned.sequencer.ok_or("no sequencer")?,
        &[LedgerSettled {
            ledger: ledger.id,
            generation: assigned.generation,
            end: 0,
        }],
        NOW,
    )?;
    Ok(store.find_ledger(ledger.id)?)
}

#[test]
fn test_a_pause_marks_its_instance_until_it_expires() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store, workload("db")?)?;
    let spec =
        serde_json::json!({"kind": "pause", "instance": "workload/db/0", "duration_ms": 5_000});
    let request = RequestId::new();
    let paused = store.create_fault(request, fault(spec.clone())?, NOW)?;
    assert_eq!(
        store.create_fault(request, fault(spec.clone())?, NOW)?,
        paused
    );
    assert_eq!(paused.ends_at, NOW.after(5_000));
    let marked = store.find_instance(instance.id)?.fault.ok_or("no fault")?;
    assert_eq!(
        (marked.fault, marked.action),
        (paused.id, InstanceAction::Pause)
    );
    assert!(matches!(
        store.create_fault(RequestId::new(), fault(spec)?, NOW),
        Err(ref error) if error.category() == Category::Conflict
    ));

    assert_eq!(store.end_faults(NOW.after(4_999))?, Vec::<Fault>::new());
    let ended = store.end_faults(NOW.after(5_000))?;
    assert_eq!(ended.len(), 1);
    assert!(matches!(
        ended[0].state,
        State::Ended {
            reason: EndReason::Expired,
            ..
        }
    ));
    assert_eq!(store.find_instance(instance.id)?.fault, None);
    let events = store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![EventKind::Fault],
        name: None,
        limit: 10,
    })?;
    let states: Vec<&str> = events
        .events
        .iter()
        .map(|event| event.state.as_str())
        .collect();
    assert_eq!(states, ["active", "expired"]);
    Ok(())
}

#[test]
fn test_a_removed_kill_clears_its_instance_and_names_its_attempt() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store, workload("db")?)?;
    let kill = create(
        &mut store,
        serde_json::json!({"kind": "kill", "instance": instance.id, "duration_ms": 60_000}),
    )?;
    let marked = store.find_instance(instance.id)?.fault.ok_or("no fault")?;
    assert_eq!(
        marked.action,
        InstanceAction::Kill {
            attempt: instance.attempt
        }
    );

    let removed = store.remove_fault(kill.id, NOW.after(1_000))?;
    assert!(matches!(
        removed.state,
        State::Ended {
            reason: EndReason::Removed,
            ..
        }
    ));
    assert_eq!(store.remove_fault(kill.id, NOW.after(2_000))?, removed);
    assert_eq!(store.find_instance(instance.id)?.fault, None);
    assert_eq!(store.list_faults()?, vec![removed.clone()]);
    // Ended faults are forgotten after a day.
    store.end_faults(NOW.after(DAY_MS + 2_000))?;
    assert_eq!(store.list_faults()?, Vec::<Fault>::new());
    Ok(())
}

#[test]
fn test_a_partition_reaches_the_workers_of_either_side() -> Result {
    let mut store = testing::store()?;
    let (_, a) = service(&mut store, workload("a")?)?;
    let (_, b) = service(&mut store, workload("b")?)?;
    assert!(matches!(
        store.create_fault(
            RequestId::new(),
            fault(serde_json::json!({
                "kind": "partition", "between": ["workload/a"], "and": ["workload/a/0"],
                "duration_ms": 1_000,
            }))?,
            NOW,
        ),
        Err(ref error) if error.category() == Category::InvalidInput
    ));

    let delay = create(
        &mut store,
        serde_json::json!({
            "kind": "delay", "between": ["workload/a"], "and": ["workload/b/0"], "ms": 200,
            "duration_ms": 1_000,
        }),
    )?;
    let tx = store.connection.write()?;
    let reached = call_faults(&tx, &BTreeSet::from([b.id]))?;
    assert_eq!(
        reached,
        vec![CallFault {
            fault: delay.id,
            ends_at: NOW.after(1_000),
            between: BTreeSet::from([a.id]),
            and: BTreeSet::from([b.id]),
            delay_ms: Some(200),
        }]
    );
    assert_eq!(call_faults(&tx, &BTreeSet::new())?, Vec::<CallFault>::new());
    Ok(())
}

#[test]
fn test_a_ledger_move_gives_its_next_replica_a_new_generation() -> Result {
    let mut store = testing::store()?;
    let before = ledger(&mut store)?;
    let moved = create(
        &mut store,
        serde_json::json!({"kind": "ledger_move", "ledger": "log", "duration_ms": 1_000}),
    )?;
    assert!(matches!(
        moved.state,
        State::Ended {
            reason: EndReason::Done,
            ..
        }
    ));
    let after = store.find_ledger(before.id)?;
    assert_eq!(after.generation, before.generation + 1);
    assert_eq!(after.sequencer, Some(before.replicas[1]));
    assert_eq!(
        after.replicas.iter().collect::<BTreeSet<_>>(),
        before.replicas.iter().collect()
    );
    let events = store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![EventKind::Ledger],
        name: None,
        limit: 10,
    })?;
    assert!(events.events.iter().any(|event| matches!(
        event.details[..],
        [Detail::SegmentMoved {
            reason: SegmentReason::Fault,
            ..
        }]
    )));
    // Not again until the new sequencer settles.
    assert!(matches!(
        store.create_fault(
            RequestId::new(),
            fault(serde_json::json!({"kind": "ledger_move", "ledger": "log", "duration_ms": 1_000}))?,
            NOW,
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_a_replica_fault_rides_in_the_ledger_route() -> Result {
    let mut store = testing::store()?;
    let log = ledger(&mut store)?;
    let sequencer = log.sequencer.ok_or("no sequencer")?;
    let replica = log.replicas[1];
    assert!(matches!(
        store.create_fault(
            RequestId::new(),
            fault(serde_json::json!({
                "kind": "ledger_replica", "ledger": "log", "node": sequencer, "duration_ms": 1_000,
            }))?,
            NOW,
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));

    let skipped = create(
        &mut store,
        serde_json::json!({
            "kind": "ledger_replica", "ledger": "log", "node": replica, "duration_ms": 1_000,
        }),
    )?;
    {
        let tx = store.connection.write()?;
        let (routes, _) = ledger_routes(&tx, sequencer)?;
        assert_eq!(
            routes[0].faults,
            vec![ReplicaFault {
                fault: skipped.id,
                ends_at: NOW.after(1_000),
                node: replica,
                delay_ms: None,
            }]
        );
    }

    store.remove_fault(skipped.id, NOW)?;
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, sequencer)?;
    assert_eq!(routes[0].faults, Vec::<ReplicaFault>::new());
    Ok(())
}
