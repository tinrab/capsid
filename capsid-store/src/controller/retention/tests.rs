use crate::testing::new_instance;
use capsid_authority::Authority;
use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{InstanceSpec, ObservedState, OperationKind, RequestId, restart::Origin};

use crate::{
    controller::{instances::request_in_transaction, retention::*},
    testing,
};

#[test]
fn test_collection_batches_rotate_between_owners_with_large_histories() -> Result {
    let mut store = testing::store()?;
    for name in ["one", "two"] {
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":name, "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/false"], "environment":{},
            "resources":capsid_model::Resources::default()
        }))?;
        let instance = store
            .create_instance(new_instance(RequestId::new(), spec))?
            .instance;
        for _ in 0..(HISTORY_CAPACITY + len_u64(COLLECTION_BATCH)) {
            let attempt = Attempt {
                id: AttemptId::new(),
                instance: instance.id,
                observed: ObservedState::Stopped { outcome: None },
            };
            store.connection.execute_unreplicated(
                "INSERT INTO attempt_history (id, instance, record) VALUES (?1, ?2, ?3)",
                params![attempt.id, instance.id, serde_json::to_string(&attempt)?],
            )?;
        }
    }
    let first = store.list_history_candidates(None)?;
    assert_eq!(first.len(), COLLECTION_BATCH);
    let second = store.list_history_candidates(Some(first[0].instance))?;
    assert_eq!(second.len(), COLLECTION_BATCH);
    assert_ne!(first[0].instance, second[0].instance);
    assert!(
        second
            .iter()
            .all(|attempt| attempt.instance == second[0].instance)
    );
    Ok(())
}

#[test]
fn test_collection_bounds_history_and_internal_receipts_without_forgetting_operator_replay()
-> Result {
    let directory = tempfile::tempdir()?;
    let path = StateRoot::new(directory.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"history", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/false"], "environment":{},
        "resources":capsid_model::Resources::default(), "restart":"on_failure"
    }))?;
    let creation = store.create_instance(new_instance(RequestId::new(), spec))?;
    let id = creation.instance.id;
    let stopped = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(17)),
    };
    let mut requests = Vec::new();
    for index in 0..HISTORY_CAPACITY {
        let instance = store.find_instance("history")?;
        store.observe_instance(id, instance.attempt, stopped.clone())?;
        let request = if index == 0 {
            RequestId::new()
        } else {
            RequestId::internal()
        };
        let tx = store.connection.write()?;
        let operation = request_in_transaction(
            &tx,
            None,
            id,
            request,
            OperationKind::Start,
            Origin::Policy { previous: &stopped },
        )?;
        tx.commit()?;
        requests.push(operation);
    }
    assert!(!store.history_has_capacity(id)?);
    let current = store.find_instance("history")?;
    store.observe_instance(id, current.attempt, stopped.clone())?;
    assert!(matches!(
        store.request_operation(id, RequestId::new(), OperationKind::Start),
        Err(ref error) if error.is_busy()
    ));
    let stop_request = RequestId::new();
    let stop = store.request_operation(id, stop_request, OperationKind::Stop)?;
    let candidates = store.list_history_candidates(None)?;
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].id, creation.instance.attempt);
    store.prune_attempt(&candidates[0])?;
    let expired = store
        .find_attempt("history", creation.instance.attempt)
        .err()
        .ok_or("expired attempt still present")?
        .to_string();
    assert!(expired.contains("does not belong") && expired.contains("is not retained"));
    // Free another slot, then collect a policy-generated operation as well.
    store.request_operation(id, RequestId::new(), OperationKind::Start)?;
    let old = store.list_history_candidates(None)?.remove(0);
    assert_eq!(old.id, requests[0].attempt.ok_or("missing attempt")?);
    store.prune_attempt(&old)?;
    let current = store.find_instance("history")?;
    store.observe_instance(id, current.attempt, stopped)?;
    store.request_operation(id, RequestId::new(), OperationKind::Start)?;
    let old = store.list_history_candidates(None)?.remove(0);
    assert_eq!(old.id, requests[1].attempt.ok_or("missing attempt")?);
    store.prune_attempt(&old)?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_instance("history")?.pruned_attempts, 3);
    assert!(store.find_operation(requests[0].id).is_ok());
    assert!(store.find_operation(requests[1].id).is_err());
    assert!(
        store
            .request_operation(id, requests[0].request, OperationKind::Stop)
            .is_err()
    );
    assert!(
        store
            .request_operation(id, requests[1].request, OperationKind::Stop)
            .is_err()
    );
    assert_eq!(
        store
            .request_operation(id, stop_request, OperationKind::Stop)?
            .id,
        stop.id
    );
    assert_eq!(
        store.find_instance("history")?.desired,
        capsid_model::DesiredState::Running
    );
    assert!(store.find_operation(creation.operation.id).is_ok());
    assert!(
        store
            .prune_attempt(&store.find_attempt("history", store.find_instance("history")?.attempt)?)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_current_attempt_lookup_uses_an_index() -> Result {
    let store = testing::store()?;
    let mut query = store
        .connection
        .prepare("EXPLAIN QUERY PLAN SELECT 1 FROM instances WHERE attempt = ?1")?;
    let plan = query
        .query_map([AttemptId::new().to_string()], |row| {
            row.get::<_, String>(3)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        plan.iter().any(|line| line.contains("SEARCH instances")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|line| line.contains("SCAN instances")),
        "{plan:?}"
    );
    Ok(())
}
