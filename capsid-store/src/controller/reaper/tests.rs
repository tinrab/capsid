use capsid_core::testing::Result;
use capsid_database::records;
use capsid_model::{
    EgressId, Instance, ObservedState, OperationKind, ProjectId, RequestId, Valid, ledger::Spec,
};

use super::*;
use crate::testing::{self, new_instance, valid_name};

const START: u64 = 1_000_000;

fn at(ms: u64) -> UnixMillis {
    UnixMillis::from_ms(START + ms)
}

fn removed(store: &mut ControllerStore, name: &str) -> Result<(Instance, RequestId)> {
    let instance = store
        .create_instance(new_instance(RequestId::new(), testing::spec(name)))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    let request = RequestId::new();
    store.request_operation(
        instance.id,
        request,
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    Ok((store.find_instance(instance.id)?, request))
}

#[test]
fn test_a_removed_instance_stays_a_day_then_goes_with_its_operations() -> Result {
    let mut store = testing::store()?;
    let (instance, request) = removed(&mut store, "app")?;
    let operation = store.find_operation(instance.operation)?;
    assert_eq!(operation.request_id, request);
    assert_eq!(store.reap_removed(at(0))?, 0);
    assert_eq!(store.reap_removed(at(REMOVED_RETENTION_MS - 1))?, 0);
    assert_eq!(store.find_instance(instance.id)?.id, instance.id);
    assert!(store.reap_removed(at(REMOVED_RETENTION_MS))? >= 1);
    assert!(matches!(
        store.find_instance(instance.id),
        Err(ref error) if error.is_not_found()
    ));
    assert!(matches!(
        store.find_operation(operation.id),
        Err(ref error) if error.is_not_found()
    ));
    Ok(())
}

#[test]
fn test_a_live_instance_keeps_its_latest_operation() -> Result {
    let mut store = testing::store()?;
    let instance = store
        .create_instance(new_instance(RequestId::new(), testing::spec("app")))?
        .instance;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    let current = store.find_instance(instance.id)?.operation;
    store.reap_removed(at(0))?;
    store.reap_removed(at(2 * REMOVED_RETENTION_MS))?;
    store.find_operation(current)?;
    Ok(())
}

#[test]
fn test_a_removed_ledger_is_deleted_after_a_day() -> Result {
    let mut store = testing::store()?;
    let spec = Spec {
        name: valid_name("tasks"),
        max_mib: None,
        spread: None,
        keep_snapshots: None,
    };
    let ledger = store.create_ledger(RequestId::new(), Valid::create(spec)?, at(0))?;
    store.remove_ledger(ledger.id, RequestId::new(), at(0))?;
    let rows = |store: &ControllerStore| {
        records::count(
            &store.connection,
            "SELECT COUNT(*) FROM ledgers WHERE id = ?1",
            [ledger.id],
        )
    };
    store.reap_removed(at(0))?;
    assert_eq!(rows(&store)?, 1);
    store.reap_removed(at(REMOVED_RETENTION_MS))?;
    assert_eq!(rows(&store)?, 0);
    Ok(())
}

#[test]
fn test_reaping_uses_the_retention_from_when_the_removal_was_first_seen() -> Result {
    let mut store = testing::store()?;
    store.reap_removed(at(0))?;
    let (instance, _) = removed(&mut store, "late")?;
    store.reap_removed(at(REMOVED_RETENTION_MS / 2))?;
    store.reap_removed(at(REMOVED_RETENTION_MS))?;
    store.find_instance(instance.id)?;
    store.reap_removed(at(REMOVED_RETENTION_MS / 2 + REMOVED_RETENTION_MS))?;
    assert!(store.find_instance(instance.id).is_err());
    Ok(())
}

fn count(store: &ControllerStore, query: &str) -> Result<i64> {
    Ok(store.connection.query_row(query, [], |row| row.get(0))?)
}

#[test]
fn test_a_live_workload_keeps_its_newest_revisions_and_any_still_named() -> Result {
    let mut store = testing::store()?;
    let tx = store.connection.write()?;
    tx.execute(
        "INSERT INTO workloads (id, project, name, state, revision, record)
        VALUES ('w', ?1, 'api', 'running', 'rev-20', '{\"pinned\":\"rev-01\"}')",
        [ProjectId::DEFAULT],
    )?;
    for number in 1..=20 {
        let id = format!("rev-{number:02}");
        tx.execute(
            "INSERT INTO workload_revisions (id, workload, number, record) VALUES (?1, 'w', ?2, '{}')",
            params![id, number],
        )?;
        tx.execute(
            "INSERT INTO workload_sources (revision, state, record) VALUES (?1, 'ready', '{}')",
            [&id],
        )?;
    }
    tx.execute(
        "INSERT INTO workload_launches (request, workload, revision) VALUES ('l', 'w', 'rev-02')",
        [],
    )?;
    tx.execute(
        "INSERT INTO job_runs (id, workload, state, record)
        VALUES ('j', 'w', 'running', '{\"revision\":\"rev-03\"}')",
        [],
    )?;
    tx.commit()?;
    let reaped = store.reap_removed(at(0))?;
    let kept: Vec<String> = records::values(
        &store.connection,
        "SELECT id FROM workload_revisions ORDER BY number",
        [],
    )?;
    let expected: Vec<String> = [1, 2, 3]
        .into_iter()
        .chain(5..=20)
        .map(|number| format!("rev-{number:02}"))
        .collect();
    assert_eq!(kept, expected);
    assert_eq!(reaped, 1);
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM workload_sources WHERE revision = 'rev-04'"
        )?,
        0
    );
    assert_eq!(store.reap_removed(at(1))?, 0);
    Ok(())
}

#[test]
fn test_a_removed_job_group_member_leaves_its_live_group_after_a_day() -> Result {
    let mut store = testing::store()?;
    let tx = store.connection.write()?;
    tx.execute(
        "INSERT INTO job_groups (id, project, name, record) VALUES ('g', ?1, 'batch', '{}')",
        [ProjectId::DEFAULT],
    )?;
    tx.execute(
        "INSERT INTO workloads (id, project, name, state, revision, record)
        VALUES ('m', ?1, NULL, 'removed', 'r', '{}')",
        [ProjectId::DEFAULT],
    )?;
    tx.execute(
        "INSERT INTO job_group_members
            (workload, group_id, submission, queue_order, cancel_request, remove_request)
        VALUES ('m', 'g', 's', 1, 'c', 'x')",
        [],
    )?;
    tx.commit()?;
    assert_eq!(store.reap_removed(at(0))?, 0);
    assert_eq!(store.reap_removed(at(REMOVED_RETENTION_MS))?, 2);
    assert_eq!(count(&store, "SELECT COUNT(*) FROM job_group_members")?, 0);
    assert_eq!(count(&store, "SELECT COUNT(*) FROM workloads")?, 0);
    assert_eq!(count(&store, "SELECT COUNT(*) FROM job_groups")?, 1);
    Ok(())
}

#[test]
fn test_a_removed_network_entry_stays_while_a_pool_or_a_policy_names_it() -> Result {
    let mut store = testing::store()?;
    let [policy, route, idle] = [(); 3].map(|()| EgressId::new().to_string());
    let tx = store.connection.write()?;
    for id in [&policy, &route, &idle] {
        tx.execute(
            "INSERT INTO egress_catalog (id, project, name, revision) VALUES (?1, ?2, NULL, 1)",
            params![id, ProjectId::DEFAULT],
        )?;
    }

    tx.execute(
        "INSERT INTO egress_revisions (id, revision, record) VALUES (?1, 1, json_object(
            'definition', json_object('spec', json_object(
                'brokers', json_object('api', json_object('id', ?2, 'revision', 1))))))",
        [&policy, &route],
    )?;
    tx.execute(
        "INSERT INTO sandbox_pools (id, name, record, project) VALUES ('p', 'agents', json_object(
            'spec', json_object(
                'egress', json_object('restricted', json_object('id', ?1, 'revision', 1)))), ?2)",
        params![policy, ProjectId::DEFAULT],
    )?;
    tx.commit()?;
    let kept = |store: &ControllerStore| -> Result<Vec<String>> {
        Ok(records::values(
            &store.connection,
            "SELECT id FROM egress_catalog ORDER BY id",
            [],
        )?)
    };

    store.reap_removed(at(0))?;
    store.reap_removed(at(REMOVED_RETENTION_MS))?;
    let mut named = [policy, route];
    named.sort();
    assert_eq!(kept(&store)?, named);

    let tx = store.connection.write()?;
    tx.execute("DELETE FROM sandbox_pools", [])?;
    tx.commit()?;
    // The route goes once no policy names it any more.
    store.reap_removed(at(REMOVED_RETENTION_MS))?;
    store.reap_removed(at(REMOVED_RETENTION_MS))?;
    assert_eq!(kept(&store)?, [] as [String; 0]);
    Ok(())
}
