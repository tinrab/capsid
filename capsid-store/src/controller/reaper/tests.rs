use std::net::Ipv4Addr;

use capsid_database::{StoreError, records};
use capsid_model::{
    Instance, ObservedState, OperationKind, ProjectId, RequestId, Valid,
    ledger::{Limits, Spec},
    private_network::NetworkSpec,
};

use super::*;
use crate::{
    NewInstance,
    testing::{self, Result, templates, valid_name},
};

const START: u64 = 1_000_000;

fn at(ms: u64) -> UnixMillis {
    UnixMillis::from_ms(START + ms)
}

fn removed(store: &mut ControllerStore, name: &str) -> Result<(Instance, RequestId)> {
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), testing::spec(name)))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let request = RequestId::new();
    store.request_operation(instance.id, request, OperationKind::Remove)?;
    store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
    Ok((store.find_instance(instance.id)?, request))
}

#[test]
fn test_a_removed_instance_stays_a_day_then_goes_with_its_operations() -> Result {
    let mut store = testing::store()?;
    let (instance, request) = removed(&mut store, "app")?;
    let operation = store.find_operation(instance.operation)?;
    assert_eq!(operation.request, request);
    assert_eq!(store.reap_removed(at(0))?, 0);
    assert_eq!(store.reap_removed(at(REMOVED_RETENTION_MS - 1))?, 0);
    assert_eq!(store.find_instance(instance.id)?.id, instance.id);
    assert!(store.reap_removed(at(REMOVED_RETENTION_MS))? >= 1);
    assert!(matches!(
        store.find_instance(instance.id),
        Err(StoreError::NotFound { .. })
    ));
    assert!(matches!(
        store.find_operation(operation.id),
        Err(StoreError::NotFound { .. })
    ));
    Ok(())
}

#[test]
fn test_a_live_instance_keeps_its_latest_operation() -> Result {
    let mut store = testing::store()?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), testing::spec("app")))?
        .instance;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let current = store.find_instance(instance.id)?.operation;
    store.reap_removed(at(0))?;
    store.reap_removed(at(2 * REMOVED_RETENTION_MS))?;
    store.find_operation(current)?;
    Ok(())
}

#[test]
fn test_a_template_keeps_its_removed_source_instance() -> Result {
    let mut store = testing::store()?;
    let (_, record) = templates::capture(&mut store)?;
    templates::ready(&mut store, &record)?;
    let source = store.find_instance("source")?;
    store.request_operation(source.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(source.id, source.attempt, ObservedState::Removed)?;
    store.reap_removed(at(0))?;
    store.reap_removed(at(2 * REMOVED_RETENTION_MS))?;
    assert_eq!(
        store.find_instance(source.id)?.observed,
        ObservedState::Removed
    );
    assert_eq!(store.find_template(record.id)?.id, record.id);
    Ok(())
}

#[test]
fn test_a_removed_ledger_is_deleted_after_a_day() -> Result {
    let mut store = testing::store()?;
    let spec = Spec {
        name: valid_name("tasks"),
        limits: Limits::default(),
    };
    let ledger = store.create_ledger(RequestId::new(), Valid::create(spec)?)?;
    store.remove_ledger(ledger.id, RequestId::new())?;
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
fn test_a_service_address_is_reused_only_after_its_network_is_deleted() -> Result {
    let mut store = testing::store()?;
    let network = |name: &str| -> Result<Valid<NetworkSpec>> {
        Ok(Valid::create(NetworkSpec {
            name: name.parse()?,
            services: vec!["db:5432".parse()?],
        })?)
    };
    let first = store.create_private_network(RequestId::new(), network("first")?)?;
    let address = first.services[0].address;
    assert_eq!(address, Ipv4Addr::new(198, 19, 0, 1));
    store.remove_private_network(first.id, RequestId::new())?;
    store.reap_removed(at(0))?;
    let second = store.create_private_network(RequestId::new(), network("second")?)?;
    assert_ne!(second.services[0].address, address);
    store.reap_removed(at(REMOVED_RETENTION_MS))?;
    let third = store.create_private_network(RequestId::new(), network("third")?)?;
    assert_eq!(third.services[0].address, address);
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
