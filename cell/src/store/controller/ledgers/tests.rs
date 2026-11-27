use std::path::Path;

use cell_host::{Categorized, StateLayout};
use cell_model::{
    AttemptId, Category, IdempotentRequest, Instance, InstanceSpec, NodeId, OperationKind,
    RequestId, Runtime,
    ledger::{LeaseRequest, Limits, MAX_ENTRY_BYTES, SnapshotRequest},
    time::UnixMillis,
};

use super::*;
use crate::{
    error::Error,
    guest::{GuestCall, GuestOperation, GuestReply},
    store::{ControllerStore, NewInstance, StoreError},
    testing::{Result, valid_name},
};

fn conflicted<E: Categorized>(result: std::result::Result<LedgerReply, E>) -> bool {
    result.is_err_and(|error| error.category() == Category::Conflict)
}

fn spec(name: &str) -> Spec {
    Spec {
        name: valid_name(name),
        limits: Limits::default(),
    }
}

fn append(data: Value) -> AppendRequest {
    AppendRequest {
        request_id: RequestId::new(),
        data,
        expected_next: None,
        lease: None,
    }
}

#[test]
fn test_create_and_remove_replay_and_reject_reused_request_ids() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let request = RequestId::new();
    let ledger = store.create_ledger(request, Valid::create(spec("tasks"))?)?;
    assert_eq!(
        store.create_ledger(request, Valid::create(spec("tasks"))?)?,
        ledger
    );
    assert!(matches!(
        store.create_ledger(request, Valid::create(spec("other"))?),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.create_ledger(RequestId::new(), Valid::create(spec("tasks"))?),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.find_ledger("tasks")?, ledger);
    assert_eq!(store.find_ledger(ledger.id.to_string())?, ledger);

    let removal = IdempotentRequest {
        request_id: RequestId::new(),
    };
    let removed = store.remove_ledger("tasks", removal.request_id)?;
    assert_eq!(removed.state, State::Removed);
    assert_eq!(store.remove_ledger("tasks", removal.request_id)?, removed);
    assert!(matches!(
        store.find_ledger("tasks"),
        Err(StoreError::NotFound { .. })
    ));
    // The name is released; the identity is not reused.
    assert_ne!(
        store
            .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
            .id,
        ledger.id
    );
    Ok(())
}

#[test]
fn test_appends_are_dense_ordered_and_replay_their_original_index() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
        .id;
    let first = append(json!({"task": 1}));
    assert_eq!(
        store
            .append_ledger(ledger, Writer::Operator, &first, UnixMillis::from_ms(10))?
            .index,
        1
    );
    assert_eq!(
        store
            .append_ledger(
                ledger,
                Writer::Operator,
                &append(json!({"task": 2})),
                UnixMillis::from_ms(11)
            )?
            .index,
        2
    );
    // A retry after a lost response commits nothing new.
    assert_eq!(
        store
            .append_ledger(ledger, Writer::Operator, &first, UnixMillis::from_ms(12))?
            .index,
        1
    );
    let mut changed = first.clone();
    changed.data = json!({"task": 3});
    assert!(matches!(
        store.append_ledger(ledger, Writer::Operator, &changed, UnixMillis::from_ms(12)),
        Err(StoreError::Conflict(_))
    ));
    let page = store.read_ledger(ledger, Query::default())?;
    assert_eq!(
        page.entries
            .iter()
            .map(|entry| entry.index)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(page.entries[0].data, json!({"task": 1}));
    assert_eq!((page.next, page.tail), (3, 3));
    let rest = store.read_ledger(ledger, Query { from: 3, limit: 10 })?;
    assert!(rest.entries.is_empty());
    assert_eq!(rest.next, 3);
    Ok(())
}

#[test]
fn test_conditional_append_admits_exactly_one_writer_at_a_position() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("claims"))?)?
        .id;
    let mut first = append(json!({"claim": "a"}));
    first.expected_next = Some(1);
    let mut second = append(json!({"claim": "b"}));
    second.expected_next = Some(1);
    assert_eq!(
        store
            .append_ledger(ledger, Writer::Operator, &first, UnixMillis::from_ms(1))?
            .index,
        1
    );
    assert!(matches!(
        store.append_ledger(ledger, Writer::Operator, &second, UnixMillis::from_ms(1)),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store.read_ledger(ledger, Query::default())?.entries.len(),
        1
    );
    Ok(())
}

#[test]
fn test_full_ledgers_reject_appends_without_partial_commits() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(
            RequestId::new(),
            Valid::create(Spec {
                name: valid_name("small"),
                limits: Limits {
                    entries: 2,
                    bytes: Limits::default().bytes,
                },
            })?,
        )?
        .id;
    for value in 0..2 {
        store.append_ledger(
            ledger,
            Writer::Operator,
            &append(json!(value)),
            UnixMillis::from_ms(1),
        )?;
    }
    assert!(matches!(
        store.append_ledger(
            ledger,
            Writer::Operator,
            &append(json!(2)),
            UnixMillis::from_ms(1)
        ),
        Err(StoreError::QuotaExceeded(_))
    ));
    let oversized = append(json!("x".repeat(MAX_ENTRY_BYTES)));
    assert!(
        store
            .append_ledger(ledger, Writer::Operator, &oversized, UnixMillis::from_ms(1))
            .is_err()
    );
    let current = store.find_ledger("small")?;
    assert_eq!((current.next, current.entries()), (3, 2));
    Ok(())
}

#[test]
fn test_reads_are_bounded_and_resume_without_gaps() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("bulk"))?)?
        .id;
    for value in 0..300 {
        store.append_ledger(
            ledger,
            Writer::Operator,
            &append(json!(value)),
            UnixMillis::from_ms(1),
        )?;
    }
    let mut seen = Vec::new();
    let mut from = 1;
    loop {
        let page = store.read_ledger(ledger, Query { from, limit: 1000 })?;
        assert!(page.entries.len() <= MAX_READ_ENTRIES);
        if page.entries.is_empty() {
            break;
        }
        seen.extend(page.entries.iter().map(|entry| entry.index));
        from = page.next;
    }
    assert_eq!(seen, (1..=300).collect::<Vec<_>>());
    Ok(())
}

fn bound_spec(name: &str, bindings: Vec<Binding>) -> InstanceSpec {
    InstanceSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: bindings,
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: valid_name(name),
        image: crate::testing::image_id('0'),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
    }
}

fn binding(name: &str, access: Access) -> Binding {
    Binding {
        name: valid_name(name),
        access,
        ledger: None,
    }
}

fn guest(instance: &Instance, ledger: LedgerId, operation: LedgerOperation) -> GuestCall {
    GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation: GuestOperation::Ledger { ledger, operation },
    }
}

fn execute(
    store: &mut ControllerStore,
    node: Option<NodeId>,
    call: &GuestCall,
    now: u64,
) -> crate::error::Result<LedgerReply> {
    match crate::guest::execute(
        Path::new("/nonexistent"),
        store,
        node,
        call,
        UnixMillis::from_ms(now),
    ) {
        Ok(GuestReply::Ledger(reply)) => Ok(reply),
        Ok(_) => Err(Error::conflict("unexpected reply")),
        Err(error) => Err(error),
    }
}

#[test]
fn test_guests_append_as_their_current_attempt_within_their_binding() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let tasks = store
        .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
        .id;
    let results = store
        .create_ledger(RequestId::new(), Valid::create(spec("results"))?)?
        .id;
    let other = store
        .create_ledger(RequestId::new(), Valid::create(spec("other"))?)?
        .id;
    let instance = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            bound_spec(
                "agent",
                vec![
                    binding("tasks", Access::Read),
                    binding("results", Access::Append),
                ],
            ),
        ))?
        .instance;
    assert_eq!(instance.spec.ledgers[0].ledger, Some(tasks));

    let reply = execute(
        &mut store,
        None,
        &guest(
            &instance,
            results,
            LedgerOperation::Append(append(json!("done"))),
        ),
        5,
    )?;
    assert!(matches!(
        reply,
        LedgerReply::Appended(Appended { index: 1, .. })
    ));
    let page = store.read_ledger(results, Query::default())?;
    assert_eq!(
        page.entries[0].writer,
        Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt
        }
    );

    let denied = |result: crate::error::Result<LedgerReply>| {
        matches!(result, Err(Error::Store(StoreError::Denied(_))))
    };
    // A read binding cannot append, and an unbound ledger is invisible.
    assert!(denied(execute(
        &mut store,
        None,
        &guest(&instance, tasks, LedgerOperation::Append(append(json!(1)))),
        5,
    )));
    assert!(denied(execute(
        &mut store,
        None,
        &guest(
            &instance,
            other,
            LedgerOperation::Read {
                query: Query::default(),
                wait_ms: 0,
            }
        ),
        5
    )));
    assert!(matches!(
        execute(
            &mut store,
            None,
            &guest(
                &instance,
                tasks,
                LedgerOperation::Read {
                    query: Query::default(),
                    wait_ms: 0,
                }
            ),
            5
        )?,
        LedgerReply::Page(_)
    ));
    // The local worker cannot speak for a sandbox placed on another node.
    assert!(
        execute(
            &mut store,
            Some(NodeId::new()),
            &guest(
                &instance,
                results,
                LedgerOperation::Read {
                    query: Query::default(),
                    wait_ms: 0,
                }
            ),
            5,
        )
        .is_err_and(|error| error.category() == Category::Conflict)
    );
    Ok(())
}

#[test]
fn test_stale_and_stopped_attempts_cannot_append() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
        .id;
    let instance = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            bound_spec("agent", vec![binding("tasks", Access::Append)]),
        ))?
        .instance;
    let mut stale = guest(&instance, ledger, LedgerOperation::Append(append(json!(1))));
    stale.attempt = AttemptId::new();
    assert!(
        execute(&mut store, None, &stale, 5)
            .is_err_and(|error| error.category() == Category::Conflict)
    );
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(conflicted(execute(
        &mut store,
        None,
        &guest(&instance, ledger, LedgerOperation::Append(append(json!(2)))),
        5
    )));
    assert!(
        store
            .read_ledger(ledger, Query::default())?
            .entries
            .is_empty()
    );
    Ok(())
}

#[test]
fn test_bound_ledgers_cannot_be_removed_and_missing_ledgers_cannot_be_bound() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?;
    assert!(matches!(
        store.create_instance(NewInstance::new(
            RequestId::new(),
            bound_spec("missing", vec![binding("absent", Access::Read)])
        )),
        Err(StoreError::NotFound { .. })
    ));
    store.create_instance(NewInstance::new(
        RequestId::new(),
        bound_spec("agent", vec![binding("tasks", Access::Read)]),
    ))?;
    assert!(matches!(
        store.remove_ledger("tasks", RequestId::new()),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

fn snapshot_request(index: u64, data: Value) -> SnapshotRequest {
    SnapshotRequest {
        request_id: RequestId::new(),
        index,
        data,
        lease: None,
    }
}

#[test]
fn test_snapshots_truncate_covered_entries_and_readers_resume_from_them() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("events"))?)?
        .id;
    for value in 1..=5 {
        store.append_ledger(
            ledger,
            Writer::Operator,
            &append(json!(value)),
            UnixMillis::from_ms(1),
        )?;
    }
    assert!(matches!(
        store.snapshot_ledger(
            ledger,
            Writer::Operator,
            &snapshot_request(6, json!(0)),
            UnixMillis::from_ms(2)
        ),
        Err(StoreError::Invalid(_))
    ));
    let request = snapshot_request(3, json!({"sum": 6}));
    let snapshot =
        store.snapshot_ledger(ledger, Writer::Operator, &request, UnixMillis::from_ms(2))?;
    assert_eq!(
        store.snapshot_ledger(ledger, Writer::Operator, &request, UnixMillis::from_ms(3))?,
        snapshot
    );
    let current = store.find_ledger("events")?;
    assert_eq!((current.first, current.next, current.entries()), (4, 6, 2));

    // A reader behind the truncation point receives the snapshot, then the rest.
    let page = store.read_ledger(ledger, Query::default())?;
    assert_eq!(page.snapshot.as_ref().map(|value| value.index), Some(3));
    assert_eq!(
        page.entries
            .iter()
            .map(|entry| entry.index)
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    // A reader at or after the first retained entry receives no snapshot.
    assert!(
        store
            .read_ledger(ledger, Query { from: 4, limit: 10 })?
            .snapshot
            .is_none()
    );
    // Snapshots never move backwards, and indexes are never reused.
    assert!(matches!(
        store.snapshot_ledger(
            ledger,
            Writer::Operator,
            &snapshot_request(2, json!(0)),
            UnixMillis::from_ms(4)
        ),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .append_ledger(
                ledger,
                Writer::Operator,
                &append(json!(6)),
                UnixMillis::from_ms(5)
            )?
            .index,
        6
    );
    Ok(())
}

#[test]
fn test_a_lease_admits_only_its_holder_and_ends_with_the_holders_attempt() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("leader"))?)?
        .id;
    let first = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            bound_spec("first", vec![binding("leader", Access::Append)]),
        ))?
        .instance;
    let second = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            bound_spec("second", vec![binding("leader", Access::Append)]),
        ))?
        .instance;
    let lease = |ttl_ms| LeaseRequest {
        ttl_ms,
        release: false,
    };
    let LedgerReply::Lease(Some(held)) = execute(
        &mut store,
        None,
        &guest(&first, ledger, LedgerOperation::Lease(lease(1000))),
        10,
    )?
    else {
        return Err("lease was not granted".into());
    };
    // Another writer cannot take the lease or append without its token.
    assert!(conflicted(execute(
        &mut store,
        None,
        &guest(&second, ledger, LedgerOperation::Lease(lease(1000))),
        20
    )));
    assert!(conflicted(execute(
        &mut store,
        None,
        &guest(&second, ledger, LedgerOperation::Append(append(json!("x")))),
        20
    )));
    let mut owned = append(json!("leader write"));
    owned.lease = Some(held.token);
    execute(
        &mut store,
        None,
        &guest(&first, ledger, LedgerOperation::Append(owned)),
        30,
    )?;
    // Renewal keeps the token.
    let LedgerReply::Lease(Some(renewed)) = execute(
        &mut store,
        None,
        &guest(&first, ledger, LedgerOperation::Lease(lease(1000))),
        40,
    )?
    else {
        return Err("lease was not renewed".into());
    };
    assert_eq!(renewed.token, held.token);
    assert_eq!(renewed.expires_ms, 1040);

    // Stopping the holder's attempt voids its lease before expiry.
    store.request_operation(first.id, RequestId::new(), OperationKind::Stop)?;
    let LedgerReply::Lease(Some(taken)) = execute(
        &mut store,
        None,
        &guest(&second, ledger, LedgerOperation::Lease(lease(1000))),
        50,
    )?
    else {
        return Err("lease was not transferred".into());
    };
    assert_ne!(taken.token, held.token);
    // The former holder's token is rejected even through the operator path.
    let mut stale = append(json!("stale"));
    stale.lease = Some(held.token);
    assert!(matches!(
        store.append_ledger(ledger, Writer::Operator, &stale, UnixMillis::from_ms(60)),
        Err(StoreError::Conflict(_))
    ));
    // After expiry, unleased writes are admitted again.
    store.append_ledger(
        ledger,
        Writer::Operator,
        &append(json!("free")),
        UnixMillis::from_ms(2000),
    )?;
    Ok(())
}

#[test]
fn test_accepted_appends_signal_their_ledger_including_controller_events() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let tasks = store
        .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
        .id;
    let events = store
        .create_ledger(RequestId::new(), Valid::create(spec("events"))?)?
        .id;
    let commits = store.ledger_commits();
    let (mut appended, evented) = (commits.ledger(tasks), commits.ledger(events));
    store.append_ledger(
        tasks,
        Writer::Operator,
        &append(json!(1)),
        UnixMillis::from_ms(1),
    )?;
    assert!(appended.has_changed()?);
    assert!(!evented.has_changed()?);
    appended.mark_unchanged();
    // An event is written inside another transaction; it signals on commit.
    let tx = store.connection.write()?;
    record_event(&tx, "events", json!("rollout"), UnixMillis::from_ms(1))?;
    assert!(!evented.has_changed()?);
    tx.commit()?;
    assert!(evented.has_changed()?);
    assert!(!appended.has_changed()?);
    Ok(())
}
