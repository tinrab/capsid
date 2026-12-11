use capsid_core::{Category, testing::Result};
use capsid_model::{
    IdempotentRequest, InstanceSpec, RequestId, Runtime,
    ledger::{Limits, MAX_ENTRY_BYTES, SnapshotRequest},
    time::UnixMillis,
};
use serde_json::{Value, json};

use crate::{
    controller::ledgers::*,
    testing::{self, new_instance, valid_name},
};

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
    let mut store = testing::store()?;
    let request = RequestId::new();
    let ledger = store.create_ledger(request, Valid::create(spec("tasks"))?)?;
    assert_eq!(
        store.create_ledger(request, Valid::create(spec("tasks"))?)?,
        ledger
    );
    assert!(matches!(
        store.create_ledger(request, Valid::create(spec("other"))?),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        store.create_ledger(RequestId::new(), Valid::create(spec("tasks"))?),
        Err(ref error) if error.category() == Category::Conflict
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
        Err(ref error) if error.is_not_found()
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
    let mut store = testing::store()?;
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
        Err(ref error) if error.category() == Category::Conflict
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
    assert_eq!(rest.entries, []);
    assert_eq!(rest.next, 3);
    Ok(())
}

#[test]
fn test_conditional_append_admits_exactly_one_writer_at_a_position() -> Result {
    let mut store = testing::store()?;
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
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(
        store.read_ledger(ledger, Query::default())?.entries.len(),
        1
    );
    Ok(())
}

#[test]
fn test_full_ledgers_reject_appends_without_partial_commits() -> Result {
    let mut store = testing::store()?;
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
        Err(ref error) if error.category() == Category::QuotaExceeded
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
    let mut store = testing::store()?;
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
        datasets: Vec::new(),
        tags: Default::default(),
        image_mib: 0,
        lifetime_ms: None,
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        ledgers: bindings,
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: valid_name(name),
        image: testing::image_id('0'),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
    }
}

fn binding(name: &str, access: Access) -> Binding {
    Binding {
        name: valid_name(name),
        access,
        ledger: None,
    }
}

#[test]
fn test_bound_ledgers_cannot_be_removed_and_missing_ledgers_cannot_be_bound() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?;
    assert!(matches!(
        store.create_instance(new_instance(
            RequestId::new(),
            bound_spec("missing", vec![binding("absent", Access::Read)])
        )),
        Err(ref error) if error.is_not_found()
    ));
    store.create_instance(new_instance(
        RequestId::new(),
        bound_spec("agent", vec![binding("tasks", Access::Read)]),
    ))?;
    assert!(matches!(
        store.remove_ledger("tasks", RequestId::new()),
        Err(ref error) if error.category() == Category::Conflict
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
    let mut store = testing::store()?;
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
        Err(ref error) if error.category() == Category::InvalidInput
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
        Err(ref error) if error.category() == Category::Conflict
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
fn test_an_accepted_append_signals_its_ledger_and_every_change_watch() -> Result {
    let mut store = testing::store()?;
    let tasks = store
        .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
        .id;
    let other = store
        .create_ledger(RequestId::new(), Valid::create(spec("other"))?)?
        .id;
    let commits = store.commits();
    let (appended, untouched) = (commits.ledger(tasks), commits.ledger(other));
    let mut changes = commits.changes();
    changes.mark_unchanged();
    store.append_ledger(
        tasks,
        Writer::Operator,
        &append(json!(1)),
        UnixMillis::from_ms(1),
    )?;
    assert!(appended.has_changed()?);
    assert!(!untouched.has_changed()?);
    assert!(changes.has_changed()?);
    Ok(())
}
