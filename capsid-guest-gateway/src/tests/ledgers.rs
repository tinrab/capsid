use std::result;

use capsid_core::{Categorized, Category, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, InstanceSpec, LedgerId, NodeId, OperationKind, RequestId, Runtime, Valid,
    ledger::{
        self, Access, AppendRequest, Appended, Binding, LeaseRequest, LedgerOperation, LedgerReply,
        Limits, Query, Spec, Writer,
    },
    time::UnixMillis,
};
use capsid_store::{
    ControllerStore,
    testing::{self, new_instance, node, store, valid_name},
};
use serde_json::{Value, json};

use super::*;

fn conflicted<E: Categorized>(result: result::Result<LedgerReply, E>) -> bool {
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

fn guest(instance: &Instance, ledger: LedgerId, operation: LedgerOperation) -> GuestCall {
    GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation: GuestOperation::Ledger { ledger, operation },
    }
}

fn execute(
    store: &mut ControllerStore,
    node: NodeId,
    call: &GuestCall,
    now: u64,
) -> capsid_error::Result<LedgerReply> {
    match super::execute(
        &StateRoot::new("/nonexistent"),
        store,
        &Keyring::default(),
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
    let mut store = store()?;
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
        .create_instance(new_instance(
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
        node(),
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

    let denied = |result: capsid_error::Result<LedgerReply>| matches!(result, Err(Error::Store(ref error)) if error.category() == Category::PermissionDenied);
    // A read binding cannot append, and an unbound ledger is invisible.
    assert!(denied(execute(
        &mut store,
        node(),
        &guest(&instance, tasks, LedgerOperation::Append(append(json!(1)))),
        5,
    )));
    assert!(denied(execute(
        &mut store,
        node(),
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
            node(),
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
            NodeId::new(),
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
    let mut store = store()?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("tasks"))?)?
        .id;
    let instance = store
        .create_instance(new_instance(
            RequestId::new(),
            bound_spec("agent", vec![binding("tasks", Access::Append)]),
        ))?
        .instance;
    let mut stale = guest(&instance, ledger, LedgerOperation::Append(append(json!(1))));
    stale.attempt = AttemptId::new();
    assert!(
        execute(&mut store, node(), &stale, 5)
            .is_err_and(|error| error.category() == Category::Conflict)
    );
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(conflicted(execute(
        &mut store,
        node(),
        &guest(&instance, ledger, LedgerOperation::Append(append(json!(2)))),
        5
    )));
    assert_eq!(
        store.read_ledger(ledger, Query::default())?.entries,
        [] as [ledger::Entry; 0]
    );
    Ok(())
}

#[test]
fn test_a_lease_admits_only_its_holder_and_ends_with_the_holders_attempt() -> Result {
    let mut store = store()?;
    let ledger = store
        .create_ledger(RequestId::new(), Valid::create(spec("leader"))?)?
        .id;
    let first = store
        .create_instance(new_instance(
            RequestId::new(),
            bound_spec("first", vec![binding("leader", Access::Append)]),
        ))?
        .instance;
    let second = store
        .create_instance(new_instance(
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
        node(),
        &guest(&first, ledger, LedgerOperation::Lease(lease(1000))),
        10,
    )?
    else {
        return Err("lease was not granted".into());
    };
    // Another writer cannot take the lease or append without its token.
    assert!(conflicted(execute(
        &mut store,
        node(),
        &guest(&second, ledger, LedgerOperation::Lease(lease(1000))),
        20
    )));
    assert!(conflicted(execute(
        &mut store,
        node(),
        &guest(&second, ledger, LedgerOperation::Append(append(json!("x")))),
        20
    )));
    let mut owned = append(json!("leader write"));
    owned.lease = Some(held.token);
    execute(
        &mut store,
        node(),
        &guest(&first, ledger, LedgerOperation::Append(owned)),
        30,
    )?;
    // Renewal keeps the token.
    let LedgerReply::Lease(Some(renewed)) = execute(
        &mut store,
        node(),
        &guest(&first, ledger, LedgerOperation::Lease(lease(1000))),
        40,
    )?
    else {
        return Err("lease was not renewed".into());
    };
    assert_eq!(renewed.token, held.token);
    assert_eq!(renewed.expires_at, UnixMillis::from_ms(1040));

    // Stopping the holder's attempt voids its lease before expiry.
    store.request_operation(first.id, RequestId::new(), OperationKind::Stop)?;
    let LedgerReply::Lease(Some(taken)) = execute(
        &mut store,
        node(),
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
        Err(ref error) if error.category() == Category::Conflict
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
