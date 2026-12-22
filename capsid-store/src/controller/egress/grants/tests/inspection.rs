use std::result;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_egress::{
    access::{BrokerRoute, Destination},
    grants::{Authorization, Issue, OperationFilter, OperationState, Outcome},
};
use capsid_host::StateRoot;
use capsid_model::{
    EgressPolicy, InstanceSpec, OperationKind, Valid, egress::Allowance, time::UnixMillis,
};

use crate::{
    controller::egress::grants::{
        inspection::operation_query,
        tests::{
            ControllerStore, Definition, EgressGrantId, Handle, Limits, RequestId, Scope, Usage,
            params, target,
        },
    },
    testing::{
        self,
        egress::{Fixture, fixture, fixture_with_requests},
        new_instance,
    },
};

#[test]
fn test_inspection_preserves_pins_balances_and_cleanup_ownership_after_revocation() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let Fixture {
        mut store,
        handle,
        grant,
        ..
    } = fixture(&Authority::isolated(&path)?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(id, &handle, 7, UnixMillis::from_ms(1100))?;
    store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1100))?;
    let before = store.find_egress_grant(grant.id)?;
    let inspection = store.inspect_egress_grant(grant.id, UnixMillis::from_ms(1100))?;
    assert_eq!(inspection.authorization, Authorization::Active);
    assert_eq!(
        inspection.remaining,
        Allowance {
            concurrent: 1,
            requests: 2,
            bytes: 13
        }
    );
    assert_eq!(inspection.open_operations.len(), 1);
    assert_eq!(
        inspection.open_operations[0].state,
        OperationState::Dispatched
    );
    let mut changed = inspection.policy.clone();
    changed.permissions[0].destination = Destination::authority("other.example.com:443", None)?;
    let replacement = store.put_egress(
        RequestId::new(),
        "agent",
        Some(grant.policy),
        Valid::create(Definition::Policy(changed.clone()))?,
        UnixMillis::from_ms(1),
    )?;
    store.remove_egress(
        RequestId::new(),
        replacement.reference,
        UnixMillis::from_ms(1),
    )?;
    let reused = store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Valid::create(Definition::Policy(changed))?,
        UnixMillis::from_ms(1),
    )?;
    assert_ne!(reused.reference.id, grant.policy.id);
    assert_eq!(
        store
            .inspect_egress_grant(grant.id, UnixMillis::from_ms(2100))?
            .authorization,
        Authorization::Expired
    );
    assert_eq!(
        store
            .inspect_egress_grant(grant.id, UnixMillis::from_ms(999))?
            .authorization,
        Authorization::ClockInvalid
    );
    assert_eq!(store.find_egress_grant(grant.id)?, before);
    store.request_operation(
        grant.scope.instance,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .inspect_egress_grant(grant.id, UnixMillis::from_ms(1100))?
            .authorization,
        Authorization::ExecutionChanged
    );
    store.revoke_egress_grant(RequestId::new(), grant.id, UnixMillis::from_ms(1200))?;
    let revoked = store.inspect_egress_grant(grant.id, UnixMillis::from_ms(1200))?;
    assert_eq!(revoked.authorization, Authorization::Revoked);
    assert_eq!(revoked.open_operations.len(), 1);
    assert_eq!(revoked.policy, inspection.policy);
    assert_eq!(revoked.remaining, inspection.remaining);
    store.close_egress_operation(id, &handle, Outcome::Uncertain)?;
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let closed = store.inspect_egress_grant(grant.id, UnixMillis::from_ms(2200))?;
    assert_eq!(closed.open_operations, []);
    assert_eq!(
        closed.remaining,
        Allowance {
            concurrent: 2,
            requests: 2,
            bytes: 13
        }
    );
    assert_eq!(closed.policy, inspection.policy);
    let page = store.list_egress_operations(grant.id, OperationFilter::Uncertain, None)?;
    assert_eq!(page.operations.len(), 1);
    assert_eq!(page.operations[0].id, id);
    assert!(page.next.is_none());
    Ok(())
}

#[test]
fn test_operation_pages_are_scoped_filtered_bounded_and_indexed() -> Result {
    let Fixture {
        mut store,
        handle,
        grant,
        ..
    } = fixture_with_requests(&Authority::ephemeral()?, 100)?;
    let mut ids = Vec::new();
    for index in 0..70 {
        let id = RequestId::new();
        ids.push(id.to_string());
        store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
        if index != 69 {
            store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1000))?;
            store.close_egress_operation(
                id,
                &handle,
                if index % 2 == 0 {
                    Outcome::Uncertain
                } else {
                    Outcome::Completed
                },
            )?;
        }
    }
    ids.sort();
    let first = store.list_egress_operations(grant.id, OperationFilter::All, None)?;
    assert_eq!(first.operations.len(), 64);
    let last = store
        .list_egress_operations(grant.id, OperationFilter::All, first.next)?
        .operations;
    assert_eq!(last.len(), 6);
    assert_eq!(
        first
            .operations
            .iter()
            .chain(last.iter())
            .map(|operation| operation.id.to_string())
            .collect::<Vec<_>>(),
        ids
    );
    let uncertain = store.list_egress_operations(grant.id, OperationFilter::Uncertain, None)?;
    assert_eq!(uncertain.operations.len(), 35);
    assert!(uncertain.next.is_none());
    let open = store.list_egress_operations(grant.id, OperationFilter::Open, None)?;
    assert_eq!(open.operations.len(), 1);
    assert_eq!(open.operations[0].state, OperationState::Admitted);
    let closed = store.list_egress_operations(grant.id, OperationFilter::Closed, None)?;
    assert_eq!(closed.operations.len(), 64);
    assert_eq!(
        store
            .list_egress_operations(grant.id, OperationFilter::Closed, closed.next)?
            .operations
            .len(),
        5
    );
    assert!(
        store
            .list_egress_operations(grant.id, OperationFilter::All, Some(RequestId::new()))
            .is_err()
    );
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(grant.policy),
        ..testing::spec("other")
    };
    let other = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    let foreign = store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                instance: other.id,
                attempt: other.attempt,
                ..grant.scope
            },
        },
        UnixMillis::from_ms(1000),
    )?;
    let foreign_handle = Handle {
        grant: foreign.id,
        scope: foreign.scope,
    };
    let cursor = RequestId::new();
    store.reserve_egress_operation(
        cursor,
        &foreign_handle,
        target()?,
        UnixMillis::from_ms(1000),
    )?;
    assert!(
        store
            .list_egress_operations(grant.id, OperationFilter::All, Some(cursor))
            .is_err()
    );
    assert!(
        store
            .list_egress_operations(EgressGrantId::new(), OperationFilter::All, None)
            .is_err()
    );
    for filter in [
        OperationFilter::All,
        OperationFilter::Open,
        OperationFilter::Closed,
        OperationFilter::Uncertain,
    ] {
        let mut query = store
            .connection
            .prepare(&format!("EXPLAIN QUERY PLAN {}", operation_query(filter)))?;
        let plan = query
            .query_map(params![grant.id, None::<RequestId>, 1], |row| {
                row.get::<_, String>(3)
            })?
            .collect::<result::Result<Vec<_>, _>>()?
            .join("\n");
        assert!(
            plan.contains("SEARCH egress_operations"),
            "{filter}: {plan}"
        );
        if filter != OperationFilter::Open {
            assert!(!plan.contains("USE TEMP B-TREE"), "{filter}: {plan}");
        }
    }
    Ok(())
}

#[test]
fn test_broker_inspection_uses_overall_balances_and_pinned_secret_metadata() -> Result {
    let root = tempfile::tempdir()?;
    let Fixture {
        mut store, grant, ..
    } = fixture(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = testing::keyring(&mut store)?;
    let secret = store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        None,
        b"provider-token",
        UnixMillis::now(),
    )?;
    let route = store.put_egress(
        RequestId::new(),
        "route",
        None,
        Valid::create(Definition::Broker(BrokerRoute {
            upstream: Destination::authority("api.example.com:443", None)?,
            methods: vec!["POST".into()],
            paths: vec!["/v1/messages".into()],
            secret: secret.reference,
            credential_header: "authorization".into(),
            credential_prefix: "Bearer ".into(),
            request_headers: Vec::new(),
            response_headers: Vec::new(),
            limits: Limits {
                concurrent: 64,
                requests: 100,
                bytes: 1024,
                lifetime_seconds: 1,
                idle_seconds: 1,
            },
        }))?,
        UnixMillis::from_ms(1),
    )?;
    let Definition::Policy(mut policy) = store.find_egress_revision(grant.policy)?.definition
    else {
        return Err("not a policy".into());
    };
    policy.brokers.insert("api".into(), route.reference);
    let selected = store.put_egress(
        RequestId::new(),
        "with-api",
        None,
        Valid::create(Definition::Policy(policy))?,
        UnixMillis::from_ms(1),
    )?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(selected.reference),
        ..testing::spec("with-api")
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    let issued = store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                instance: instance.id,
                attempt: instance.attempt,
                ..grant.scope
            },
        },
        UnixMillis::from_ms(1000),
    )?;
    let handle = Handle {
        grant: issued.id,
        scope: issued.scope,
    };
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(id, &handle, 7, UnixMillis::from_ms(1000))?;
    store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        Some(secret.reference),
        b"rotated-provider-token",
        UnixMillis::now(),
    )?;
    let details = store.inspect_egress_grant(handle.grant, UnixMillis::from_ms(1000))?;
    assert_eq!(
        details.brokers["api"].remaining,
        Allowance {
            concurrent: 1,
            requests: 2,
            bytes: 13
        }
    );
    assert_eq!(details.brokers["api"].route.secret, secret.reference);
    assert_eq!(details.brokers["api"].reference, route.reference);
    assert_eq!(details.brokers["api"].usage, Usage::default());
    let json = serde_json::to_string(&details)?;
    assert!(!json.contains("provider-token"));
    Ok(())
}
