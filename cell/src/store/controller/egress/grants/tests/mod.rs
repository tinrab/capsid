mod inspection;

use std::{fs, path::Path};

use cell_egress::{
    access::{Destination, Operation, Permission},
    grants::{Issue, OperationState, Outcome},
};
use cell_host::StateLayout;
use cell_model::{EgressPolicy, InstanceSpec, NodeId, Valid};

use super::*;
use crate::{
    store::NewInstance,
    testing::{self, Result},
};

struct Fixture {
    store: ControllerStore,
    grant: Grant,
    handle: Handle,
    issue: Issue,
}

fn fixture(path: &Path) -> Result<Fixture> {
    fixture_with_requests(path, 3)
}

fn fixture_with_requests(path: &Path, requests: u64) -> Result<Fixture> {
    let mut store = ControllerStore::open(path)?;
    let policy = store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Valid::create(Definition::Policy(Policy {
            permissions: vec![Permission {
                destination: Destination::authority("example.com:443", None)?,
                operation: Operation::Connect,
            }],
            brokers: Default::default(),
            limits: Limits {
                concurrent: 2,
                requests,
                bytes: 20,
                lifetime_seconds: 1,
                idle_seconds: 1,
            },
        }))?,
    )?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(policy.reference),
        ..testing::spec("agent")
    };
    let creation = store.create_instance(NewInstance::new(RequestId::new(), spec))?;
    let issue = Issue {
        request_id: RequestId::new(),
        scope: Scope {
            cluster: None,
            node: NodeId::new(),
            instance: creation.instance.id,
            attempt: creation.instance.attempt,
        },
    };
    let grant = store.issue_egress_grant(issue.clone(), 1000)?;
    let handle = Handle {
        grant: grant.id,
        scope: grant.scope.clone(),
    };
    Ok(Fixture {
        store,
        grant,
        handle,
        issue,
    })
}

fn target() -> Result<Target> {
    Ok(Target::Proxy {
        destination: Destination::authority("example.com:443", None)?,
        operation: Operation::Connect,
    })
}

// The gateway keeps cleaning up after a revocation; see
// `cell_egress::gateway` for the gateway side of this contract.
#[test]
fn test_revoked_grant_accepts_cleanup_without_restoring_allowances() -> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    let target = target()?;
    store.reserve_egress_operation(id, &handle, target.clone(), 1000)?;
    store.reserve_egress_bytes(id, &handle, 7, 1000)?;
    store.dispatch_egress_operation(id, &handle, 1000)?;
    store.revoke_egress_grant(RequestId::new(), grant.id, 1000)?;
    assert!(store.egress_request(&handle, Action::Check, 1000).is_err());
    let response = store.egress_request(&handle, Action::Cancel { id, target }, 1000)?;
    assert!(matches!(
        response.reply,
        Reply::Reservation(Reservation {
            state: OperationState::Closed { .. },
            ..
        })
    ));
    let retained = store.find_egress_grant(grant.id)?;
    assert_eq!(
        retained.usage,
        Usage {
            requests: 1,
            bytes: 7,
            active: 0
        }
    );
    assert!(matches!(retained.state, State::Revoked { .. }));
    Ok(())
}

#[test]
fn test_exhausted_allowance_is_distinct_from_pending_cleanup_and_does_not_add_charges() -> Result {
    let Fixture {
        mut store, handle, ..
    } = fixture(Path::new(":memory:"))?;
    let first = RequestId::new();
    store.reserve_egress_operation(first, &handle, target()?, 1000)?;
    store.reserve_egress_operation(RequestId::new(), &handle, target()?, 1000)?;
    assert!(matches!(
        store.reserve_egress_operation(RequestId::new(), &handle, target()?, 1000),
        Err(StoreError::QuotaExceeded(_))
    ));
    assert!(matches!(
        store.reserve_egress_bytes(first, &handle, 21, 1000),
        Err(StoreError::QuotaExceeded(_))
    ));
    assert_eq!(
        store.find_egress_grant(handle.grant)?.usage,
        Usage {
            requests: 2,
            active: 2,
            bytes: 0
        }
    );
    Ok(())
}

#[test]
fn test_confirmed_termination_before_issuance_survives_reopen_and_fences_late_launch() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let Fixture {
        mut store, grant, ..
    } = fixture(&path)?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(grant.policy),
        ..testing::spec("late-grant")
    };
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let owner = Scope {
        instance: instance.id,
        attempt: instance.attempt,
        ..grant.scope
    };
    store.confirm_egress_termination(&owner, 1000)?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    store.confirm_egress_termination(&owner, 1100)?;
    assert!(store.ensure_egress_grant(owner.clone(), 1100).is_err());
    assert!(
        store
            .issue_egress_grant(
                Issue {
                    request_id: RequestId::new(),
                    scope: owner.clone()
                },
                1100
            )
            .is_err()
    );
    assert!(store.get_attempt_egress_grant(owner.attempt)?.is_none());
    Ok(())
}

#[test]
fn test_recovering_an_attempt_preserves_allowances_and_checks_its_actual_owner() -> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, 1000)?;
    store.reserve_egress_bytes(id, &handle, 7, 1100)?;
    let recovered = store.ensure_egress_grant(handle.scope.clone(), 2100)?;
    assert_eq!(recovered.id, grant.id);
    assert_eq!(recovered.usage.bytes, 7);
    assert_eq!(recovered.usage.active, 1);
    assert_eq!(recovered.deadline_ms, grant.deadline_ms);
    let mut forged = handle.scope.clone();
    forged.node = NodeId::new();
    assert!(store.ensure_egress_grant(forged, 2100).is_err());
    Ok(())
}

#[test]
fn test_termination_proof_fences_late_work_and_preserves_uncertain_dispatch() -> Result {
    let Fixture {
        mut store, handle, ..
    } = fixture(Path::new(":memory:"))?;
    let admitted = RequestId::new();
    let dispatched = RequestId::new();
    store.reserve_egress_operation(admitted, &handle, target()?, 1000)?;
    store.reserve_egress_operation(dispatched, &handle, target()?, 1000)?;
    store.reserve_egress_bytes(dispatched, &handle, 7, 1100)?;
    store.dispatch_egress_operation(dispatched, &handle, 1100)?;
    let mut forged = handle.scope.clone();
    forged.node = NodeId::new();
    assert!(store.confirm_egress_termination(&forged, 2500).is_err());
    store.confirm_egress_termination(&handle.scope, 2500)?;
    store.confirm_egress_termination(&handle.scope, 2600)?;
    let grant = store.find_egress_grant(handle.grant)?;
    assert!(matches!(grant.state, State::Revoked { .. }));
    assert_eq!(
        grant.usage,
        Usage {
            active: 0,
            requests: 2,
            bytes: 7
        }
    );
    assert_eq!(
        store
            .close_egress_operation(admitted, &handle, Outcome::Cancelled)?
            .state,
        OperationState::Closed {
            outcome: Outcome::Cancelled
        }
    );
    assert_eq!(
        store
            .close_egress_operation(dispatched, &handle, Outcome::Uncertain)?
            .state,
        OperationState::Closed {
            outcome: Outcome::Uncertain
        }
    );
    assert!(
        store
            .close_egress_operation(dispatched, &handle, Outcome::Completed)
            .is_err()
    );
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, target()?, 2600)
            .is_err()
    );
    assert!(
        store
            .renew_egress_grant(RequestId::new(), &handle, 2600)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_issuance_and_renewal_replays_return_present_authority_without_replenishing_usage() -> Result
{
    let Fixture {
        mut store,
        grant,
        handle,
        issue,
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, 1000)?;
    store.reserve_egress_bytes(id, &handle, 7, 1100)?;
    let renew = RequestId::new();
    let renewed = store.renew_egress_grant(renew, &handle, 1500)?;
    assert_eq!(renewed.deadline_ms, 2500);
    assert_eq!(
        renewed.usage,
        Usage {
            requests: 1,
            bytes: 7,
            active: 1
        }
    );
    assert_eq!(store.renew_egress_grant(renew, &handle, 1700)?, renewed);
    assert_eq!(store.issue_egress_grant(issue.clone(), 1700)?, renewed);
    // Renewal authorizes future operations, not an unbounded lifetime for this one.
    assert!(store.reserve_egress_bytes(id, &handle, 8, 2000).is_err());
    let revoked = store.revoke_egress_grant(RequestId::new(), grant.id, 1800)?;
    assert_eq!(revoked.usage.active, 1);
    assert_eq!(store.issue_egress_grant(issue, 1900)?, revoked);
    assert_eq!(store.renew_egress_grant(renew, &handle, 1900)?, revoked);
    assert!(
        store
            .renew_egress_grant(RequestId::new(), &handle, 1900)
            .is_err()
    );
    assert!(store.reserve_egress_bytes(id, &handle, 8, 1900).is_err());
    store.close_egress_operation(id, &handle, Outcome::Cancelled)?;
    assert_eq!(
        store.find_egress_grant(grant.id)?.usage,
        Usage {
            requests: 1,
            bytes: 7,
            active: 0
        }
    );
    Ok(())
}

#[test]
fn test_request_and_byte_admission_are_atomic_and_only_cleanup_releases_concurrency() -> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let a = RequestId::new();
    let b = RequestId::new();
    let c = RequestId::new();
    store.reserve_egress_operation(a, &handle, target()?, 1000)?;
    store.reserve_egress_operation(b, &handle, target()?, 1000)?;
    assert!(
        store
            .reserve_egress_operation(c, &handle, target()?, 1000)
            .is_err()
    );
    let charged = store.reserve_egress_bytes(a, &handle, 15, 1100)?;
    assert_eq!(store.reserve_egress_bytes(a, &handle, 15, 1100)?, charged);
    assert!(store.reserve_egress_bytes(b, &handle, 6, 1100).is_err());
    assert_eq!(
        store.find_egress_grant(grant.id)?.usage,
        Usage {
            requests: 2,
            bytes: 15,
            active: 2
        }
    );
    store.close_egress_operation(a, &handle, Outcome::Cancelled)?;
    store.reserve_egress_operation(c, &handle, target()?, 1200)?;
    store.close_egress_operation(b, &handle, Outcome::Cancelled)?;
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, target()?, 1200)
            .is_err()
    );
    assert_eq!(
        store.find_egress_grant(grant.id)?.usage,
        Usage {
            requests: 3,
            bytes: 15,
            active: 1
        }
    );
    Ok(())
}

#[test]
fn test_partial_credit_replays_preserve_the_last_available_bytes_without_resetting_allowance()
-> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, 1000)?;
    let partial = store.reserve_available_egress_bytes(id, &handle, 4096, 1100)?;
    assert_eq!(partial.bytes, 20);
    assert_eq!(
        store
            .reserve_available_egress_bytes(id, &handle, 4096, 1200)?
            .bytes,
        20
    );
    assert_eq!(store.find_egress_grant(grant.id)?.usage.bytes, 20);
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, target()?, 1200)
            .is_err()
    );
    store.close_egress_operation(id, &handle, Outcome::Cancelled)?;
    assert_eq!(store.find_egress_grant(grant.id)?.usage.bytes, 20);
    Ok(())
}

#[test]
fn test_cancelled_admission_fences_late_delivery_and_tombstones_cannot_grow_past_allowance()
-> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    let cancelled = store.cancel_egress_operation(id, &handle, target()?)?;
    assert_eq!(
        store.reserve_egress_operation(id, &handle, target()?, 1000)?,
        cancelled
    );
    assert_eq!(
        store.find_egress_grant(grant.id)?.usage,
        Usage {
            requests: 1,
            bytes: 0,
            active: 0
        }
    );
    for _ in 0..20 {
        store.cancel_egress_operation(RequestId::new(), &handle, target()?)?;
    }
    let count: i64 =
        store
            .connection
            .query_row("SELECT count(*) FROM egress_operations", [], |row| {
                row.get(0)
            })?;
    assert_eq!(count, 3);
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, target()?, 1000)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_cancellation_after_dispatch_retains_uncertainty_instead_of_claiming_no_effect() -> Result {
    let Fixture {
        mut store, handle, ..
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, 1000)?;
    store.dispatch_egress_operation(id, &handle, 1000)?;
    let closed = store.cancel_egress_operation(id, &handle, target()?)?;
    assert_eq!(
        closed.state,
        OperationState::Closed {
            outcome: Outcome::Uncertain
        }
    );
    assert_eq!(
        store.cancel_egress_operation(id, &handle, target()?)?,
        closed
    );
    Ok(())
}

#[test]
fn test_reconstruction_retains_dispatch_uncertainty_byte_credit_and_cleanup_ownership() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(&path)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, 1000)?;
    store.reserve_egress_bytes(id, &handle, 15, 1100)?;
    store.dispatch_egress_operation(id, &handle, 1200)?;
    drop(store);
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&path)?;
    let recovered = store.reserve_egress_operation(id, &handle, target()?, 1300)?;
    assert_eq!(recovered.state, OperationState::Dispatched);
    assert_eq!(recovered.bytes, 15);
    assert!(
        store
            .close_egress_operation(id, &handle, Outcome::Cancelled)
            .is_err()
    );
    let closed = store.close_egress_operation(id, &handle, Outcome::Uncertain)?;
    assert_eq!(
        store.reserve_egress_operation(id, &handle, target()?, 1400)?,
        closed
    );
    assert_eq!(
        store.close_egress_operation(id, &handle, Outcome::Uncertain)?,
        closed
    );
    assert_eq!(
        store.find_egress_grant(grant.id)?.usage,
        Usage {
            requests: 1,
            bytes: 15,
            active: 0
        }
    );
    Ok(())
}

#[test]
fn test_foreign_scope_cannot_spend_or_release_current_capacity() -> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, 1000)?;
    let mut foreign = handle.clone();
    foreign.scope.node = NodeId::new();
    assert!(store.reserve_egress_bytes(id, &foreign, 1, 1000).is_err());
    assert!(
        store
            .close_egress_operation(id, &foreign, Outcome::Cancelled)
            .is_err()
    );
    store.close_egress_operation(id, &handle, Outcome::Cancelled)?;
    // Repeating proven cleanup cannot decrement the live count twice.
    store.close_egress_operation(id, &handle, Outcome::Cancelled)?;
    assert_eq!(store.find_egress_grant(grant.id)?.usage.active, 0);
    Ok(())
}

#[test]
fn test_denied_targets_clock_regression_and_expiry_do_not_admit_or_spend() -> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(Path::new(":memory:"))?;
    let denied = Target::Proxy {
        destination: Destination::authority("other.example.com:443", None)?,
        operation: Operation::Connect,
    };
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, denied, 1000)
            .is_err()
    );
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, target()?, 999)
            .is_err()
    );
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, target()?, 2000)
            .is_err()
    );
    assert_eq!(store.find_egress_grant(grant.id)?.usage, Usage::default());
    let renewed = store.renew_egress_grant(RequestId::new(), &handle, 2000)?;
    assert_eq!(renewed.deadline_ms, 3000);
    assert!(
        store
            .renew_egress_grant(RequestId::new(), &handle, 1999)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_broker_rules_and_nested_budgets_are_checked_before_charging_either_owner() -> Result {
    use cell_egress::access::BrokerRoute;

    use crate::secrets::HostKey;

    let root = tempfile::tempdir()?;
    let Fixture {
        mut store, grant, ..
    } = fixture(&root.path().controller_db())?;
    let key_path = root.path().join("host.key");
    HostKey::create(&key_path)?;
    let key = HostKey::load(&key_path)?;
    let secret = store.put_secret(RequestId::new(), &key, "provider", None, b"fixture-key")?;
    let route = store.put_egress(
        RequestId::new(),
        "provider-route",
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
                concurrent: 1,
                requests: 1,
                bytes: 5,
                lifetime_seconds: 1,
                idle_seconds: 1,
            },
        }))?,
    )?;
    let Definition::Policy(mut policy) = store.find_egress_revision(grant.policy)?.definition
    else {
        unreachable!()
    };
    policy.brokers.insert("api".into(), route.reference);
    let selected = store.put_egress(
        RequestId::new(),
        "with-api",
        None,
        Valid::create(Definition::Policy(policy))?,
    )?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(selected.reference),
        ..testing::spec("with-api")
    };
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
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
        1000,
    )?;
    let handle = Handle {
        grant: issued.id,
        scope: issued.scope,
    };
    let id = RequestId::new();
    let denied = Target::Broker {
        route: "api".into(),
        method: "DELETE".into(),
        path: "/v1/messages".into(),
    };
    assert!(
        store
            .reserve_egress_operation(id, &handle, denied, 1000)
            .is_err()
    );
    let allowed = Target::Broker {
        route: "api".into(),
        method: "POST".into(),
        path: "/v1/messages".into(),
    };
    store.reserve_egress_operation(id, &handle, allowed.clone(), 1000)?;
    // Credential authority is the admitted operation and pinned revision. Editing
    // the mutable secret name cannot change this capability's credential.
    store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        Some(secret.reference),
        b"rotated-fixture-key",
    )?;
    assert_eq!(
        store.egress_credential(&handle, id, &key, 1000)?.expose(),
        b"fixture-key"
    );
    assert!(
        store
            .egress_credential(&handle, RequestId::new(), &key, 1000)
            .is_err()
    );
    assert!(store.egress_credential(&handle, id, &key, 2000).is_err());
    let mut foreign = handle.clone();
    foreign.scope.node = NodeId::new();
    assert!(store.egress_credential(&foreign, id, &key, 1000).is_err());
    assert!(store.reserve_egress_bytes(id, &handle, 6, 1000).is_err());
    assert_eq!(store.find_egress_grant(handle.grant)?.usage.bytes, 0);
    store.reserve_egress_bytes(id, &handle, 5, 1000)?;
    store.dispatch_egress_operation(id, &handle, 1000)?;
    assert!(store.egress_credential(&handle, id, &key, 1000).is_err());
    store.close_egress_operation(id, &handle, Outcome::Uncertain)?;
    assert!(store.egress_credential(&handle, id, &key, 1000).is_err());
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, allowed, 1000)
            .is_err()
    );
    let usage = store.find_egress_grant(handle.grant)?;
    assert_eq!(
        usage.usage,
        Usage {
            requests: 1,
            bytes: 5,
            active: 0
        }
    );
    assert_eq!(usage.brokers["api"], usage.usage);
    Ok(())
}

#[test]
fn test_a_brokered_guest_lists_its_routes_and_usage_without_the_credential() -> Result {
    use cell_egress::access::BrokerRoute;
    use cell_model::time::UnixMillis;

    use crate::{
        guest::{GuestCall, GuestOperation, GuestReply, execute},
        secrets::HostKey,
    };

    let root = tempfile::tempdir()?;
    let Fixture {
        mut store, grant, ..
    } = fixture(&root.path().controller_db())?;
    let key_path = root.path().join("host.key");
    HostKey::create(&key_path)?;
    let key = HostKey::load(&key_path)?;
    let secret = store.put_secret(RequestId::new(), &key, "provider", None, b"fixture-key")?;
    let route = store.put_egress(
        RequestId::new(),
        "provider-route",
        None,
        Valid::create(Definition::Broker(BrokerRoute {
            upstream: Destination::authority("api.example.com:443", None)?,
            methods: vec!["POST".into()],
            paths: vec!["/v1/messages".into()],
            secret: secret.reference,
            credential_header: "x-api-key".into(),
            credential_prefix: String::new(),
            request_headers: Vec::new(),
            response_headers: Vec::new(),
            limits: Limits {
                concurrent: 1,
                requests: 4,
                bytes: 20,
                lifetime_seconds: 1,
                idle_seconds: 1,
            },
        }))?,
    )?;
    let Definition::Policy(mut policy) = store.find_egress_revision(grant.policy)?.definition
    else {
        unreachable!()
    };
    policy.brokers.insert("model".into(), route.reference);
    let selected = store.put_egress(
        RequestId::new(),
        "with-model",
        None,
        Valid::create(Definition::Policy(policy))?,
    )?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Brokered(selected.reference),
        ..testing::spec("brokered")
    };
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation: GuestOperation::Brokers,
    };
    // Routes are listed from the attempt's grant, which launch issues.
    assert!(
        execute(
            root.path(),
            &mut store,
            None,
            &call,
            UnixMillis::from_ms(1000)
        )
        .is_err()
    );
    let issued = store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                instance: instance.id,
                attempt: instance.attempt,
                ..grant.scope
            },
        },
        1000,
    )?;
    let handle = Handle {
        grant: issued.id,
        scope: issued.scope,
    };
    let target = Target::Broker {
        route: "model".into(),
        method: "POST".into(),
        path: "/v1/messages".into(),
    };
    store.reserve_egress_operation(RequestId::new(), &handle, target, 1000)?;
    let GuestReply::Brokers(routes) = execute(
        root.path(),
        &mut store,
        None,
        &call,
        UnixMillis::from_ms(1000),
    )?
    else {
        unreachable!()
    };
    assert_eq!(routes[0].name, "model");
    assert_eq!(routes[0].url, "http://172.30.0.1:3128/broker/model");
    assert_eq!(routes[0].paths, vec!["/v1/messages".to_owned()]);
    assert_eq!(routes[0].usage.requests, 1);
    assert_eq!(routes[0].remaining.requests, 2);
    assert!(!serde_json::to_string(&routes)?.contains("fixture-key"));
    Ok(())
}
