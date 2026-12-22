mod inspection;

use std::fs;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_egress::{
    access::{BrokerRoute, Destination, Operation},
    grants::{Issue, OperationState, Outcome},
};
use capsid_host::StateRoot;
use capsid_model::{EgressPolicy, InstanceSpec, NodeId, Valid};

use crate::{
    controller::egress::grants::*,
    testing::{
        self,
        egress::{Fixture, fixture},
        new_instance,
    },
};

fn target() -> Result<Target> {
    Ok(Target::Proxy {
        destination: Destination::authority("example.com:443", None)?,
        operation: Operation::Connect,
    })
}

// The gateway keeps cleaning up after a revocation; see
// `capsid_egress::gateway` for the gateway side of this contract.
#[test]
fn test_revoked_grant_accepts_cleanup_without_restoring_allowances() -> Result {
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    let target = target()?;
    store.reserve_egress_operation(id, &handle, target.clone(), UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(id, &handle, 7, UnixMillis::from_ms(1000))?;
    store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1000))?;
    store.revoke_egress_grant(RequestId::new(), grant.id, UnixMillis::from_ms(1000))?;
    assert!(
        store
            .egress_request(&handle, Action::Check, UnixMillis::from_ms(1000))
            .is_err()
    );
    let response = store.egress_request(
        &handle,
        Action::Cancel { id, target },
        UnixMillis::from_ms(1000),
    )?;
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
    } = fixture(&Authority::ephemeral()?)?;
    let first = RequestId::new();
    store.reserve_egress_operation(first, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_operation(
        RequestId::new(),
        &handle,
        target()?,
        UnixMillis::from_ms(1000),
    )?;
    assert!(matches!(
        store.reserve_egress_operation(
            RequestId::new(),
            &handle,
            target()?,
            UnixMillis::from_ms(1000)
        ),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    assert!(matches!(
        store.reserve_egress_bytes(first, &handle, 21, UnixMillis::from_ms(1000)),
        Err(ref error) if error.category() == Category::QuotaExceeded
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
    let path = StateRoot::new(root.path()).controller_db();
    let Fixture {
        mut store, grant, ..
    } = fixture(&Authority::isolated(&path)?)?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(grant.policy),
        ..testing::spec("late-grant")
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    let owner = Scope {
        instance: instance.id,
        attempt: instance.attempt,
        ..grant.scope
    };
    store.confirm_egress_termination(&owner, UnixMillis::from_ms(1000))?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    store.confirm_egress_termination(&owner, UnixMillis::from_ms(1100))?;
    assert!(
        store
            .ensure_egress_grant(owner.clone(), UnixMillis::from_ms(1100))
            .is_err()
    );
    assert!(
        store
            .issue_egress_grant(
                Issue {
                    request_id: RequestId::new(),
                    scope: owner.clone()
                },
                UnixMillis::from_ms(1100)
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
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(id, &handle, 7, UnixMillis::from_ms(1100))?;
    let recovered = store.ensure_egress_grant(handle.scope.clone(), UnixMillis::from_ms(2100))?;
    assert_eq!(recovered.id, grant.id);
    assert_eq!(recovered.usage.bytes, 7);
    assert_eq!(recovered.usage.active, 1);
    assert_eq!(recovered.expires_at, grant.expires_at);
    let mut forged = handle.scope.clone();
    forged.node = NodeId::new();
    assert!(
        store
            .ensure_egress_grant(forged, UnixMillis::from_ms(2100))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_termination_proof_fences_late_work_and_preserves_uncertain_dispatch() -> Result {
    let Fixture {
        mut store, handle, ..
    } = fixture(&Authority::ephemeral()?)?;
    let admitted = RequestId::new();
    let dispatched = RequestId::new();
    store.reserve_egress_operation(admitted, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_operation(dispatched, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(dispatched, &handle, 7, UnixMillis::from_ms(1100))?;
    store.dispatch_egress_operation(dispatched, &handle, UnixMillis::from_ms(1100))?;
    let mut forged = handle.scope.clone();
    forged.node = NodeId::new();
    assert!(
        store
            .confirm_egress_termination(&forged, UnixMillis::from_ms(2500))
            .is_err()
    );
    store.confirm_egress_termination(&handle.scope, UnixMillis::from_ms(2500))?;
    store.confirm_egress_termination(&handle.scope, UnixMillis::from_ms(2600))?;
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
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                target()?,
                UnixMillis::from_ms(2600)
            )
            .is_err()
    );
    assert!(
        store
            .renew_egress_grant(RequestId::new(), &handle, UnixMillis::from_ms(2600))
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
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(id, &handle, 7, UnixMillis::from_ms(1100))?;
    let renew = RequestId::new();
    let renewed = store.renew_egress_grant(renew, &handle, UnixMillis::from_ms(1500))?;
    assert_eq!(renewed.expires_at, UnixMillis::from_ms(2500));
    assert_eq!(
        renewed.usage,
        Usage {
            requests: 1,
            bytes: 7,
            active: 1
        }
    );
    assert_eq!(
        store.renew_egress_grant(renew, &handle, UnixMillis::from_ms(1700))?,
        renewed
    );
    assert_eq!(
        store.issue_egress_grant(issue.clone(), UnixMillis::from_ms(1700))?,
        renewed
    );
    // Renewal authorizes future operations, not an unbounded lifetime for this one.
    assert!(
        store
            .reserve_egress_bytes(id, &handle, 8, UnixMillis::from_ms(2000))
            .is_err()
    );
    let revoked =
        store.revoke_egress_grant(RequestId::new(), grant.id, UnixMillis::from_ms(1800))?;
    assert_eq!(revoked.usage.active, 1);
    assert_eq!(
        store.issue_egress_grant(issue, UnixMillis::from_ms(1900))?,
        revoked
    );
    assert_eq!(
        store.renew_egress_grant(renew, &handle, UnixMillis::from_ms(1900))?,
        revoked
    );
    assert!(
        store
            .renew_egress_grant(RequestId::new(), &handle, UnixMillis::from_ms(1900))
            .is_err()
    );
    assert!(
        store
            .reserve_egress_bytes(id, &handle, 8, UnixMillis::from_ms(1900))
            .is_err()
    );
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
    } = fixture(&Authority::ephemeral()?)?;
    let a = RequestId::new();
    let b = RequestId::new();
    let c = RequestId::new();
    store.reserve_egress_operation(a, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_operation(b, &handle, target()?, UnixMillis::from_ms(1000))?;
    assert!(
        store
            .reserve_egress_operation(c, &handle, target()?, UnixMillis::from_ms(1000))
            .is_err()
    );
    let charged = store.reserve_egress_bytes(a, &handle, 15, UnixMillis::from_ms(1100))?;
    assert_eq!(
        store.reserve_egress_bytes(a, &handle, 15, UnixMillis::from_ms(1100))?,
        charged
    );
    assert!(
        store
            .reserve_egress_bytes(b, &handle, 6, UnixMillis::from_ms(1100))
            .is_err()
    );
    assert_eq!(
        store.find_egress_grant(grant.id)?.usage,
        Usage {
            requests: 2,
            bytes: 15,
            active: 2
        }
    );
    store.close_egress_operation(a, &handle, Outcome::Cancelled)?;
    store.reserve_egress_operation(c, &handle, target()?, UnixMillis::from_ms(1200))?;
    store.close_egress_operation(b, &handle, Outcome::Cancelled)?;
    assert!(
        store
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                target()?,
                UnixMillis::from_ms(1200)
            )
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
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    let partial =
        store.reserve_available_egress_bytes(id, &handle, 4096, UnixMillis::from_ms(1100))?;
    assert_eq!(partial.bytes, 20);
    assert_eq!(
        store
            .reserve_available_egress_bytes(id, &handle, 4096, UnixMillis::from_ms(1200))?
            .bytes,
        20
    );
    assert_eq!(store.find_egress_grant(grant.id)?.usage.bytes, 20);
    assert!(
        store
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                target()?,
                UnixMillis::from_ms(1200)
            )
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
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    let cancelled = store.cancel_egress_operation(id, &handle, target()?)?;
    assert_eq!(
        store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?,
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
            .query_row("SELECT COUNT(*) FROM egress_operations", [], |row| {
                row.get(0)
            })?;
    assert_eq!(count, 3);
    assert!(
        store
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                target()?,
                UnixMillis::from_ms(1000)
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_cancellation_after_dispatch_retains_uncertainty_instead_of_claiming_no_effect() -> Result {
    let Fixture {
        mut store, handle, ..
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1000))?;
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
    let path = StateRoot::new(root.path()).controller_db();
    let Fixture {
        mut store,
        grant,
        handle,
        ..
    } = fixture(&Authority::isolated(&path)?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    store.reserve_egress_bytes(id, &handle, 15, UnixMillis::from_ms(1100))?;
    store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1200))?;
    drop(store);
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let recovered =
        store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1300))?;
    assert_eq!(recovered.state, OperationState::Dispatched);
    assert_eq!(recovered.bytes, 15);
    assert!(
        store
            .close_egress_operation(id, &handle, Outcome::Cancelled)
            .is_err()
    );
    let closed = store.close_egress_operation(id, &handle, Outcome::Uncertain)?;
    assert_eq!(
        store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1400))?,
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
    } = fixture(&Authority::ephemeral()?)?;
    let id = RequestId::new();
    store.reserve_egress_operation(id, &handle, target()?, UnixMillis::from_ms(1000))?;
    let mut foreign = handle.clone();
    foreign.scope.node = NodeId::new();
    assert!(
        store
            .reserve_egress_bytes(id, &foreign, 1, UnixMillis::from_ms(1000))
            .is_err()
    );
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
    } = fixture(&Authority::ephemeral()?)?;
    let denied = Target::Proxy {
        destination: Destination::authority("other.example.com:443", None)?,
        operation: Operation::Connect,
    };
    assert!(
        store
            .reserve_egress_operation(RequestId::new(), &handle, denied, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert!(
        store
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                target()?,
                UnixMillis::from_ms(999)
            )
            .is_err()
    );
    assert!(
        store
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                target()?,
                UnixMillis::from_ms(2000)
            )
            .is_err()
    );
    assert_eq!(store.find_egress_grant(grant.id)?.usage, Usage::default());
    let renewed = store.renew_egress_grant(RequestId::new(), &handle, UnixMillis::from_ms(2000))?;
    assert_eq!(renewed.expires_at, UnixMillis::from_ms(3000));
    assert!(
        store
            .renew_egress_grant(RequestId::new(), &handle, UnixMillis::from_ms(1999))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_broker_rules_and_nested_budgets_are_checked_before_charging_either_owner() -> Result {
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
        b"fixture-key",
        UnixMillis::now(),
    )?;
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
    let denied = Target::Broker {
        route: "api".into(),
        method: "DELETE".into(),
        path: "/v1/messages".into(),
    };
    assert!(
        store
            .reserve_egress_operation(id, &handle, denied, UnixMillis::from_ms(1000))
            .is_err()
    );
    let allowed = Target::Broker {
        route: "api".into(),
        method: "POST".into(),
        path: "/v1/messages".into(),
    };
    store.reserve_egress_operation(id, &handle, allowed.clone(), UnixMillis::from_ms(1000))?;
    // Credential authority is the admitted operation and pinned revision. Editing
    // the mutable secret name cannot change this capability's credential.
    store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        Some(secret.reference),
        b"rotated-fixture-key",
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .egress_credential(&handle, id, &key, UnixMillis::from_ms(1000))?
            .expose(),
        b"fixture-key"
    );
    assert!(
        store
            .egress_credential(&handle, RequestId::new(), &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert!(
        store
            .egress_credential(&handle, id, &key, UnixMillis::from_ms(2000))
            .is_err()
    );
    let mut foreign = handle.clone();
    foreign.scope.node = NodeId::new();
    assert!(
        store
            .egress_credential(&foreign, id, &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert!(
        store
            .reserve_egress_bytes(id, &handle, 6, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert_eq!(store.find_egress_grant(handle.grant)?.usage.bytes, 0);
    store.reserve_egress_bytes(id, &handle, 5, UnixMillis::from_ms(1000))?;
    store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1000))?;
    assert!(
        store
            .egress_credential(&handle, id, &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    store.close_egress_operation(id, &handle, Outcome::Uncertain)?;
    assert!(
        store
            .egress_credential(&handle, id, &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert!(
        store
            .reserve_egress_operation(
                RequestId::new(),
                &handle,
                allowed,
                UnixMillis::from_ms(1000)
            )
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
