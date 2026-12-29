mod inspection;

use std::fs;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_egress::{
    access::{BrokerRoute, Destination, Login, Operation, Via},
    grants::{Issue, OperationState, Outcome},
};
use capsid_host::StateRoot;
use capsid_model::{
    EgressPolicy, InstanceSpec, NodeId, Valid, egress::CredentialHeader, time::UnixMillis,
};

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
    assert!(matches!(
        store.reserve_egress_operation(
            RequestId::new(),
            &handle,
            denied,
            UnixMillis::from_ms(1000)
        ),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));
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
    let proxy = store.put_secret(
        RequestId::new(),
        &key,
        "proxy",
        None,
        b"proxy-password",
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
            credential_header: CredentialHeader::Authorization,
            credential_prefix: None,
            request_headers: Vec::new(),
            response_headers: Vec::new(),
            limits: Limits {
                concurrent: 1,
                requests: 1,
                bytes: 5,
                lifetime_ms: 1_000,
                idle_ms: 1_000,
            },
        }))?,
        UnixMillis::from_ms(1),
    )?;
    let Definition::Policy(mut policy) = store.find_egress_revision(grant.policy)?.definition
    else {
        unreachable!()
    };
    policy.brokers.insert("api".into(), route.reference);
    policy.via = Some(Via {
        proxy: Destination::authority("proxy.example.com:8080", None)?,
        tls: false,
        login: Some(Login {
            username: "ana".to_owned(),
            secret: proxy.reference,
        }),
    });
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
    let denied = Target::Broker {
        route: "api".into(),
        method: "DELETE".into(),
        path: "/v1/messages".into(),
    };
    assert!(matches!(
        store.reserve_egress_operation(id, &handle, denied, UnixMillis::from_ms(1000)),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));
    // Each operation gets the credential of where it goes, and no other.
    let page = RequestId::new();
    let target = Target::Proxy {
        destination: Destination::authority("example.com:443", None)?,
        operation: Operation::Connect,
    };
    store.reserve_egress_operation(page, &handle, target, UnixMillis::from_ms(1000))?;
    assert_eq!(
        store
            .resolve_egress_credential(&handle, page, &key, UnixMillis::from_ms(1000))?
            .expose(),
        b"proxy-password"
    );
    store.close_egress_operation(page, &handle, Outcome::Cancelled)?;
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
            .resolve_egress_credential(&handle, id, &key, UnixMillis::from_ms(1000))?
            .expose(),
        b"fixture-key"
    );
    assert!(
        store
            .resolve_egress_credential(&handle, RequestId::new(), &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert!(
        store
            .resolve_egress_credential(&handle, id, &key, UnixMillis::from_ms(2000))
            .is_err()
    );
    let mut foreign = handle.clone();
    foreign.scope.node = NodeId::new();
    assert!(
        store
            .resolve_egress_credential(&foreign, id, &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    assert_eq!(
        store
            .reserve_egress_bytes(id, &handle, 6, UnixMillis::from_ms(1000))?
            .bytes,
        5
    );
    store.dispatch_egress_operation(id, &handle, UnixMillis::from_ms(1000))?;
    assert!(
        store
            .resolve_egress_credential(&handle, id, &key, UnixMillis::from_ms(1000))
            .is_err()
    );
    store.close_egress_operation(id, &handle, Outcome::Uncertain)?;
    assert!(
        store
            .resolve_egress_credential(&handle, id, &key, UnixMillis::from_ms(1000))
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
            requests: 2,
            bytes: 5,
            active: 0
        }
    );
    let route = Usage {
        requests: 1,
        ..usage.usage
    };
    assert_eq!(usage.brokers["api"], route);
    Ok(())
}
