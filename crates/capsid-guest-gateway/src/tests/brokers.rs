use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_egress::{
    access::{BrokerRoute, Definition, Destination, Limits},
    grants::{Handle, Issue, Scope, Target},
};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    EgressPolicy, InstanceSpec, RequestId, Valid, egress::CredentialHeader, time::UnixMillis,
};
use capsid_store::testing::{
    egress::{Fixture, fixture},
    keyring, new_instance, node, spec,
};

use super::*;

#[test]
fn test_a_brokered_guest_lists_its_routes_and_usage_without_the_credential() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let Fixture {
        mut store, grant, ..
    } = fixture(&Authority::isolated(&state.controller_db())?)?;
    let key = keyring(&mut store)?;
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
            credential_header: CredentialHeader::ApiKey,
            credential_prefix: None,
            request_headers: Vec::new(),
            response_headers: Vec::new(),
            limits: Limits {
                concurrent: 1,
                requests: 4,
                bytes: 20,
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
    policy.brokers.insert("model".into(), route.reference);
    let selected = store.put_egress(
        RequestId::new(),
        "with-model",
        None,
        Valid::create(Definition::Policy(policy))?,
        UnixMillis::from_ms(1),
    )?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Brokered(selected.reference),
        ..spec("brokered")
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        script: None,
        operation: GuestOperation::Brokers,
    };
    // Routes are listed from the attempt's grant, which launch issues.
    assert!(
        execute(
            &state,
            &mut store,
            &Keyring::default(),
            node(),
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
        UnixMillis::from_ms(1000),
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
    store.reserve_egress_operation(RequestId::new(), &handle, target, UnixMillis::from_ms(1000))?;
    let GuestReply::Brokers(routes) = execute(
        &state,
        &mut store,
        &Keyring::default(),
        node(),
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
