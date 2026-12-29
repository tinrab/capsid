use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_egress::{
    access::{BrokerRoute, Destination},
    grants::Issue,
};
use capsid_host::StateRoot;
use capsid_model::{EgressPolicy, InstanceSpec, Valid, egress::CredentialHeader, time::UnixMillis};

use crate::{
    controller::egress::grants::tests::{Definition, Limits, RequestId, Scope},
    testing::{
        self,
        egress::{Fixture, fixture},
        new_instance,
    },
};

#[test]
fn test_grant_inspection_does_not_expose_secrets() -> Result {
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
            credential_header: CredentialHeader::Authorization,
            credential_prefix: None,
            request_headers: Vec::new(),
            response_headers: Vec::new(),
            limits: Limits {
                concurrent: 64,
                requests: 100,
                bytes: 1024,
                lifetime_ms: 1_000,
                idle_ms: 1_000,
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
    store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        Some(secret.reference),
        b"rotated-provider-token",
        UnixMillis::now(),
    )?;
    let details = store.inspect_egress_grant(issued.id, UnixMillis::from_ms(1000))?;
    let json = serde_json::to_string(&details)?;
    assert!(!json.contains("provider-token"));
    Ok(())
}
