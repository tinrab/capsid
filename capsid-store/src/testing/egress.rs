use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_egress::{
    access::{Definition, Destination, Limits, Operation, Permission, Permissions, Policy},
    grants::{Grant, Handle, Issue, Scope},
};
use capsid_model::{EgressPolicy, InstanceSpec, RequestId, Valid, time::UnixMillis};

use crate::{
    ControllerStore,
    testing::{new_instance, spec},
};

pub struct Fixture {
    pub store: ControllerStore,

    pub grant: Grant,

    pub handle: Handle,

    pub issue: Issue,
}

pub fn fixture(authority: &Authority) -> Result<Fixture> {
    fixture_with_requests(authority, 3)
}

pub fn fixture_with_requests(authority: &Authority, requests: u64) -> Result<Fixture> {
    let mut store = ControllerStore::open(authority)?;
    let policy = store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Valid::create(Definition::Policy(Policy {
            permissions: Permissions::Only(vec![Permission {
                destination: Destination::authority("example.com:443", None)?.into(),
                operation: Operation::Connect,
            }]),
            via: None,
            brokers: Default::default(),
            limits: Limits {
                concurrent: 2,
                requests,
                bytes: 20,
                lifetime_ms: 1_000,
                idle_ms: 1_000,
            },
        }))?,
        UnixMillis::from_ms(1),
    )?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(policy.reference),
        ..spec("agent")
    };
    let creation = store.create_instance(new_instance(RequestId::new(), spec))?;
    let issue = Issue {
        request_id: RequestId::new(),
        scope: Scope {
            cluster: None,
            node: creation.instance.worker,
            instance: creation.instance.id,
            attempt: creation.instance.attempt,
        },
    };
    let grant = store.issue_egress_grant(issue.clone(), UnixMillis::from_ms(1000))?;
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
