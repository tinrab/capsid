use std::{error::Error, path::Path, sync::atomic::AtomicUsize};

use super::{
    Action, Arc, AtomicBool, Authority, Duration, Grant, Instant, Mutex, Ordering, Pending,
    RequestId, Target, collect_cleanup, io, lock, monitor, watch,
};
use crate::{
    domain::{InstanceSpec, NodeId, ResourceLimits},
    egress::{
        EgressPolicy,
        access::{Definition, Destination, Limits, Operation, Permission, Policy},
        gateway::Authorized,
        grants::{Handle, Issue, Scope, State, Usage},
    },
    error::BoundaryError,
    store::ControllerStore,
};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

struct AuthorityStore {
    store: Mutex<ControllerStore>,
    handle: Handle,
    checks: AtomicUsize,
}

impl Authority for AuthorityStore {
    async fn request(&self, action: Action) -> io::Result<Authorized> {
        if matches!(action, Action::Check | Action::Renew { .. }) {
            self.checks.fetch_add(1, Ordering::Relaxed);
        }
        let response = lock(&self.store)?
            .egress_request(&self.handle, action, 1000)
            .map_err(|error| BoundaryError::from(error).into_io())?;
        Ok(Authorized {
            sent_at: Instant::now(),
            response,
        })
    }
}

struct Fixture {
    authority: Arc<AuthorityStore>,
    grant: Grant,
    pending: Arc<Mutex<Vec<Pending>>>,
}

fn fixture() -> Result<Fixture> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let destination = Destination::authority("example.com:443", None)?;
    let policy = store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Definition::Policy(Policy {
            brokers: Default::default(),
            permissions: vec![Permission {
                destination: destination.clone(),
                operation: Operation::Connect,
            }],
            limits: Limits {
                concurrent: 2,
                requests: 10,
                bytes: 1024,
                lifetime_seconds: 60,
                idle_seconds: 10,
            },
        }),
    )?;
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"agent", "image":"fixture", "argv":["/bin/true"], "env":{},
        "resources":ResourceLimits::default(), "egress":EgressPolicy::Restricted(policy.reference)
    }))?;
    let instance = store.create(RequestId::new(), spec)?.instance;
    let grant = store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                cluster: None,
                node: NodeId::new(),
                instance: instance.id,
                attempt: instance.attempt,
            },
        },
        1000,
    )?;
    let handle = Handle {
        grant: grant.id,
        scope: grant.scope.clone(),
    };
    let id = RequestId::new();
    let target = Target::Proxy {
        destination,
        operation: Operation::Connect,
    };
    store.reserve_egress_operation(id, &handle, target.clone(), 1000)?;
    store.reserve_egress_bytes(id, &handle, 7, 1000)?;
    store.dispatch_egress_operation(id, &handle, 1000)?;
    store.revoke_egress_grant(RequestId::new(), grant.id, 1000)?;
    let pending = Arc::new(Mutex::new(vec![Pending {
        id,
        target,
        complete: false,
    }]));
    Ok(Fixture {
        authority: Arc::new(AuthorityStore {
            store: Mutex::new(store),
            handle,
            checks: AtomicUsize::new(0),
        }),
        grant,
        pending,
    })
}

#[tokio::test]
async fn test_revoked_authority_still_collects_pending_cleanup_without_restoring_allowances()
-> Result {
    let Fixture {
        authority,
        grant,
        pending,
    } = fixture()?;
    let (available, alive) = watch::channel(true);
    let monitoring = monitor(
        Arc::clone(&authority),
        grant.clone(),
        Instant::now() + Duration::from_secs(60),
        available,
    );
    let collecting = collect_cleanup(Arc::clone(&authority), Arc::clone(&pending));
    let observed = async {
        while *alive.borrow()
            || !lock(&pending)?.is_empty()
            || authority.checks.load(Ordering::Relaxed) == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, io::Error>(())
    };
    tokio::pin!(monitoring, collecting);
    tokio::select! {
        _ = &mut monitoring => return Err("authorization monitor ended".into()),
        _ = &mut collecting => return Err("cleanup collector ended".into()),
        result = tokio::time::timeout(Duration::from_secs(2), observed) => result??,
    }
    let retained = lock(&authority.store)?.egress_grant(grant.id)?;
    assert_eq!(
        retained.usage,
        Usage {
            requests: 1,
            bytes: 7,
            active: 0
        }
    );
    assert!(matches!(retained.state, State::Revoked { .. }));
    assert!(authority.request(Action::Check).await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_slow_cleanup_does_not_delay_revocation_of_active_streams() -> Result {
    struct SlowCleanup {
        authority: Arc<AuthorityStore>,
        started: AtomicBool,
        release: tokio::sync::Notify,
    }

    impl Authority for SlowCleanup {
        async fn request(&self, action: Action) -> io::Result<Authorized> {
            if matches!(action, Action::Close { .. } | Action::Cancel { .. }) {
                self.started.store(true, Ordering::Release);
                self.release.notified().await;
            }
            self.authority.request(action).await
        }
    }
    let Fixture {
        authority,
        grant,
        pending,
    } = fixture()?;
    let authority = Arc::new(SlowCleanup {
        authority,
        started: AtomicBool::new(false),
        release: tokio::sync::Notify::new(),
    });
    let (available, alive) = watch::channel(true);
    let monitoring = monitor(
        Arc::clone(&authority),
        grant,
        Instant::now() + Duration::from_secs(60),
        available,
    );
    let collecting = collect_cleanup(Arc::clone(&authority), Arc::clone(&pending));
    let observed = async {
        while *alive.borrow() || !authority.started.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(lock(&pending)?.len(), 1);
        authority.release.notify_one();
        while !lock(&pending)?.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, io::Error>(())
    };
    tokio::pin!(monitoring, collecting);
    tokio::select! {
        _ = &mut monitoring => return Err("authorization monitor ended".into()),
        _ = &mut collecting => return Err("cleanup collector ended".into()),
        result = tokio::time::timeout(Duration::from_secs(2), observed) => result??,
    }
    Ok(())
}
