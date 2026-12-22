use std::{future, num::NonZeroU64, sync::atomic::AtomicUsize};

use capsid_core::testing;
use capsid_model::{
    AttemptId, AuthorityEpoch, EgressGrantId, InstanceId, NodeId, PolicyReference, egress::Usage,
    time::UnixMillis,
};
use tokio::{sync::Notify, time};
use uuid::Uuid;

use super::{
    Action, Arc, AtomicBool, Authority, Duration, Error, Grant, Instant, Mutex, OperationState,
    Ordering, Outcome, Pending, Reply, RequestId, Result, State, Target, collect_cleanup, io, lock,
    monitor, watch,
};
use crate::{
    access::{Destination, Operation},
    gateway::Authorized,
    grants::{Reservation, Response, Scope},
};

// An authority whose grant was revoked: checks and renewals fail, while the
// cleanup of operations admitted before the revocation is still accepted.
struct Revoked {
    grant: EgressGrantId,

    target: Target,

    checks: AtomicUsize,

    cleaned: Mutex<Vec<RequestId>>,
}

impl Authority for Revoked {
    fn request(&self, action: Action) -> impl Future<Output = Result<Authorized>> + Send {
        future::ready(self.respond(action))
    }
}

impl Revoked {
    fn respond(&self, action: Action) -> Result<Authorized> {
        match action {
            Action::Check | Action::Renew { .. } => {
                self.checks.fetch_add(1, Ordering::Relaxed);
                Err(Error::denied("egress grant revoked"))
            }
            Action::Close { id, .. } | Action::Cancel { id, .. } => {
                lock(&self.cleaned).push(id);
                Ok(Authorized {
                    sent_at: Instant::now(),
                    response: Response {
                        answered_at: UnixMillis::from_ms(1000),
                        reply: Reply::Reservation(Reservation {
                            id,
                            target: self.target.clone(),
                            grant: self.grant,
                            bytes: 7,
                            state: OperationState::Closed {
                                outcome: Outcome::Cancelled,
                            },
                            expires_at: UnixMillis::from_ms(31_000),
                            idle_seconds: 5,
                        }),
                    },
                })
            }
            _ => Err(Error::internal("unexpected authority operation")),
        }
    }
}

struct Fixture {
    authority: Arc<Revoked>,

    grant: Grant,

    pending: Arc<Mutex<Vec<Pending>>>,
}

fn fixture() -> Result<Fixture> {
    let target = Target::Proxy {
        destination: Destination::authority("example.com:443", None)?,
        operation: Operation::Connect,
    };
    let grant = Grant {
        id: EgressGrantId::new(),
        authority: AuthorityEpoch::new(),
        scope: Scope {
            cluster: None,
            node: NodeId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        },
        policy: PolicyReference {
            id: Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
        issued_at: UnixMillis::from_ms(1000),
        observed_at: UnixMillis::from_ms(1000),
        expires_at: UnixMillis::from_ms(61_000),
        state: State::Active,
        usage: Usage::default(),
        brokers: Default::default(),
    };
    let id = RequestId::new();
    let pending = Arc::new(Mutex::new(vec![Pending {
        id,
        target: target.clone(),
        complete: false,
    }]));
    Ok(Fixture {
        authority: Arc::new(Revoked {
            grant: grant.id,
            target,
            checks: AtomicUsize::new(0),
            cleaned: Mutex::new(Vec::new()),
        }),
        grant,
        pending,
    })
}

#[tokio::test]
async fn test_revoked_authority_still_collects_pending_cleanup() -> testing::Result {
    let Fixture {
        authority,
        grant,
        pending,
    } = fixture()?;
    let expected = lock(&pending)[0].id;
    let (available, alive) = watch::channel(true);
    let monitoring = monitor(
        Arc::clone(&authority),
        grant,
        Instant::now() + Duration::from_secs(60),
        available,
    );
    let collecting = collect_cleanup(Arc::clone(&authority), Arc::clone(&pending));
    let observed = async {
        while *alive.borrow()
            || !lock(&pending).is_empty()
            || authority.checks.load(Ordering::Relaxed) == 0
        {
            time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, io::Error>(())
    };
    tokio::pin!(monitoring, collecting);
    tokio::select! {
        _ = &mut monitoring => return Err("authorization monitor ended".into()),
        _ = &mut collecting => return Err("cleanup collector ended".into()),
        result = time::timeout(Duration::from_secs(2), observed) => result??,
    }
    assert_eq!(*lock(&authority.cleaned), [expected]);
    assert!(authority.request(Action::Check).await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_slow_cleanup_does_not_delay_revocation_of_active_streams() -> testing::Result {
    struct SlowCleanup {
        authority: Arc<Revoked>,

        started: AtomicBool,

        release: Notify,
    }

    impl Authority for SlowCleanup {
        async fn request(&self, action: Action) -> Result<Authorized> {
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
        release: Notify::new(),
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
            time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(lock(&pending).len(), 1);
        authority.release.notify_one();
        while !lock(&pending).is_empty() {
            time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, io::Error>(())
    };
    tokio::pin!(monitoring, collecting);
    tokio::select! {
        _ = &mut monitoring => return Err("authorization monitor ended".into()),
        _ = &mut collecting => return Err("cleanup collector ended".into()),
        result = time::timeout(Duration::from_secs(2), observed) => result??,
    }
    Ok(())
}
