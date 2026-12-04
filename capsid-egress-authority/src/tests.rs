use std::io;

use capsid_model::{
    AgentId, AgentTag, Category, NodeId, ObservedState, PendingReason, worker::CleanupState,
};

use super::*;
use capsid_error::{self as error, retained_category};

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

fn pending_reason(error: &Error) -> Option<PendingReason> {
    error::find::<PendingReason>(error).copied()
}

struct Fixture {
    source: Source,
    jobs: mpsc::Receiver<Job>,
    owner: Scope,
}

impl Fixture {
    fn new() -> Self {
        let node = NodeId::new();
        let (sender, jobs) = mpsc::channel(4);
        Self {
            source: Source {
                root: PathBuf::from("/unused"),
                sender,
                shared: Arc::new(Mutex::new(State {
                    session: Some(WorkerSession {
                        cluster: capsid_model::ClusterId::new(),
                        node,
                        agent: AgentTag {
                            id: AgentId::new(),
                            generation: NonZeroU64::MIN,
                        },
                        controller_epoch: NonZeroU64::MIN,
                    }),
                    pending: HashMap::new(),
                    cleaned: VecDeque::new(),
                    retry: HashMap::new(),
                })),
            },
            jobs,
            owner: Scope {
                cluster: None,
                node,
                instance: InstanceId::new(),
                attempt: AttemptId::new(),
            },
        }
    }

    fn work(&self, launch: bool) -> Work {
        if launch {
            Work::Launch {
                instance: self.owner.instance,
                attempt: self.owner.attempt,
                command: NonZeroU64::MIN,
            }
        } else {
            Work::Cleanup {
                owner: self.owner.clone(),
                proof: Termination {
                    instance: self.owner.instance,
                    attempt: self.owner.attempt,
                    host_boot_id: "fixture".into(),
                    supervisor: None,
                    cleanup: CleanupState::TerminationConfirmed,
                },
            }
        }
    }

    fn inject(&self, launch: bool, result: error::Result<Vec<u8>>) -> Result {
        let (sender, reply) = oneshot::channel();
        sender.send(result).map_err(|_| "response channel closed")?;
        self.source
            .shared
            .lock()
            .map_err(|_| "state poisoned")?
            .pending
            .insert(
                self.work(launch).key(),
                Pending {
                    deadline: Instant::now() + Duration::from_secs(3),
                    reply,
                    stop: CancellationToken::new(),
                },
            );
        Ok(())
    }
}

#[test]
fn test_explicit_launch_rejections_preserve_categories_without_remote_diagnostic_text() -> Result {
    for code in [
        Category::PermissionDenied,
        Category::InvalidInput,
        Category::Conflict,
        Category::NotFound,
        Category::QuotaExceeded,
    ] {
        let fixture = Fixture::new();
        let error = Error::response(
            code.status(),
            &serde_json::to_vec(&Error::new(code, "sensitive upstream diagnostic"))?,
        );
        fixture.inject(true, Err(error))?;
        let rejected = fixture
            .source
            .poll(fixture.work(true))
            .err()
            .ok_or("rejection was lost")?;
        assert_eq!(retained_category(&rejected), Some(code));
        assert!(!rejected.to_string().contains("sensitive"));
        let state = fixture.source.shared.lock().map_err(|_| "state poisoned")?;
        assert!(state.retry.is_empty() && state.pending.is_empty() && state.cleaned.is_empty());
    }
    Ok(())
}

#[test]
fn test_temporary_launch_errors_recover_the_same_request_after_backoff() -> Result {
    for code in [
        Category::Busy,
        Category::TimedOut,
        Category::StorageFull,
        Category::Internal,
    ] {
        let mut fixture = Fixture::new();
        fixture.inject(true, Err(Error::new(code, "temporary")))?;
        let key = fixture.work(true).key();
        let pending = fixture
            .source
            .poll(fixture.work(true))
            .err()
            .ok_or("unexpected admission")?;
        assert_eq!(
            pending_reason(&pending),
            Some(PendingReason::AuthorityUnavailable)
        );
        assert!(fixture.source.poll(fixture.work(true)).is_err());
        assert!(fixture.jobs.try_recv().is_err());
        fixture
            .source
            .shared
            .lock()
            .map_err(|_| "state poisoned")?
            .retry
            .clear();
        assert!(fixture.source.poll(fixture.work(true)).is_err());
        let request = fixture.jobs.try_recv()?;
        assert_eq!(request.work.key(), key);
        request
            .reply
            .send(Ok(b"same grant".to_vec()))
            .map_err(|_| "receiver ended")?;
        assert_eq!(fixture.source.poll(fixture.work(true))?, b"same grant");
    }
    Ok(())
}

#[test]
fn test_cleanup_rejection_retains_work_until_positive_acknowledgement() -> Result {
    let mut fixture = Fixture::new();
    let key = fixture.work(false).key();
    fixture.inject(
        false,
        Err(Error::new(Category::PermissionDenied, "stale session")),
    )?;
    assert!(fixture.source.poll(fixture.work(false)).is_err());
    {
        let mut state = fixture.source.shared.lock().map_err(|_| "state poisoned")?;
        assert!(state.cleaned.is_empty());
        assert!(state.retry.contains_key(&key));
        state.retry.clear();
    }
    assert!(fixture.source.poll(fixture.work(false)).is_err());
    let request = fixture.jobs.try_recv()?;
    assert_eq!(request.work.key(), key);
    request
        .reply
        .send(Ok(b"null".to_vec()))
        .map_err(|_| "receiver ended")?;
    assert_eq!(fixture.source.poll(fixture.work(false))?, b"null");
    assert_eq!(fixture.source.poll(fixture.work(false))?, b"null");
    assert!(fixture.jobs.try_recv().is_err());
    Ok(())
}

#[test]
fn test_termination_cancels_inflight_launches_without_cancelling_a_newer_attempt() -> Result {
    let mut fixture = Fixture::new();
    let current_attempt = AttemptId::new();
    let newer = || Work::Launch {
        instance: fixture.owner.instance,
        attempt: current_attempt,
        command: NonZeroU64::MIN,
    };
    assert!(fixture.source.poll(fixture.work(true)).is_err());
    let old = fixture.jobs.try_recv()?;
    assert!(fixture.source.poll(newer()).is_err());
    let current = fixture.jobs.try_recv()?;
    let proof = WorkerRecord {
        instance: fixture.owner.instance,
        attempt: fixture.owner.attempt,
        host_boot_id: "fixture".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    };
    assert!(
        fixture
            .source
            .finish(fixture.owner.clone(), proof.clone())
            .is_err()
    );
    assert!(old.stop.is_cancelled());
    assert!(!current.stop.is_cancelled());
    assert!(old.reply.send(Ok(b"late grant".to_vec())).is_err());
    current
        .reply
        .send(Ok(b"current grant".to_vec()))
        .map_err(|_| "current launch cancelled")?;
    assert_eq!(fixture.source.poll(newer())?, b"current grant");
    let cleanup = fixture.jobs.try_recv()?;
    assert_eq!(cleanup.work.key(), fixture.work(false).key());
    cleanup
        .reply
        .send(Ok(b"null".to_vec()))
        .map_err(|_| "cleanup cancelled")?;
    fixture.source.finish(fixture.owner.clone(), proof)?;
    assert!(fixture.jobs.try_recv().is_err());
    Ok(())
}

#[test]
fn test_termination_discards_ready_launch_replies_and_retry_backoff_even_without_a_session()
-> Result {
    let fixture = Fixture::new();
    fixture.inject(true, Ok(b"ready grant".to_vec()))?;
    {
        let mut state = fixture.source.shared.lock().map_err(|_| "state poisoned")?;
        state.session = None;
        state.retry.insert(
            fixture.work(true).key(),
            Instant::now() + Duration::from_secs(1),
        );
    }
    let mut proof = WorkerRecord {
        instance: fixture.owner.instance,
        attempt: fixture.owner.attempt,
        host_boot_id: "fixture".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::Pending,
    };
    assert!(
        fixture
            .source
            .finish(fixture.owner.clone(), proof.clone())
            .is_err()
    );
    assert_eq!(
        fixture
            .source
            .shared
            .lock()
            .map_err(|_| "state poisoned")?
            .pending
            .len(),
        1
    );
    proof.cleanup = CleanupState::TerminationConfirmed;
    assert!(fixture.source.finish(fixture.owner.clone(), proof).is_err());
    let state = fixture.source.shared.lock().map_err(|_| "state poisoned")?;
    assert!(state.pending.is_empty() && state.retry.is_empty() && state.cleaned.is_empty());
    Ok(())
}

#[test]
fn test_unclassified_transport_errors_and_lost_responses_remain_pending() -> Result {
    let fixture = Fixture::new();
    fixture.inject(
        true,
        Err(io::Error::new(io::ErrorKind::ConnectionReset, "lost response").into()),
    )?;
    let error = fixture
        .source
        .poll(fixture.work(true))
        .err()
        .ok_or("transport failure admitted")?;
    assert_eq!(
        pending_reason(&error),
        Some(PendingReason::AuthorityUnavailable)
    );
    Ok(())
}
