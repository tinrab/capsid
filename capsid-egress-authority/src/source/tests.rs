use std::io;

use capsid_core::Category;
use capsid_error::{self as error, retained_category};
use capsid_model::{AgentId, AgentTag, NodeId, ObservedState, PendingReason, worker::CleanupState};

use super::*;
use crate::testing::Result;

const PENDING_DEADLINE: Duration = Duration::from_secs(3);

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

    fn launch(&self) -> Work {
        Work::Launch {
            instance: self.owner.instance,
            attempt: self.owner.attempt,
            command: NonZeroU64::MIN,
        }
    }

    fn cleanup(&self) -> Work {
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

    fn inject(&self, work: Work, result: error::Result<Vec<u8>>) -> Result {
        let (sender, reply) = oneshot::channel();
        sender.send(result).map_err(|_| "response channel closed")?;
        capsid_core::sync::lock(&self.source.shared).pending.insert(
            work.key(),
            Pending {
                deadline: Instant::now() + PENDING_DEADLINE,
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
        let sent = Error::new(code, "sensitive upstream diagnostic");
        let error = Error::response(sent.status(), &serde_json::to_vec(&sent)?);
        fixture.inject(fixture.launch(), Err(error))?;
        let rejected = fixture
            .source
            .poll(fixture.launch())
            .err()
            .ok_or("rejection was lost")?;
        assert_eq!(retained_category(&rejected), Some(code));
        assert!(!rejected.to_string().contains("sensitive"));
        let state = capsid_core::sync::lock(&fixture.source.shared);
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
        fixture.inject(fixture.launch(), Err(Error::new(code, "temporary")))?;
        let key = fixture.launch().key();
        let pending = fixture
            .source
            .poll(fixture.launch())
            .err()
            .ok_or("unexpected admission")?;
        assert_eq!(
            pending_reason(&pending),
            Some(PendingReason::AuthorityUnavailable)
        );
        assert!(fixture.source.poll(fixture.launch()).is_err());
        assert!(fixture.jobs.try_recv().is_err());
        capsid_core::sync::lock(&fixture.source.shared)
            .retry
            .clear();
        assert!(fixture.source.poll(fixture.launch()).is_err());
        let request = fixture.jobs.try_recv()?;
        assert_eq!(request.work.key(), key);
        request
            .reply
            .send(Ok(b"same grant".to_vec()))
            .map_err(|_| "receiver ended")?;
        assert_eq!(fixture.source.poll(fixture.launch())?, b"same grant");
    }
    Ok(())
}

#[test]
fn test_cleanup_rejection_retains_work_until_positive_acknowledgement() -> Result {
    let mut fixture = Fixture::new();
    let key = fixture.cleanup().key();
    fixture.inject(
        fixture.cleanup(),
        Err(Error::new(Category::PermissionDenied, "stale session")),
    )?;
    assert!(fixture.source.poll(fixture.cleanup()).is_err());
    {
        let mut state = capsid_core::sync::lock(&fixture.source.shared);
        assert!(state.cleaned.is_empty());
        assert!(state.retry.contains_key(&key));
        state.retry.clear();
    }
    assert!(fixture.source.poll(fixture.cleanup()).is_err());
    let request = fixture.jobs.try_recv()?;
    assert_eq!(request.work.key(), key);
    request
        .reply
        .send(Ok(b"null".to_vec()))
        .map_err(|_| "receiver ended")?;
    assert_eq!(fixture.source.poll(fixture.cleanup())?, b"null");
    assert_eq!(fixture.source.poll(fixture.cleanup())?, b"null");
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
    assert!(fixture.source.poll(fixture.launch()).is_err());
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
    assert_eq!(cleanup.work.key(), fixture.cleanup().key());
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
    fixture.inject(fixture.launch(), Ok(b"ready grant".to_vec()))?;
    {
        let mut state = capsid_core::sync::lock(&fixture.source.shared);
        state.session = None;
        state.retry.insert(
            fixture.launch().key(),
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
        capsid_core::sync::lock(&fixture.source.shared)
            .pending
            .len(),
        1
    );
    proof.cleanup = CleanupState::TerminationConfirmed;
    assert!(fixture.source.finish(fixture.owner.clone(), proof).is_err());
    let state = capsid_core::sync::lock(&fixture.source.shared);
    assert!(state.pending.is_empty() && state.retry.is_empty() && state.cleaned.is_empty());
    Ok(())
}

#[test]
fn test_unclassified_transport_errors_and_lost_responses_remain_pending() -> Result {
    let fixture = Fixture::new();
    fixture.inject(
        fixture.launch(),
        Err(io::Error::new(io::ErrorKind::ConnectionReset, "lost response").into()),
    )?;
    let error = fixture
        .source
        .poll(fixture.launch())
        .err()
        .ok_or("transport failure admitted")?;
    assert_eq!(
        pending_reason(&error),
        Some(PendingReason::AuthorityUnavailable)
    );
    Ok(())
}
