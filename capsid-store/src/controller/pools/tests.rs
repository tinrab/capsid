use capsid_authority::Authority;
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, Instance, InstanceSpec, NamedCreation, ObservedState, OperationKind, RequestId,
    Valid,
    checkpoint::Artifact,
    pool::{Change, Claim, ClaimRequest, ClaimState, End, Member, MemberState},
    run::RunSource,
    template::{CreateRequest, Manifest, State},
    time::UnixMillis,
    versions,
};

use crate::{
    ControllerStore, NewInstance,
    controller::pools::*,
    testing::{Result, image_id},
};

struct Fixture {
    _directory: tempfile::TempDir,
    store: ControllerStore,
    pool: Pool,
}

impl Fixture {
    fn create() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let mut store =
            ControllerStore::open(&Authority::isolated(&directory.path().controller_db())?)?;
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"source","image":image_id('a'),"argv":["/bin/sleep","infinity"],"environment":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        let source = store
            .create_instance(NewInstance::new(RequestId::new(), spec.clone()))?
            .instance;
        store.request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
        store.observe_instance(
            source.id,
            source.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        let creating = store.create_template(
            &CreateRequest {
                request_id: RequestId::new(),
                instance: source.id.to_string(),
                name: Some("python".into()),
            },
            128 * 1024 * 1024,
        )?;
        let mut template = creating.clone();
        let artifact = Artifact {
            size_bytes: 32 * 1024 * 1024,
            digest: image_id('b'),
        };
        template.state = State::Ready;
        template.manifest = Some(Manifest {
            version: versions::STATE_RECORD,
            id: template.id,
            image: template.image.clone(),
            private_disk: artifact.clone(),
            kernel: artifact.clone(),
            runtime: artifact.clone(),
            application: artifact,
        });
        store.observe_template(&creating, &template)?;
        let input: pool::Spec = serde_json::from_value(serde_json::json!({
            "name":"agents","template":"python","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        let pool = store.create_pool(
            RequestId::new(),
            Valid::create(input)?,
            template.id,
            format!("sha256:{}", "c".repeat(64)).parse()?,
            spec,
        )?;
        Ok(Self {
            _directory: directory,
            store,
            pool,
        })
    }

    fn ready_member(&mut self) -> Result<(Member, Instance)> {
        let member = self
            .store
            .allocate_pool_member(self.pool.id, &capsid_host::boot_time()?)?
            .ok_or("member allocation refused")?;
        self.store.begin_pool_member(&member)?;
        let intent = self
            .store
            .get_run_intent(member.run_request)?
            .ok_or("missing member intent")?;
        let RunSource::Template { manifest, spec, .. } = intent.source else {
            return Err("wrong member source".into());
        };
        let instance = self
            .store
            .create_instance(
                NewInstance::new(member.run_request, *spec).run(NamedCreation {
                    run: intent.run,
                    manifest,
                }),
            )?
            .instance;
        self.store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        self.store
            .observe_pool_member(&member, MemberState::Ready)?;
        let ready = members::member(&self.store.connection, member.run_request)?;
        Ok((ready, self.store.find_instance(instance.id)?))
    }

    fn claim(&mut self) -> Result<Claim> {
        Ok(self.store.claim_pool(
            "agents",
            ClaimRequest {
                request_id: RequestId::new(),
                lease_ms: None,
                wait_ms: 0,
            },
            &capsid_host::boot_time()?,
            UnixMillis::from_ms(0),
        )?)
    }
}

#[test]
fn test_pool_reserves_a_ready_member_exclusively_and_replays_the_same_claim() -> Result {
    let mut fixture = Fixture::create()?;
    let (_, instance) = fixture.ready_member()?;
    let first = fixture.claim()?;
    assert!(
        matches!(&first.state,ClaimState::Reserved { selection } if selection.instance == instance.id && selection.attempt == instance.attempt)
    );
    assert!(matches!(fixture.claim(),Err(error) if error.to_string().contains("no ready member")));
    let replay = fixture.store.claim_pool(
        "agents",
        first.request.clone(),
        &capsid_host::boot_time()?,
        UnixMillis::from_ms(999),
    )?;
    assert_eq!(replay.id, first.id);
    assert_eq!(replay.state, first.state);
    let mut conflicting = first.request.clone();
    conflicting.lease_ms = Some(1);
    assert!(
        fixture
            .store
            .claim_pool(
                "agents",
                conflicting,
                &capsid_host::boot_time()?,
                UnixMillis::from_ms(0)
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_pool_release_is_attempt_fenced_and_old_claim_never_allocates_again() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let active = fixture
        .store
        .activate_pool_claim(reserved.request.request_id)?;
    let ClaimState::Active { selection } = active.state else {
        return Err("claim did not activate".into());
    };
    assert!(
        fixture
            .store
            .end_pool_claim(active.id.to_string(), End::Released, Some(AttemptId::new()))
            .is_err()
    );
    let released = fixture.store.end_pool_claim(
        active.id.to_string(),
        End::Released,
        Some(selection.attempt),
    )?;
    let repeated = fixture.store.end_pool_claim(
        active.id.to_string(),
        End::Released,
        Some(selection.attempt),
    )?;
    assert_eq!(repeated.state, released.state);
    fixture.ready_member()?;
    let replay = fixture.store.claim_pool(
        "agents",
        active.request,
        &capsid_host::boot_time()?,
        UnixMillis::from_ms(0),
    )?;
    assert_eq!(replay.id, active.id);
    assert!(
        matches!(replay.state,ClaimState::Retiring { selection:ref previous,.. } if previous == &selection)
    );
    Ok(())
}

#[test]
fn test_pool_retiring_and_leased_members_hold_the_total_capacity_limit() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    fixture.claim()?;
    let (second, _) = fixture.ready_member()?;
    fixture
        .store
        .observe_pool_member(&second, MemberState::Retiring)?;
    assert!(
        fixture
            .store
            .allocate_pool_member(fixture.pool.id, &capsid_host::boot_time()?)?
            .is_none()
    );
    assert_eq!(fixture.store.inspect_pool("agents")?.members.len(), 2);
    Ok(())
}

#[test]
fn test_empty_pool_pins_a_deleting_template_and_replenishes_from_its_accepted_source() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.store.remove_template("python", RequestId::new())?;
    let inspection = fixture.store.inspect_template("python")?;
    assert_eq!(inspection.pool_consumers, vec![fixture.pool.id]);
    let member = fixture
        .store
        .allocate_pool_member(fixture.pool.id, &capsid_host::boot_time()?)?
        .ok_or("no member")?;
    fixture.store.begin_pool_member(&member)?;
    let intent = fixture
        .store
        .get_run_intent(member.run_request)?
        .ok_or("missing pinned launch")?;
    assert!(
        matches!(intent.source,RunSource::Template { template,.. } if template == fixture.pool.template)
    );
    let mut run = intent.run;
    run.launch
        .environment
        .insert("CHANGED".into(), "yes".into());
    assert!(
        fixture
            .store
            .begin_run(member.run_request, run, intent.source)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_pool_waiter_cancellation_never_cancels_an_active_lease() -> Result {
    let mut fixture = Fixture::create()?;
    let waiting = fixture.store.claim_pool(
        "agents",
        ClaimRequest {
            request_id: RequestId::new(),
            lease_ms: None,
            wait_ms: 5000,
        },
        &capsid_host::boot_time()?,
        UnixMillis::from_ms(0),
    )?;
    let cancelled = fixture
        .store
        .end_pool_claim(waiting.id.to_string(), End::Cancelled, None)?;
    assert!(matches!(
        cancelled.state,
        ClaimState::Ended {
            selection: None,
            reason: End::Cancelled
        }
    ));
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let active = fixture
        .store
        .activate_pool_claim(reserved.request.request_id)?;
    let after_disconnect =
        fixture
            .store
            .end_pool_claim(active.id.to_string(), End::Cancelled, None)?;
    assert_eq!(after_disconnect.state, active.state);
    assert_eq!(
        fixture
            .store
            .find_pool_claim(waiting.request.request_id)?
            .state,
        cancelled.state
    );
    Ok(())
}

#[test]
fn test_pool_uncommitted_members_and_lifecycle_mutations_are_fenced() -> Result {
    let mut fixture = Fixture::create()?;
    let (_, instance) = fixture.ready_member()?;
    let boot = capsid_host::boot_time()?;
    let lease = PoolAccess::Lease(&boot);
    assert!(fixture.store.pool_access(instance.id, lease).is_err());
    let reserved = fixture.claim()?;
    assert!(fixture.store.pool_access(instance.id, lease).is_err());
    fixture
        .store
        .activate_pool_claim(reserved.request.request_id)?;
    fixture.store.pool_access(instance.id, lease)?;
    assert!(
        fixture
            .store
            .request_operation(instance.id, RequestId::new(), OperationKind::Stop)
            .is_err()
    );
    fixture.store.end_pool_claim(
        reserved.id.to_string(),
        End::Released,
        Some(instance.attempt),
    )?;
    assert!(fixture.store.pool_access(instance.id, lease).is_err());
    Ok(())
}

#[test]
fn test_pool_claim_recovery_preserves_captured_attempt_and_deadline() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let accepted = fixture
        .store
        .activate_pool_claim(reserved.request.request_id)?;
    let path = fixture._directory.path().controller_db();
    drop(fixture.store);
    let mut recovered = ControllerStore::open(&Authority::isolated(&path)?)?;
    recovered.recover_pool_waiters()?;
    let replay = recovered.claim_pool(
        "agents",
        accepted.request,
        &capsid_host::boot_time()?,
        UnixMillis::from_ms(999999),
    )?;
    assert_eq!(replay.id, accepted.id);
    assert_eq!(replay.state, accepted.state);
    Ok(())
}

#[test]
fn test_pool_restart_cancels_uncommitted_claims_and_retains_their_cleanup_ownership() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let queued = fixture.store.claim_pool(
        "agents",
        ClaimRequest {
            request_id: RequestId::new(),
            lease_ms: None,
            wait_ms: 5000,
        },
        &capsid_host::boot_time()?,
        UnixMillis::from_ms(0),
    )?;
    fixture.store.recover_pool_waiters()?;
    let cancelled = fixture.store.find_pool_claim(reserved.request.request_id)?;
    assert!(matches!(
        cancelled.state,
        ClaimState::Retiring {
            reason: End::Cancelled,
            ..
        }
    ));
    assert!(matches!(
        fixture
            .store
            .find_pool_claim(queued.request.request_id)?
            .state,
        ClaimState::Ended {
            selection: None,
            reason: End::Cancelled
        }
    ));
    assert!(
        fixture
            .store
            .allocate_pool_member(fixture.pool.id, &capsid_host::boot_time()?)?
            .is_some()
    );
    assert_eq!(fixture.store.inspect_pool("agents")?.counts.total, 2);
    Ok(())
}

#[test]
fn test_pool_failure_stop_survives_reopen_and_requires_explicit_resume() -> Result {
    let fixture = Fixture::create()?;
    let mut store = fixture.store;
    let mut failed = fixture.pool.clone();
    failed.failures = 5;
    failed.retry_at = Some(capsid_host::boot_time()?.after(1000));
    failed.blocked = Some("replenishment stopped after five failures; resume to retry".into());
    store.observe_pool(&fixture.pool, &failed)?;
    let path = fixture._directory.path().controller_db();
    drop(store);
    let mut recovered = ControllerStore::open(&Authority::isolated(&path)?)?;
    let later = capsid_host::boot_time()?.after(60_000);
    assert!(recovered.allocate_pool_member(failed.id, &later)?.is_none());
    assert!(recovered.list_pool_members(failed.id)?.is_empty());
    recovered.put_pool(
        "agents",
        pool::ChangeRequest {
            request_id: RequestId::new(),
            change: Change::Resume,
        },
    )?;
    assert!(recovered.allocate_pool_member(failed.id, &later)?.is_some());
    assert_eq!(recovered.find_pool("agents")?.failures, 0);
    Ok(())
}

#[test]
fn test_a_pool_keeps_a_bounded_history_of_ended_claims() -> Result {
    let mut fixture = Fixture::create()?;
    let boot = capsid_host::boot_time()?;
    let mut first = None;
    for _ in 0..claims::MAX_ENDED_CLAIMS + 8 {
        let waiting = fixture.store.claim_pool(
            "agents",
            ClaimRequest {
                request_id: RequestId::new(),
                lease_ms: None,
                wait_ms: 5000,
            },
            &boot,
            UnixMillis::from_ms(0),
        )?;
        fixture
            .store
            .end_pool_claim(waiting.id.to_string(), End::Cancelled, None)?;
        first.get_or_insert(waiting.request.request_id);
    }

    let kept = fixture.store.list_pool_claims(fixture.pool.id)?;
    assert_eq!(kept.len(), claims::MAX_ENDED_CLAIMS as usize);
    let first = first.ok_or("no claim was made")?;
    assert!(fixture.store.find_pool_claim(first).is_err());
    Ok(())
}
