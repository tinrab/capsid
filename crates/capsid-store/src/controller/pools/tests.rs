use std::{collections::BTreeSet, slice};

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, InstanceSpec, NamedCreation, NodeId, ObservedState, OperationKind,
    RequestId, Valid,
    drain::{Blocker, DrainRequest, Phase},
    pool::{
        Claim, ClaimRequest, ClaimState, DeployRequest, End, Lease, LeaseState, Member,
        MemberState, Spec,
    },
    run::RunSource,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use crate::{
    ControllerStore,
    controller::pools::*,
    testing::{self, image_id, new_instance},
};

struct Fixture {
    directory: tempfile::TempDir,

    store: ControllerStore,

    pool: Pool,
}

fn running() -> ObservedState {
    ObservedState::Running {
        application_ready: true,
        readiness: None,
        sidecars: Vec::new(),
    }
}

fn deployment(
    image: char,
    change: impl FnOnce(&mut Spec),
) -> Result<(DeployRequest, InstanceSpec)> {
    let sandbox: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"source","image":image_id(image),"argv":["/bin/sleep","infinity"],"environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let mut spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"agents","image":"python","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    change(&mut spec);
    let request = DeployRequest {
        request_id: RequestId::new(),
        spec,
        recreate: false,
    };
    Ok((request, sandbox))
}

impl Fixture {
    fn create() -> Result<Self> {
        Self::with(|_| ())
    }

    fn with(change: impl FnOnce(&mut Spec)) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&Authority::isolated(
            &StateRoot::new(directory.path()).controller_db(),
        )?)?;
        let (request, sandbox) = deployment('a', change)?;
        let pool = store.deploy_pool(
            Valid::create(request)?,
            manifest()?,
            sandbox,
            UnixMillis::now(),
        )?;
        Ok(Self {
            directory,
            store,
            pool,
        })
    }

    fn reopen(self) -> Result<Self> {
        let path = StateRoot::new(self.directory.path()).controller_db();
        drop(self.store);
        Ok(Self {
            store: ControllerStore::open(&Authority::isolated(&path)?)?,
            ..self
        })
    }

    fn deploy(&mut self, request: DeployRequest, sandbox: InstanceSpec) -> Result<Pool> {
        Ok(self.store.deploy_pool(
            Valid::create(request)?,
            manifest()?,
            sandbox,
            UnixMillis::now(),
        )?)
    }

    fn allocate(&mut self) -> Result<Option<Member>> {
        Ok(self
            .store
            .allocate_pool_member(self.pool.id, UnixMillis::now())?)
    }

    fn ready_member(&mut self) -> Result<(Member, Instance)> {
        self.ready_member_on(testing::node())
    }

    fn ready_member_on(&mut self, node: NodeId) -> Result<(Member, Instance)> {
        let member = self.allocate()?.ok_or("member allocation refused")?;
        self.start(&member, node)
    }

    fn start(&mut self, member: &Member, node: NodeId) -> Result<(Member, Instance)> {
        self.store.begin_pool_member(member, UnixMillis::now())?;
        let intent = self
            .store
            .get_run_intent(member.run_request)?
            .ok_or("missing member intent")?;
        let RunSource::Resolved { manifest, spec } = intent.source else {
            return Err("wrong member source".into());
        };
        let instance = self
            .store
            .create_instance(
                new_instance(member.run_request, *spec)
                    .run(NamedCreation {
                        run: intent.run,
                        manifest,
                    })
                    .on(node),
            )?
            .instance;
        self.store
            .observe_instance(instance.id, instance.attempt, running(), UnixMillis::now())?;
        self.store.observe_pool_member(member, MemberState::Ready)?;
        let ready = members::find_member(&self.store.connection, member.run_request)?;
        Ok((ready, self.store.find_instance(instance.id)?))
    }

    fn state(&self, member: &Member) -> Result<MemberState> {
        Ok(members::find_member(&self.store.connection, member.run_request)?.state)
    }

    fn claim_for(&mut self, request: ClaimRequest) -> Result<Claim> {
        self.claim_on(request, &[testing::node()])
    }

    fn claim_on(&mut self, request: ClaimRequest, online: &[NodeId]) -> Result<Claim> {
        let online: BTreeSet<_> = online.iter().copied().collect();
        Ok(self.store.claim_pool(
            "agents",
            Valid::create(request)?,
            &online,
            UnixMillis::now(),
        )?)
    }

    fn claim(&mut self) -> Result<Claim> {
        self.claim_for(claim_request(0))
    }

    // Plays the worker's report about the lease of a claim's member.
    fn report(&mut self, claim: &Claim, state: LeaseState) -> Result<Claim> {
        let selection = claim.selection().ok_or("no member")?;
        let lease = Lease {
            lease: claim.id,
            attempt: selection.attempt,
            renewal: claim.renewal,
            state,
        };
        let tx = self.store.connection.write()?;
        observe_lease(&tx, selection.instance, Some(&lease))?;
        tx.commit()?;
        Ok(self.store.find_pool_claim(claim.request.request_id)?)
    }

    fn hold(&mut self, claim: &Claim) -> Result<Claim> {
        let expires_at = UnixMillis::now().after(claim.lease_ms);
        self.report(claim, LeaseState::Held { expires_at })
    }
}

fn manifest() -> Result<ContentDigest> {
    Ok(format!("sha256:{}", "c".repeat(64)).parse()?)
}

fn claim_request(wait_ms: u64) -> ClaimRequest {
    ClaimRequest {
        wait_ms: Some(wait_ms),
        ..ClaimRequest::new(RequestId::new())
    }
}

#[test]
fn test_pool_reserves_a_ready_member_exclusively_and_replays_the_same_claim() -> Result {
    let mut fixture = Fixture::create()?;
    let (_, instance) = fixture.ready_member()?;
    let first = fixture.claim()?;
    let selection = first.selection().ok_or("no member")?;
    assert!(matches!(first.state, ClaimState::Reserved { .. }));
    assert_eq!(
        (selection.instance, selection.attempt),
        (instance.id, instance.attempt)
    );
    assert!(
        matches!(fixture.claim(), Err(error) if error.to_string().contains("no member is ready"))
    );
    let replay = fixture.claim_for(first.request.clone())?;
    assert_eq!(replay.id, first.id);
    assert_eq!(replay.state, first.state);
    let mut conflicting = first.request.clone();
    conflicting.lease_ms = Some(1);
    assert!(fixture.claim_for(conflicting).is_err());
    Ok(())
}

#[test]
fn test_pool_release_is_attempt_fenced_and_old_claim_never_allocates_again() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let active = fixture.hold(&reserved)?;
    let selection = active.selection().ok_or("claim has no member")?.clone();
    let mut release = |attempt| {
        fixture
            .store
            .end_pool_claim(active.id.to_string(), End::Released, Some(attempt))
    };
    assert!(release(AttemptId::new()).is_err());
    let released = release(selection.attempt)?;
    assert_eq!(release(selection.attempt)?.state, released.state);
    fixture.ready_member()?;
    let replay = fixture.claim_for(active.request.clone())?;
    assert_eq!(replay.id, active.id);
    assert!(matches!(replay.state, ClaimState::Retiring { .. }));
    assert_eq!(replay.selection(), Some(&selection));
    Ok(())
}

#[test]
fn test_pool_waiter_cancellation_never_cancels_an_active_lease() -> Result {
    let mut fixture = Fixture::create()?;
    let waiting = fixture.claim_for(claim_request(5000))?;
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
    let active = fixture.hold(&reserved)?;
    let after_disconnect =
        fixture
            .store
            .end_pool_claim(active.id.to_string(), End::Cancelled, None)?;
    assert_eq!(after_disconnect.state, active.state);
    Ok(())
}

#[test]
fn test_pool_uncommitted_members_and_lifecycle_mutations_are_fenced() -> Result {
    let mut fixture = Fixture::create()?;
    let (_, instance) = fixture.ready_member()?;
    let lease = PoolAccess::Lease(UnixMillis::now());
    assert!(fixture.store.pool_access(instance.id, lease).is_err());
    let reserved = fixture.claim()?;
    assert!(fixture.store.pool_access(instance.id, lease).is_err());
    let active = fixture.hold(&reserved)?;
    fixture.store.pool_access(instance.id, lease)?;
    assert!(
        fixture
            .store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Stop,
                UnixMillis::now()
            )
            .is_err()
    );
    fixture
        .store
        .end_pool_claim(active.id.to_string(), End::Released, Some(instance.attempt))?;
    assert!(fixture.store.pool_access(instance.id, lease).is_err());
    Ok(())
}

#[test]
fn test_claims_survive_a_new_leader_in_every_state() -> Result {
    let mut fixture = Fixture::with(|spec| spec.max_total = 3)?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let active = fixture.hold(&reserved)?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let waiting = fixture.claim_for(claim_request(5000))?;

    let mut fixture = fixture.reopen()?;
    for claim in [&active, &reserved, &waiting] {
        let replay = fixture.claim_for(claim.request.clone())?;
        assert_eq!((replay.id, &replay.state), (claim.id, &claim.state));
    }

    // The new leader asks the worker again, with the same claim.
    let selection = reserved.selection().ok_or("no member")?;
    let arm = arm(&fixture.store.connection, selection.instance)?.ok_or("not armed again")?;
    assert_eq!((arm.lease, arm.attempt), (reserved.id, selection.attempt));
    assert!(fixture.hold(&reserved)?.settled());
    Ok(())
}

#[test]
fn test_a_member_that_may_have_been_armed_never_goes_back() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 2;
        spec.max_total = 4;
    })?;
    let (refusing, _) = fixture.ready_member()?;
    let (silent, _) = fixture.ready_member()?;
    let claim = fixture.claim_for(claim_request(60_000))?;
    assert_eq!(
        claim.selection().map(|selection| selection.member),
        Some(refusing.run_request)
    );
    let claim = fixture.report(&claim, LeaseState::Refused)?;
    assert_eq!(claim.state, ClaimState::Waiting);
    assert_eq!(fixture.state(&refusing)?, MemberState::Retiring);

    let online = BTreeSet::from([testing::node()]);
    let request = claim.request.request_id;
    let now = UnixMillis::now();
    fixture.store.assign_pool_claim(request, &online, now)?;
    fixture.store.abandon_pool_reservation(request, now)?;
    let claim = fixture.store.find_pool_claim(request)?;
    assert_eq!(
        claim.selection().map(|selection| selection.member),
        Some(silent.run_request)
    );
    fixture
        .store
        .abandon_pool_reservation(request, now.after(60_000))?;
    assert_eq!(fixture.state(&silent)?, MemberState::Retiring);
    assert_eq!(
        fixture.store.find_pool_claim(request)?.state,
        ClaimState::Waiting
    );
    Ok(())
}

#[test]
fn test_a_claims_secrets_belong_to_its_member_only_while_it_holds_it() -> Result {
    let mut fixture = Fixture::create()?;
    let (_, instance) = fixture.ready_member()?;
    let mut request = claim_request(0);
    request.settings.secrets = serde_json::from_value(serde_json::json!({
        "environment": {"TOKEN": "token"}
    }))?;
    let granted = |fixture: &Fixture| -> Result<bool> {
        Ok(!delivered_secrets(&fixture.store.connection, &instance)?.is_empty())
    };
    assert!(!granted(&fixture)?);
    let claim = fixture.claim_for(request)?;
    assert!(granted(&fixture)?);

    // The claim ends with the reason when its member can't take the settings on.
    let waiting = Some("secret token was not found".to_owned());
    let arming = LeaseState::Arming {
        waiting: waiting.clone(),
    };
    assert!(!fixture.report(&claim, arming)?.settled());
    let request = claim.request.request_id;
    fixture
        .store
        .abandon_pool_reservation(request, UnixMillis::now().after(60_000))?;
    let ended = fixture.store.find_pool_claim(request)?;
    assert!(matches!(
        ended.state,
        ClaimState::Retiring {
            reason: End::Unavailable,
            ..
        }
    ));
    assert_eq!(ended.detail, waiting);
    assert!(!granted(&fixture)?);
    Ok(())
}

#[test]
fn test_a_drain_waits_for_a_claimed_member() -> Result {
    let mut fixture = Fixture::create()?;
    let (_, instance) = fixture.ready_member()?;
    let reserved = fixture.claim()?;
    fixture.hold(&reserved)?;
    let drain = fixture.store.drain_node(
        instance.worker,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::now(),
    )?;
    assert_eq!(drain.phase, Phase::Draining);
    assert!(matches!(
        drain.blockers.as_slice(),
        [Blocker::Lease { instance: claimed }] if *claimed == instance.id
    ));
    Ok(())
}

#[test]
fn test_waiting_members_give_way_to_any_work_and_claimed_ones_do_not() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 2;
        spec.max_total = 2;
    })?;
    let node = testing::node();
    let mut worker = testing::candidate(node);
    worker.report.capacity.vcpus = 2;
    let (claimed, _) = fixture.ready_member()?;
    fixture.claim()?;
    let (waiting, _) = fixture.ready_member()?;
    let mut place = |name: &str, request| {
        let mut spec = testing::small_spec(name);
        spec.resources.vcpus = 1;
        fixture
            .store
            .create_instance(new_instance(request, spec).scheduled(slice::from_ref(&worker)))
    };
    let request = RequestId::new();
    assert!(place("work", request).is_err());
    assert!(place("more", RequestId::new()).is_err());
    assert_eq!(fixture.state(&waiting)?, MemberState::Retiring);
    assert!(matches!(
        fixture.state(&claimed)?,
        MemberState::Assigned { .. }
    ));
    Ok(())
}

#[test]
fn test_a_surplus_member_is_either_claimed_or_removed() -> Result {
    for claimed_first in [true, false] {
        let mut fixture = Fixture::create()?;
        let (member, _) = fixture.ready_member()?;
        let (request, sandbox) = deployment('a', |spec| spec.ready = 0)?;
        fixture.deploy(request, sandbox)?;
        if claimed_first {
            let claim = fixture.claim()?;
            fixture.store.trim_pool(fixture.pool.id)?;
            assert!(matches!(
                fixture.state(&member)?,
                MemberState::Assigned { .. }
            ));
            assert!(matches!(
                fixture.hold(&claim)?.state,
                ClaimState::Active { .. }
            ));
        } else {
            fixture.store.trim_pool(fixture.pool.id)?;
            assert_eq!(fixture.state(&member)?, MemberState::Retiring);
            assert!(fixture.claim().is_err());
        }
    }
    Ok(())
}
