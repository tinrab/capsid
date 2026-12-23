use std::{collections::BTreeSet, num::NonZeroU16, slice};

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, InstanceSpec, NamedCreation, NodeId, ObservedState, OperationKind,
    RequestId, Valid,
    drain::{Blocker, DrainRequest, Phase},
    pool::{
        Change, Claim, ClaimRequest, ClaimState, DeployRequest, End, Lease, LeaseState, Member,
        MemberState, RenewRequest, Spec,
    },
    run::RunSource,
    time::UnixMillis,
};
use capsid_placement::Candidate;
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
fn test_pool_retiring_and_leased_members_hold_the_total_capacity_limit() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    fixture.claim()?;
    let (second, _) = fixture.ready_member()?;
    fixture
        .store
        .observe_pool_member(&second, MemberState::Retiring)?;
    assert!(fixture.allocate()?.is_none());
    assert_eq!(fixture.store.inspect_pool("agents")?.members.len(), 2);
    Ok(())
}

#[test]
fn test_a_member_launches_the_pools_pinned_spec_unchanged() -> Result {
    let mut fixture = Fixture::create()?;
    let member = fixture.allocate()?.ok_or("no member")?;
    fixture
        .store
        .begin_pool_member(&member, UnixMillis::now())?;
    let intent = fixture
        .store
        .get_run_intent(member.run_request)?
        .ok_or("missing pinned launch")?;
    assert!(
        matches!(&intent.source, RunSource::Resolved { manifest, .. } if *manifest == fixture.pool.manifest)
    );
    let mut run = intent.run;
    run.launch
        .environment
        .insert("CHANGED".into(), "yes".into());
    assert!(
        fixture
            .store
            .begin_run(member.run_request, run, intent.source, UnixMillis::now())
            .is_err()
    );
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
fn test_a_renewal_settles_once_the_worker_starts_the_lease_anew() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.ready_member()?;
    let reserved = fixture.claim()?;
    let active = fixture.hold(&reserved)?;
    let mut renew = |lease_ms| {
        fixture.store.renew_pool_claim(
            active.id.to_string(),
            &RenewRequest { lease_ms },
            UnixMillis::now(),
        )
    };
    assert!(renew(Some(u64::MAX)).is_err());
    let renewed = renew(Some(1000))?;
    assert!(!renewed.settled());
    assert_eq!((renewed.renewal, renewed.lease_ms), (1, 1000));
    // A report that the worker sent before it heard of the renewal.
    assert!(
        !fixture
            .hold(&Claim {
                renewal: 0,
                ..renewed.clone()
            })?
            .settled()
    );
    assert!(fixture.hold(&renewed)?.settled());

    let expired = fixture.report(&renewed, LeaseState::Expired)?;
    assert!(matches!(
        expired.state,
        ClaimState::Retiring {
            reason: End::Expired,
            ..
        }
    ));
    assert!(
        fixture
            .store
            .renew_pool_claim(
                active.id.to_string(),
                &RenewRequest { lease_ms: None },
                UnixMillis::now()
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_claim_takes_the_oldest_member_of_the_fullest_worker_it_can_reach() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 4;
        spec.max_total = 8;
    })?;
    let (few, many, draining) = (NodeId::new(), NodeId::new(), NodeId::new());
    fixture.ready_member_on(few)?;
    let (oldest, _) = fixture.ready_member_on(many)?;
    fixture.ready_member_on(many)?;
    let (leaving, _) = fixture.ready_member_on(draining)?;
    let chosen = |claim: Claim| claim.selection().map(|selection| selection.member);
    let first = fixture.claim_on(claim_request(0), &[few, many, draining])?;
    assert_eq!(chosen(first), Some(oldest.run_request));

    fixture.store.drain_node(
        draining,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::now(),
    )?;
    assert!(fixture.claim_on(claim_request(0), &[draining]).is_err());
    fixture.store.trim_pool(fixture.pool.id)?;
    assert_eq!(fixture.state(&leaving)?, MemberState::Retiring);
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

// Starts a new member on the worker that placement picks.
fn place_member(fixture: &mut Fixture, workers: &[Candidate]) -> Result {
    let member = fixture.allocate()?.ok_or("no member")?;
    fixture
        .store
        .begin_pool_member(&member, UnixMillis::now())?;
    let intent = fixture
        .store
        .get_run_intent(member.run_request)?
        .ok_or("missing member intent")?;
    let RunSource::Resolved { manifest, spec } = intent.source else {
        return Err("wrong member source".into());
    };
    let run = NamedCreation {
        run: intent.run,
        manifest,
    };
    fixture.store.create_instance(
        new_instance(member.run_request, *spec)
            .run(run)
            .scheduled(workers),
    )?;
    Ok(())
}

#[test]
fn test_a_pool_holds_max_per_worker_for_its_members() -> Result {
    let mut fixture = Fixture::create()?;
    let (request, mut sandbox) = deployment('a', |spec| {
        spec.ready = 3;
        spec.max_total = 3;
        spec.placement.max_per_worker = NonZeroU16::new(1);
    })?;
    sandbox.placement = request.spec.placement.clone();
    fixture.pool = fixture.deploy(request, sandbox)?;
    let workers = [NodeId::new(), NodeId::new()].map(testing::candidate);
    place_member(&mut fixture, &workers)?;
    place_member(&mut fixture, &workers)?;
    assert!(place_member(&mut fixture, &workers).is_err());
    Ok(())
}

#[test]
fn test_members_spread_over_the_workers() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 4;
        spec.max_total = 4;
    })?;
    let workers = [NodeId::new(), NodeId::new()].map(testing::candidate);
    for _ in 0..4 {
        place_member(&mut fixture, &workers)?;
    }
    let members = count_by_worker(&fixture.store.connection, fixture.pool.id)?;
    assert_eq!(members.into_values().collect::<Vec<_>>(), [2, 2]);
    Ok(())
}

#[test]
fn test_an_empty_pool_starts_a_member_for_each_waiting_claim_up_to_its_maximum() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 0;
        spec.max_total = 2;
    })?;
    assert!(fixture.allocate()?.is_none());
    for _ in 0..3 {
        fixture.claim_for(claim_request(60_000))?;
    }
    assert!(fixture.allocate()?.is_some());
    assert!(fixture.allocate()?.is_some());
    assert!(fixture.allocate()?.is_none(), "beyond max_total");
    for claim in fixture.store.list_pool_claims(fixture.pool.id)? {
        fixture
            .store
            .end_pool_claim(claim.request.request_id, End::Cancelled, None)?;
    }
    fixture.store.trim_pool(fixture.pool.id)?;
    assert_eq!(fixture.store.inspect_pool("agents")?.counts.starting, 0);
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

#[test]
fn test_a_pool_starts_few_members_at_a_time_and_says_what_it_waits_for() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 8;
        spec.max_total = 8;
    })?;
    for _ in 0..pool::MAX_STARTING {
        assert!(fixture.allocate()?.is_some());
    }
    assert!(fixture.allocate()?.is_none());
    let inspection = fixture.store.inspect_pool("agents")?;
    assert_eq!(inspection.target, 8);
    assert_eq!(
        inspection.obstacle.as_deref(),
        Some("its members are still starting")
    );
    Ok(())
}

#[test]
fn test_a_deploy_replaces_waiting_members_one_at_a_time() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 2;
        spec.max_total = 3;
    })?;
    let (first, _) = fixture.ready_member()?;
    let (second, _) = fixture.ready_member()?;
    let (same, sandbox) = deployment('a', |spec| {
        spec.ready = 2;
        spec.max_total = 3;
    })?;
    let unchanged = fixture.deploy(same, sandbox)?;
    assert_eq!((unchanged.id, unchanged.revision), (fixture.pool.id, 1));
    assert!(fixture.allocate()?.is_none());

    let (next, sandbox) = deployment('b', |spec| {
        spec.ready = 2;
        spec.max_total = 3;
    })?;
    assert_eq!(fixture.deploy(next, sandbox)?.revision, 2);
    let replacement = fixture.allocate()?.ok_or("no replacement")?;
    assert!(fixture.allocate()?.is_none(), "replaced two at once");
    fixture.store.trim_pool(fixture.pool.id)?;
    assert_eq!(fixture.state(&first)?, MemberState::Ready);
    fixture.start(&replacement, testing::node())?;
    fixture.store.trim_pool(fixture.pool.id)?;
    assert_eq!(fixture.state(&first)?, MemberState::Retiring);
    assert_eq!(fixture.state(&second)?, MemberState::Ready);

    // A claim prefers the new revision.
    let claim = fixture.claim()?;
    assert_eq!(
        claim.selection().map(|selection| selection.member),
        Some(replacement.run_request)
    );
    Ok(())
}

#[test]
fn test_a_full_pool_stops_an_old_member_before_it_starts_a_new_one() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 2;
        spec.max_total = 2;
    })?;
    fixture.ready_member()?;
    fixture.ready_member()?;
    let (next, sandbox) = deployment('b', |spec| {
        spec.ready = 2;
        spec.max_total = 2;
    })?;
    fixture.deploy(next, sandbox)?;
    for _ in 0..2 {
        fixture.store.trim_pool(fixture.pool.id)?;
        assert!(fixture.allocate()?.is_none());
        assert_eq!(fixture.store.inspect_pool("agents")?.counts.retiring, 1);
    }
    Ok(())
}

#[test]
fn test_recreating_replaces_every_waiting_member_and_no_claimed_one() -> Result {
    let mut fixture = Fixture::with(|spec| {
        spec.ready = 2;
        spec.max_total = 4;
    })?;
    let (claimed, _) = fixture.ready_member()?;
    fixture.claim()?;
    let (waiting, _) = fixture.ready_member()?;
    let (mut again, sandbox) = deployment('a', |spec| spec.max_total = 4)?;
    again.recreate = true;
    fixture.deploy(again, sandbox)?;
    assert_eq!(fixture.state(&waiting)?, MemberState::Retiring);
    assert!(matches!(
        fixture.state(&claimed)?,
        MemberState::Assigned { .. }
    ));
    Ok(())
}

#[test]
fn test_pool_failure_stop_survives_reopen_and_requires_explicit_resume() -> Result {
    let mut fixture = Fixture::create()?;
    let mut failed = fixture.pool.clone();
    failed.failures = 5;
    failed.retry_at = Some(UnixMillis::now().after(1000));
    failed.blocked = Some("replenishment stopped after five failures; resume to retry".into());
    fixture
        .store
        .observe_pool(&fixture.pool, &failed, UnixMillis::now())?;
    let mut fixture = fixture.reopen()?;
    let later = UnixMillis::now().after(60_000);
    let store = &mut fixture.store;
    assert!(store.allocate_pool_member(failed.id, later)?.is_none());
    assert!(store.list_pool_members(failed.id)?.is_empty());
    let resume = pool::ChangeRequest {
        request_id: RequestId::new(),
        change: Change::Resume,
    };
    let resumed = store.change_pool("agents", &resume, later)?;
    let replayed = store.change_pool(resumed.id, &resume, later)?;
    assert_eq!((replayed.id, replayed.state), (resumed.id, State::Active));
    assert!(store.change_pool("others", &resume, later).is_err());
    assert!(store.allocate_pool_member(failed.id, later)?.is_some());
    assert_eq!(store.find_pool("agents")?.failures, 0);
    Ok(())
}

#[test]
fn test_a_pool_keeps_a_bounded_history_of_ended_claims() -> Result {
    let mut fixture = Fixture::create()?;
    let mut first = None;
    for _ in 0..claims::MAX_ENDED_CLAIMS + 8 {
        let waiting = fixture.claim_for(claim_request(5000))?;
        fixture
            .store
            .end_pool_claim(waiting.id.to_string(), End::Cancelled, None)?;
        first.get_or_insert(waiting.request.request_id);
    }

    let kept = fixture.store.list_pool_claims(fixture.pool.id)?;
    assert_eq!(kept.len(), usize::try_from(claims::MAX_ENDED_CLAIMS)?);
    let first = first.ok_or("no claim was made")?;
    assert!(fixture.store.find_pool_claim(first).is_err());
    Ok(())
}
