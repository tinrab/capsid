use std::{collections::BTreeSet, slice};

use capsid_core::testing::Result;
use capsid_model::{
    CallId, DesiredState, Instance, InstanceSpec, NamedCreation, NodeId, ObservedState,
    OperationKind, ProjectId, RequestId, RunSpec, TokenId, Valid,
    access::{Object, Principal},
    event::Kind,
    function::{
        Call, CallState, CallStateKind, Content, DEFAULT_KEEP_MS, DeployRequest, Format,
        MAX_LOSSES, MAX_STEPS, NewCall, Next, Outcome, PARAMETERS_VARIABLE, Parameters, Receipt,
        Report, Runner, RunnerState, ScaleRequest, SendRequest, Spec, StepName, Stored,
        StreamRequest, SubmitRequest, Verdict, Work,
    },
    gpu,
    placement::Class,
    profile::{PolicyUpdate, ProfileUpdate},
    run::RunSource,
    testing::gpu as testing_gpu,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use crate::{
    ControllerStore, EventFilter, NewInstance, Scope,
    controller::functions::*,
    testing::{self, image_id, new_instance},
};

// The default of `idle_ms`.
const IDLE_MS: u64 = 60_000;

struct Fixture {
    store: ControllerStore,

    function: Function,

    now: UnixMillis,
}

fn definition(change: impl FnOnce(&mut Spec)) -> Result<(Valid<DeployRequest>, InstanceSpec)> {
    let sandbox = serde_json::from_value(serde_json::json!({
        "name": "source", "image": image_id('a'), "argv": ["/runner"], "environment": {},
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
    }))?;
    let mut spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "square", "image": "python",
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
    }))?;
    change(&mut spec);
    let request = Valid::create(DeployRequest {
        spec,
        lease_ms: None,
    })?;
    Ok((request, sandbox))
}

fn stored(content: &[u8]) -> Stored {
    Stored {
        format: Format::Json,
        content: Content::Inline(content.to_vec()),
    }
}

impl Fixture {
    fn create(change: impl FnOnce(&mut Spec)) -> Result<Self> {
        let mut store = testing::store()?;
        let now = UnixMillis::now();
        let (request, sandbox) = definition(change)?;
        let function =
            store.deploy_function(&request, ContentDigest::of(b"manifest"), sandbox, now)?;
        Ok(Self {
            store,
            function,
            now,
        })
    }

    fn submit(&mut self, count: usize) -> Result<Vec<CallId>> {
        let calls: Vec<_> = (0..count)
            .map(|input| NewCall {
                stream: false,
                parameters: Default::default(),
                id: CallId::new(),
                input: stored(input.to_string().as_bytes()),
            })
            .collect();
        let ids = calls.iter().map(|call| call.id).collect();
        let request = SubmitRequest {
            calls,
            keep_ms: None,
            batch: false,
        };
        // Sending the same calls again adds none.
        self.store.submit_calls("square", &request, self.now)?;
        self.store.submit_calls("square", &request, self.now)?;
        Ok(ids)
    }

    fn size(&mut self) -> Result<Vec<Runner>> {
        Ok(self.store.size_function(self.function.id, self.now)?)
    }

    fn start(&mut self, runner: &Runner) -> Result<Instance> {
        self.store
            .begin_runner(runner.run_request, UnixMillis::now())?;
        let intent = self
            .store
            .get_run_intent(runner.run_request)?
            .ok_or("missing intent")?;
        let RunSource::Resolved { manifest, spec } = intent.source else {
            return Err("wrong source".into());
        };
        let creation = new_instance(runner.run_request, *spec).run(NamedCreation {
            run: intent.run,
            manifest,
        });
        let instance = self.store.create_instance(creation)?.instance;
        let running = ObservedState::Running {
            application_ready: false,
            readiness: None,
            sidecars: Vec::new(),
        };
        self.store
            .observe_instance(instance.id, instance.attempt, running, UnixMillis::now())?;
        Ok(self.store.find_instance(instance.id)?)
    }

    fn started(&mut self) -> Result<(Runner, Instance)> {
        let runner = self.size()?.pop().ok_or("no sandbox was added")?;
        let instance = self.start(&runner)?;
        Ok((runner, instance))
    }

    fn next(&mut self, instance: &Instance, holding: &[CallId]) -> Result<Next<Stored>> {
        let holding = holding.iter().copied().collect();
        Ok(self.store.next_call(instance, &holding, 7, self.now)?)
    }

    fn take(&mut self, instance: &Instance, holding: &[CallId]) -> Result<Work<Stored>> {
        match self.next(instance, holding)? {
            Next::Call(work) => Ok(work),
            other => Err(format!("expected a call, got {other:?}").into()),
        }
    }

    fn report(&mut self, instance: &Instance, call: CallId, verdict: Verdict) -> Result {
        let report = Report {
            call,
            verdict,
            payload: stored(b"answer"),
            output_to: 11,
        };
        Ok(self.store.report_call(instance, &report, self.now)?)
    }

    fn call(&self, id: CallId) -> Result<Call> {
        Ok(self.store.find_call(id)?)
    }

    fn outcome(&self, id: CallId) -> Result<Outcome> {
        match self.call(id)?.state {
            CallState::Finished { outcome, .. } => Ok(outcome),
            other => Err(format!("the call is {}", other.kind()).into()),
        }
    }

    fn runner(&self, runner: &Runner) -> Result<RunnerState> {
        self.store
            .list_function_runners(self.function.id)?
            .into_iter()
            .find(|found| found.run_request == runner.run_request)
            .map(|found| found.state)
            .ok_or_else(|| "no such sandbox".into())
    }
}

#[test]
fn test_each_call_gets_its_own_sandbox_and_one_result() -> Result {
    let mut fixture = Fixture::create(|spec| spec.max_sandboxes = 2)?;
    assert_eq!(fixture.size()?, [] as [Runner; 0]);
    let ids = fixture.submit(3)?;
    let added = fixture.size()?;
    assert_eq!(added.len(), 2);
    let first = fixture.start(&added[0])?;
    fixture
        .store
        .await_runner(added[0].run_request, true, fixture.now)?;
    let work = fixture.take(&first, &[])?;
    assert_eq!((work.call, work.attempt), (ids[0], 1));

    // The answer was lost on its way, so the sandbox asks again.
    assert_eq!(fixture.take(&first, &[])?.call, ids[0]);
    assert!(matches!(fixture.next(&first, &[ids[0]])?, Next::Wait));

    fixture.report(&first, ids[0], Verdict::Returned)?;
    fixture.report(&first, ids[0], Verdict::Raised)?;
    assert_eq!(
        fixture.outcome(ids[0])?,
        Outcome::Returned {
            value: stored(b"answer")
        }
    );
    let place = fixture.call(ids[0])?.place.ok_or("no place")?;
    assert_eq!((place.output_from, place.output_to), (7, Some(11)));
    assert!(matches!(fixture.next(&first, &[])?, Next::Stop));
    assert_eq!(fixture.runner(&added[0])?, RunnerState::Retiring);

    // Two sandboxes were the most, and one has left.
    assert_eq!(fixture.size()?.len(), 1);

    let measured = fixture.store.measures(Scope::All)?.functions.remove(0);
    assert_eq!((measured.queued, measured.running), (2, 0));
    assert_eq!(measured.calls, [("returned".to_owned(), 1)].into());
    assert_eq!(measured.call_times.count(), 1);
    assert_eq!(measured.setup_times.count(), 1);
    assert_eq!(measured.oldest_queued, Some(fixture.now));
    Ok(())
}

#[test]
fn test_errors_use_up_retries_and_lost_sandboxes_do_not() -> Result {
    let mut fixture = Fixture::create(|spec| spec.retries = 1)?;
    let id = fixture.submit(1)?[0];
    for _ in 0..3 {
        let (runner, instance) = fixture.started()?;
        assert_eq!(fixture.take(&instance, &[])?.call, id);
        let runner = fixture
            .store
            .list_function_runners(fixture.function.id)?
            .into_iter()
            .find(|found| found.run_request == runner.run_request)
            .ok_or("no sandbox")?;
        fixture.store.interrupt_runner(
            runner.run_request,
            instance.attempt,
            &Interruption::Lost("its worker went away".to_owned()),
            fixture.now,
        )?;
        // It went to another sandbox, whose result counts.
        fixture.now = fixture.now.after(60_000);
        fixture.report(&instance, id, Verdict::Returned)?;
        assert!(fixture.call(id)?.state.unfinished());
    }

    for attempt in [4, 5] {
        let (_, instance) = fixture.started()?;
        assert_eq!(fixture.take(&instance, &[])?.attempt, attempt);
        fixture.report(&instance, id, Verdict::Raised)?;
        assert_eq!(fixture.size()?, [] as [Runner; 0]);
        fixture.now = fixture.now.after(60_000);
    }

    assert!(matches!(fixture.outcome(id)?, Outcome::Raised { .. }));
    let call = fixture.call(id)?;
    assert_eq!((call.errors, call.losses), (2, 3));
    assert!(call.losses < MAX_LOSSES);
    Ok(())
}

#[test]
fn test_a_reused_sandbox_takes_calls_until_it_has_been_idle() -> Result {
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.calls_per_sandbox = 2;
        spec.max_sandboxes = 1;
    })?;
    let ids = fixture.submit(3)?;
    let (runner, instance) = fixture.started()?;
    assert_eq!(fixture.take(&instance, &[])?.call, ids[0]);
    assert_eq!(fixture.take(&instance, &ids[..1])?.call, ids[1]);
    assert!(matches!(fixture.next(&instance, &ids[..2])?, Next::Wait));
    fixture.report(&instance, ids[0], Verdict::Returned)?;
    assert_eq!(fixture.take(&instance, &ids[1..2])?.call, ids[2]);
    fixture.report(&instance, ids[1], Verdict::Returned)?;
    assert_eq!(fixture.runner(&runner)?, RunnerState::Busy);
    fixture.report(&instance, ids[2], Verdict::Returned)?;
    assert_eq!(fixture.runner(&runner)?, RunnerState::Idle);

    fixture.size()?;
    assert_eq!(fixture.runner(&runner)?, RunnerState::Idle);
    fixture.now = fixture.now.after(IDLE_MS);
    fixture.size()?;
    assert_eq!(fixture.runner(&runner)?, RunnerState::Retiring);
    Ok(())
}

#[test]
fn test_warm_sandboxes_wait_and_a_call_keeps_its_revision() -> Result {
    let mut fixture = Fixture::create(|spec| spec.warm = 1)?;
    let (warm, instance) = fixture.started()?;
    assert!(matches!(fixture.next(&instance, &[])?, Next::Wait));
    assert_eq!(fixture.runner(&warm)?, RunnerState::Idle);
    fixture.now = fixture.now.after(IDLE_MS);
    assert_eq!(fixture.size()?, [] as [Runner; 0]);
    let old = fixture.submit(1)?[0];

    // New code doesn't change what an older call runs.
    let (request, mut sandbox) = definition(|spec| spec.warm = 1)?;
    sandbox.argv = vec!["/new-runner".to_owned()];
    let manifest = ContentDigest::of(b"manifest");
    let deployed = fixture
        .store
        .deploy_function(&request, manifest, sandbox, fixture.now)?;
    assert_eq!((deployed.id, deployed.revision), (fixture.function.id, 2));
    let new = fixture.submit(1)?[0];
    assert_eq!(fixture.call(new)?.revision, 2);
    let added = fixture.size()?;
    assert!(added.iter().all(|runner| runner.revision == 2));
    assert_eq!(added.len(), 2);
    assert_eq!(fixture.take(&instance, &[])?.call, old);

    // Only a change of what runs makes a revision.
    let (request, _) = definition(|spec| spec.warm = 2)?;
    let mut request = request.into_inner();
    request.lease_ms = Some(60_000);
    let Revision {
        manifest, sandbox, ..
    } = revision(&fixture.store.connection, deployed.id, 2)?;
    let again =
        fixture
            .store
            .deploy_function(&Valid::create(request)?, manifest, sandbox, fixture.now)?;
    assert_eq!(again.revision, 2);
    assert!(again.lease.is_some());
    fixture.store.drop_old_revisions(&again)?;
    assert!(revision(&fixture.store.connection, deployed.id, 1).is_ok());
    Ok(())
}

#[test]
fn test_a_crash_is_told_from_a_requested_stop() -> Result {
    let mut fixture = Fixture::create(|spec| spec.warm = 2)?;
    let added = fixture.size()?;
    let (crashed, stopped) = (fixture.start(&added[0])?, fixture.start(&added[1])?);
    fixture.store.request_operation(
        stopped.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    for instance in [&crashed, &stopped] {
        fixture.store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Stopped { outcome: None },
            UnixMillis::now(),
        )?;
        let desired = fixture.store.find_instance(instance.id)?.desired;
        assert_eq!(desired, DesiredState::Stopped);
    }
    assert!(!fixture.store.stop_requested(crashed.id)?);
    assert!(fixture.store.stop_requested(stopped.id)?);
    Ok(())
}

#[test]
fn test_a_late_call_takes_its_sandbox_with_it() -> Result {
    let mut fixture = Fixture::create(|spec| spec.timeout_ms = 1000)?;
    let id = fixture.submit(1)?[0];
    let (runner, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    fixture
        .store
        .time_out_calls(fixture.function.id, fixture.now)?;
    assert!(fixture.call(id)?.state.unfinished());
    fixture.now = fixture.now.after(1000);
    fixture
        .store
        .time_out_calls(fixture.function.id, fixture.now)?;
    // The runner gets a moment to end the call itself.
    assert!(fixture.call(id)?.state.unfinished());
    fixture.now = fixture.now.after(2000);
    fixture
        .store
        .time_out_calls(fixture.function.id, fixture.now)?;
    assert_eq!(fixture.outcome(id)?, Outcome::TimedOut { timeout_ms: 1000 });
    assert_eq!(fixture.runner(&runner)?, RunnerState::Retiring);
    Ok(())
}

#[test]
fn test_removal_cancels_calls_and_results_expire() -> Result {
    let mut fixture = Fixture::create(|_| ())?;
    let ids = fixture.submit(2)?;
    let (_, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    fixture.report(&instance, ids[0], Verdict::Returned)?;
    fixture.store.remove_function("square", fixture.now)?;
    assert_eq!(fixture.outcome(ids[1])?, Outcome::Cancelled);
    assert!(
        fixture
            .store
            .submit_calls(
                "square",
                &SubmitRequest {
                    calls: Vec::new(),
                    keep_ms: None,
                    batch: false,
                },
                fixture.now
            )
            .is_err()
    );
    // The name is free before the old sandboxes are gone.
    let (request, sandbox) = definition(|_| {})?;
    let manifest = ContentDigest::of(b"manifest");
    let next = fixture
        .store
        .deploy_function(&request, manifest, sandbox, fixture.now)?;
    assert_ne!(next.id, fixture.function.id);
    fixture.store.remove_function(next.id, fixture.now)?;
    fixture
        .store
        .finish_function_removal(next.id, fixture.now)?;
    for runner in fixture.store.list_function_runners(fixture.function.id)? {
        fixture.store.forget_runner(runner.run_request)?;
    }
    fixture
        .store
        .finish_function_removal(fixture.function.id, fixture.now)?;
    for scope in [Scope::All, Scope::Project(fixture.function.project)] {
        fixture.store.set_scope(scope);
        assert_eq!(fixture.store.list_functions()?, [] as [Function; 0]);
    }

    // The results outlive the function.
    let wanted = ids.iter().copied().collect();
    let id = fixture.function.id;
    let ended = fixture.store.ended_calls(id, &wanted, &Readable::All)?;
    assert!(ended.iter().all(|(_, call)| call.is_some()));
    fixture
        .store
        .forget_calls(id, &BTreeSet::from([ids[1]]), &Readable::All)?;
    assert!(fixture.store.find_call(ids[1]).is_err());
    fixture.now = fixture.now.after(DEFAULT_KEEP_MS);
    fixture.store.expire_calls(fixture.now)?;
    assert_eq!(fixture.call(ids[0])?.state.kind(), CallStateKind::Expired);
    Ok(())
}

#[test]
fn test_a_reused_sandbox_makes_room_for_a_project_that_has_less() -> Result {
    let mut fixture = Fixture::create(|spec| spec.reuse = true)?;
    let ids = fixture.submit(3)?;
    let (runner, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;

    let mut worker = testing::candidate(instance.worker);
    worker.report.capacity.vcpus = 1;
    let store = &mut fixture.store;
    let team = serde_json::from_value(serde_json::json!({
        "request_id": RequestId::new(), "path": "team",
    }))?;
    let team = store.create_project(&team, fixture.now)?.id;
    store.set_scope(Scope::Project(team));
    let spec = testing::small_spec("other");
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name": "other", "image": "test", "resources": spec.resources, "egress": spec.egress,
    }))?;
    let named = NamedCreation {
        run,
        manifest: ContentDigest::of(b"manifest"),
    };
    let request = RequestId::new();
    let source = RunSource::Resolved {
        manifest: named.manifest.clone(),
        spec: Box::new(spec.clone()),
    };
    store.begin_run(request, named.run.clone(), source, UnixMillis::now())?;
    store.set_scope(Scope::All);
    let new = NewInstance::new(request, spec, UnixMillis::now())
        .run(named)
        .scheduled(slice::from_ref(&worker));
    assert!(store.create_instance(new).is_err());

    fixture.report(&instance, ids[0], Verdict::Returned)?;
    assert!(matches!(fixture.next(&instance, &[])?, Next::Stop));
    assert_eq!(fixture.runner(&runner)?, RunnerState::Retiring);
    Ok(())
}

#[test]
fn test_a_suspended_project_queues_no_calls() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    let team = serde_json::from_value(serde_json::json!({
        "request_id": RequestId::new(), "path": "team",
    }))?;
    let team = store.create_project(&team, now)?.id;
    store.set_scope(Scope::Project(team));
    let (request, sandbox) = definition(|_| {})?;
    let function = store.deploy_function(&request, ContentDigest::of(b"manifest"), sandbox, now)?;
    let mut fixture = Fixture {
        store,
        function,
        now,
    };
    let queued = fixture.submit(1)?;
    fixture.store.set_scope(Scope::All);
    fixture.store.suspend_project(team, now, None)?;
    fixture.store.set_scope(Scope::Project(team));
    let refusal = fixture
        .submit(1)
        .err()
        .ok_or("a suspended project queued a call")?;
    assert!(refusal.to_string().contains("suspended"), "{refusal}");

    // A caller that asks again for what it already sent gets its answer.
    let again = SubmitRequest {
        calls: vec![NewCall {
            stream: false,
            parameters: Default::default(),
            id: queued[0],
            input: stored(b"0"),
        }],
        keep_ms: None,
        batch: false,
    };
    fixture.store.submit_calls("square", &again, now)?;
    Ok(())
}

fn create_project(store: &mut ControllerStore, path: &str, now: UnixMillis) -> Result<ProjectId> {
    let request = serde_json::from_value(serde_json::json!({
        "request_id": RequestId::new(), "path": path,
    }))?;
    Ok(store.create_project(&request, now)?.id)
}

fn one_call() -> SubmitRequest<Stored> {
    SubmitRequest {
        calls: vec![NewCall {
            stream: false,
            parameters: Default::default(),
            id: CallId::new(),
            input: stored(b"1"),
        }],
        keep_ms: None,
        batch: false,
    }
}

#[test]
fn test_projects_below_call_what_a_project_shares_and_see_their_own_calls() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    let provider = create_project(&mut store, "provider", now)?;
    let customer = create_project(&mut store, "provider/customer", now)?;
    let shop = create_project(&mut store, "provider/customer/shop", now)?;
    let other = create_project(&mut store, "provider/other", now)?;
    let outside = create_project(&mut store, "outside", now)?;
    store.set_scope(Scope::Project(provider));
    let (request, sandbox) = definition(|_| {})?;
    let manifest = ContentDigest::of(b"manifest");
    store.deploy_function(&request, manifest.clone(), sandbox.clone(), now)?;
    store.set_scope(Scope::Project(shop));
    assert!(store.submit_calls("square", &one_call(), now).is_err());

    store.set_scope(Scope::Project(provider));
    let (request, sandbox) = definition(|spec| spec.shared = true)?;
    let function = store.deploy_function(&request, manifest, sandbox, now)?;
    let call = one_call();
    store.set_scope(Scope::Project(shop));
    store.submit_calls("square", &call, now)?;
    // It may be called, not read; the call is checked on the project it came
    // from.
    assert!(store.inspect_function("square").is_err());
    let id = call.calls[0].id;
    let (resolved, sent) = store.resolve_call(&id.to_string())?;
    assert_eq!(resolved.object, Object::project(shop));
    assert_eq!((sent.id, sent.from), (id, shop));
    store.set_scope(Scope::Project(outside));
    assert!(store.submit_calls("square", &one_call(), now).is_err());
    assert!(store.submit_calls(function.id, &one_call(), now).is_err());
    for project in [outside, other, customer] {
        store.set_scope(Scope::Project(project));
        assert!(store.resolve_call(&id.to_string()).is_err());
    }

    store.set_scope(Scope::All);
    let sent = store.find_call(id)?;
    assert_eq!((sent.project, sent.from), (provider, shop));
    let wanted = BTreeSet::from([id]);
    for (project, seen) in [(other, false), (customer, false), (shop, true)] {
        store.cancel_calls(function.id, &wanted, &Readable::From(project), now)?;
        assert_eq!(!store.find_call(id)?.state.unfinished(), seen);
    }
    Ok(())
}

#[test]
fn test_a_caller_reads_only_the_calls_it_sent() -> Result {
    let mut fixture = Fixture::create(|_| {})?;
    let principal = |name: &str| Principal::Token {
        id: TokenId::new(),
        name: name.into(),
    };
    let (one, two) = (principal("one"), principal("two"));
    fixture.store.set_actor(Some(one.clone()));
    let id = fixture.submit(1)?[0];
    let function = fixture.function.id;
    let wanted = BTreeSet::from([id]);
    let now = fixture.now;
    let store = &mut fixture.store;
    store.cancel_calls(function, &wanted, &Readable::Own(two.clone()), now)?;
    assert!(store.find_call(id)?.state.unfinished());
    store.cancel_calls(function, &wanted, &Readable::Own(one.clone()), now)?;
    let ended = store.ended_calls(function, &wanted, &Readable::Own(two.clone()))?;
    assert!(ended.iter().all(|(_, call)| call.is_none()));
    store.forget_calls(function, &wanted, &Readable::Own(two))?;
    let ended = store.ended_calls(function, &wanted, &Readable::Own(one))?;
    assert!(ended.iter().all(|(_, call)| call.is_some()));
    Ok(())
}

#[test]
fn test_calls_wait_with_a_reason_while_the_project_may_not_run_them() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    store.put_profile(
        None,
        &testing::valid_name("plan"),
        &ProfileUpdate::default(),
    )?;
    let request = serde_json::from_value(serde_json::json!({
        "request_id": RequestId::new(), "path": "team", "profile": "plan",
    }))?;
    let team = store.create_project(&request, now)?.id;
    store.set_scope(Scope::Project(team));
    let (request, sandbox) = definition(|_| {})?;
    let function = store.deploy_function(&request, ContentDigest::of(b"manifest"), sandbox, now)?;
    let mut fixture = Fixture {
        store,
        function,
        now,
    };
    let id = fixture.submit(1)?[0];
    let allow = |store: &mut ControllerStore, runtimes: BTreeSet<_>| -> Result {
        let policy = PolicyUpdate {
            runtimes: Some(runtimes),
            ..PolicyUpdate::default()
        };
        store.put_profile(
            None,
            &testing::valid_name("plan"),
            &ProfileUpdate {
                policy,
                ..ProfileUpdate::default()
            },
        )?;
        Ok(())
    };
    allow(&mut fixture.store, BTreeSet::new())?;
    for _ in 0..10 {
        assert_eq!(fixture.size()?, []);
        fixture.now = fixture.now.after(60_000);
    }
    assert!(fixture.call(id)?.state.unfinished());
    let blocked = fixture.store.find_callable_function("square")?.blocked;
    assert!(blocked.ok_or("no reason")?.contains("--runtimes"));

    allow(&mut fixture.store, BTreeSet::from([Default::default()]))?;
    assert_eq!(fixture.size()?.len(), 1);
    Ok(())
}

#[test]
fn test_calls_that_someone_waits_for_go_before_batches() -> Result {
    let mut fixture = Fixture::create(|spec| spec.reuse = true)?;
    let batch = SubmitRequest {
        batch: true,
        ..one_call()
    };
    let batches = [batch.calls[0].id, CallId::new()];
    fixture.store.submit_calls("square", &batch, fixture.now)?;
    let more = SubmitRequest {
        calls: vec![NewCall {
            stream: false,
            parameters: Default::default(),
            id: batches[1],
            input: stored(b"2"),
        }],
        ..batch
    };
    fixture.store.submit_calls("square", &more, fixture.now)?;
    let awaited = fixture.submit(1)?[0];

    // One of the three sandboxes is urgent.
    let runners = fixture.size()?;
    let mut classes = Vec::new();
    for runner in &runners {
        let connection = &fixture.store.connection;
        let found = starting(connection, runner.run_request, fixture.now)?;
        classes.extend(found.map(|(_, class)| class));
    }

    classes.sort_unstable();
    assert_eq!(classes, [Class::Urgent, Class::Batch, Class::Batch]);

    let instance = fixture.start(&runners[0])?;
    for expected in [awaited, batches[0], batches[1]] {
        assert_eq!(fixture.take(&instance, &[])?.call, expected);
        fixture.report(&instance, expected, Verdict::Returned)?;
    }
    Ok(())
}

#[test]
fn test_only_idle_sandboxes_beyond_the_warm_ones_give_way_to_all() -> Result {
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.warm = 1;
    })?;
    fixture.submit(1)?;
    let runners = fixture.size()?;
    assert_eq!(runners.len(), 2);
    let mut idle = Vec::new();
    for runner in &runners {
        let instance = fixture.start(runner)?;
        if let Next::Call(work) = fixture.next(&instance, &[])? {
            fixture.report(&instance, work.call, Verdict::Returned)?;
            assert!(matches!(fixture.next(&instance, &[])?, Next::Wait));
        }
        let owner = owning_runner(&fixture.store.connection, instance.id)?;
        idle.push(owner.ok_or("no sandbox")?);
    }
    // Either of them may be the one that is kept.
    let mut warm: Vec<_> = idle
        .iter()
        .map(|runner| warm(&fixture.store.connection, runner))
        .collect::<capsid_database::Result<_>>()?;
    warm.sort_unstable();
    assert_eq!(warm, [false, true]);
    Ok(())
}

#[test]
fn test_a_call_on_a_failed_gpu_runs_again_without_using_a_retry() -> Result {
    let mut fixture = Fixture::create(|_| {})?;
    let id = fixture.submit(1)?[0];
    let (runner, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    let mut device = testing_gpu("one", "l4-24gb");
    device.holder = Some(instance.id);
    let (node, now) = (instance.worker, fixture.now);
    fixture
        .store
        .observe_gpus(node, slice::from_ref(&device), now)?;
    assert!(!fixture.store.stop_requested(instance.id)?);

    // A silent driver is no reason to stop what may well go on.
    device.state = gpu::State::Unknown {
        reason: "the driver does not answer".to_owned(),
    };
    fixture
        .store
        .observe_gpus(node, slice::from_ref(&device), now)?;
    assert!(!fixture.store.stop_requested(instance.id)?);

    device.state = gpu::State::Unhealthy {
        reason: "the driver asks for: Reset".to_owned(),
    };
    fixture
        .store
        .observe_gpus(node, slice::from_ref(&device), now)?;
    fixture
        .store
        .observe_gpus(node, slice::from_ref(&device), now)?;
    assert!(fixture.store.stop_requested(instance.id)?);
    fixture.store.interrupt_runner(
        runner.run_request,
        instance.attempt,
        &Interruption::Lost("its sandbox was stopped".to_owned()),
        now,
    )?;
    let call = fixture.call(id)?;
    assert!(call.state.unfinished());
    assert_eq!((call.errors, call.losses), (0, 1));

    let events = fixture.store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![Kind::Gpu],
        name: None,
        limit: 10,
    })?;
    let states: Vec<_> = events
        .events
        .iter()
        .map(|event| event.state.as_str())
        .collect();
    assert_eq!(states, ["ready", "unknown", "unhealthy"]);
    Ok(())
}

#[test]
fn test_workers_that_share_a_gpu_each_tell_of_it_once() -> Result {
    let mut fixture = Fixture::create(|_| {})?;
    let device = testing_gpu("one", "l4-24gb");
    let nodes = [NodeId::new(), NodeId::new()];
    for node in nodes.iter().chain(&nodes) {
        fixture
            .store
            .observe_gpus(*node, slice::from_ref(&device), fixture.now)?;
    }

    let events = fixture.store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![Kind::Gpu],
        name: None,
        limit: 10,
    })?;
    assert_eq!(events.events.len(), nodes.len());
    Ok(())
}

#[test]
fn test_a_sandbox_is_added_only_for_calls_that_the_others_would_not_finish_first() -> Result {
    let mut fixture = Fixture::create(|spec| spec.reuse = true)?;
    let calls = fixture.submit(1)?;
    let runner = fixture.size()?.pop().ok_or("no sandbox was added")?;
    fixture
        .store
        .await_runner(runner.run_request, false, fixture.now)?;
    let instance = fixture.start(&runner)?;
    // Getting ready takes 60 seconds, and a call 10.
    fixture.now = fixture.now.after(60_000);
    assert_eq!(fixture.take(&instance, &[])?.call, calls[0]);
    fixture.now = fixture.now.after(10_000);
    fixture.report(&instance, calls[0], Verdict::Returned)?;
    let pace = fixture.store.find_callable_function("square")?.pace;
    assert_eq!((pace.setup_ms, pace.call_ms), (60_000, 10_000));

    let calls = fixture.submit(6)?;
    fixture.take(&instance, &[])?;
    assert_eq!(fixture.size()?.len(), 0, "{calls:?}");
    fixture.submit(3)?;
    assert_eq!(fixture.size()?.len(), 2);

    // The call before was no measure for this one.
    fixture.now = fixture.now.after(60_000);
    assert_eq!(fixture.size()?.len(), 6);
    Ok(())
}

#[test]
fn test_sandboxes_are_added_at_the_target_and_take_more() -> Result {
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.calls_per_sandbox = 4;
        spec.target_calls = Some(2);
        spec.max_sandboxes = 2;
    })?;
    fixture.submit(6)?;
    let runners = fixture.size()?;
    assert_eq!(runners.len(), 2);
    let instance = fixture.start(&runners[0])?;
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(fixture.take(&instance, &held)?.call);
    }
    assert!(matches!(fixture.next(&instance, &held)?, Next::Wait));
    Ok(())
}

#[test]
fn test_an_old_sandbox_stays_until_a_new_one_is_ready() -> Result {
    const AGE_MS: u64 = 600_000;
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.warm = 1;
        spec.max_sandboxes = 2;
        spec.max_age_ms = Some(AGE_MS);
    })?;
    let (_, old) = fixture.started()?;
    assert!(matches!(fixture.next(&old, &[])?, Next::Wait));
    assert_eq!(fixture.size()?.len(), 0);
    fixture.now = fixture.now.after(AGE_MS);
    let added = fixture.size()?;
    assert_eq!(added.len(), 1);
    // It still takes calls while the other one gets ready.
    let call = fixture.submit(1)?[0];
    assert_eq!(fixture.take(&old, &[])?.call, call);
    fixture.report(&old, call, Verdict::Returned)?;
    let new = fixture.start(&added[0])?;
    assert!(matches!(fixture.next(&new, &[])?, Next::Wait));
    assert!(matches!(fixture.next(&old, &[])?, Next::Stop));
    assert_eq!(fixture.size()?.len(), 0);
    Ok(())
}

#[test]
fn test_each_set_of_parameters_has_its_own_sandboxes() -> Result {
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.max_parameter_sets = 1;
    })?;
    let send = |size: &str, fixture: &mut Fixture| -> Result<CallId> {
        let id = CallId::new();
        let call = NewCall {
            stream: false,
            id,
            input: stored(b"1"),
            parameters: Parameters([("size".to_owned(), size.to_owned())].into()),
        };
        let request = SubmitRequest {
            calls: vec![call],
            keep_ms: None,
            batch: false,
        };
        fixture
            .store
            .submit_calls("square", &request, fixture.now)?;
        Ok(id)
    };
    let small = send("7b", &mut fixture)?;
    let large = send("70b", &mut fixture)?;
    let runners = fixture.size()?;
    assert_eq!(runners.len(), 1);
    let instance = fixture.start(&runners[0])?;
    let parameters = instance.spec.environment.get(PARAMETERS_VARIABLE);
    assert_eq!(parameters.map(String::as_str), Some(r#"{"size":"7b"}"#));
    assert_eq!(fixture.take(&instance, &[])?.call, small);
    fixture.report(&instance, small, Verdict::Returned)?;
    assert!(matches!(fixture.next(&instance, &[])?, Next::Wait));

    // The other set gets the place as soon as the first one has nothing to do.
    fixture.size()?;
    assert!(matches!(fixture.next(&instance, &[])?, Next::Stop));
    let (_, instance) = fixture.started()?;
    assert_eq!(fixture.take(&instance, &[])?.call, large);
    Ok(())
}

#[test]
fn test_a_call_that_its_runner_ends_or_hands_back_leaves_the_others_alone() -> Result {
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.calls_per_sandbox = 3;
    })?;
    let calls = fixture.submit(3)?;
    let (_, instance) = fixture.started()?;
    for index in 0..3 {
        fixture.take(&instance, &calls[..index])?;
    }
    fixture.report(&instance, calls[0], Verdict::TimedOut)?;
    fixture.report(&instance, calls[1], Verdict::HandedBack)?;
    let states: Vec<_> = calls
        .iter()
        .map(|call| Ok(fixture.store.find_call(*call)?.state))
        .collect::<Result<_>>()?;
    assert!(matches!(
        &states[0],
        CallState::Finished {
            outcome: Outcome::TimedOut { .. },
            ..
        }
    ));
    assert!(matches!(states[1], CallState::Queued { .. }));
    assert!(matches!(states[2], CallState::Running { .. }));
    Ok(())
}

#[test]
fn test_a_function_scales_and_goes_back_to_an_earlier_revision() -> Result {
    let mut fixture = Fixture::create(|_| {})?;
    let request = ScaleRequest {
        warm: Some(2),
        max_sandboxes: Some(3),
    };
    let scaled = fixture
        .store
        .scale_function("square", &request, fixture.now)?;
    assert_eq!(
        (scaled.warm, scaled.max_sandboxes, scaled.revision),
        (2, 3, 1)
    );
    assert_eq!(fixture.size()?.len(), 2);
    let too_many = ScaleRequest {
        warm: Some(4),
        max_sandboxes: None,
    };
    assert!(
        fixture
            .store
            .scale_function("square", &too_many, fixture.now)
            .is_err()
    );
    assert!(
        fixture
            .store
            .rollback_function(RequestId::new(), "square", None, fixture.now)
            .is_err()
    );

    let (request, mut sandbox) = definition(|_| {})?;
    sandbox.argv = vec!["/other".to_owned()];
    let digest = ContentDigest::of(b"manifest");
    let deployed = fixture
        .store
        .deploy_function(&request, digest, sandbox, fixture.now)?;
    assert_eq!((deployed.warm, deployed.revision), (0, 2));
    fixture.store.drop_old_revisions(&deployed)?;
    let request = RequestId::new();
    let back = fixture
        .store
        .rollback_function(request, "square", None, fixture.now)?;
    assert_eq!(back.revision, 3);
    // A retry answers what the first try did and deploys nothing.
    let retried = fixture
        .store
        .rollback_function(request, "square", None, fixture.now)?;
    assert_eq!(retried.revision, 3);
    assert_eq!(
        revision(&fixture.store.connection, back.id, back.revision)?
            .sandbox
            .argv,
        ["/runner"]
    );
    Ok(())
}

#[test]
fn test_old_sandboxes_go_one_by_one_without_room_for_new_ones() -> Result {
    const AGE_MS: u64 = 600_000;
    let mut fixture = Fixture::create(|spec| {
        spec.reuse = true;
        spec.warm = 2;
        spec.max_sandboxes = 2;
        spec.max_age_ms = Some(AGE_MS);
    })?;
    let runners = fixture.size()?;
    assert_eq!(runners.len(), 2);
    for runner in &runners {
        let instance = fixture.start(runner)?;
        assert!(matches!(fixture.next(&instance, &[])?, Next::Wait));
    }
    fixture.now = fixture.now.after(AGE_MS);
    fixture.size()?;
    let states = runners
        .iter()
        .map(|runner| fixture.runner(runner))
        .collect::<Result<Vec<_>>>()?;
    let retiring = states
        .iter()
        .filter(|state| **state == RunnerState::Retiring)
        .count();
    assert_eq!(retiring, 1, "{states:?}");
    Ok(())
}

#[test]
fn test_a_stream_starts_over_only_until_a_part_was_read() -> Result {
    let mut fixture = Fixture::create(|spec| spec.retries = 3)?;
    let function = fixture.function.id;
    let send = |fixture: &mut Fixture| -> Result<CallId> {
        let id = CallId::new();
        let request = SubmitRequest {
            calls: vec![NewCall {
                id,
                input: stored(b"1"),
                parameters: Parameters::default(),
                stream: true,
            }],
            keep_ms: None,
            batch: false,
        };
        fixture
            .store
            .submit_calls("square", &request, fixture.now)?;
        Ok(id)
    };
    let follow = |fixture: &mut Fixture, call, attempt, offset| {
        let request = StreamRequest {
            call,
            attempt,
            offset,
            wait_ms: 0,
        };
        fixture
            .store
            .follow_call(function, &request, &Readable::All, fixture.now)
    };

    let call = send(&mut fixture)?;
    assert!(matches!(
        follow(&mut fixture, call, None, 0)?,
        Followed::Waiting
    ));
    let (_, first) = fixture.started()?;
    fixture.take(&first, &[])?;
    assert!(matches!(
        follow(&mut fixture, call, None, 0)?,
        Followed::Running(place) if place.attempt == first.attempt
    ));
    // Nobody has anything of it yet.
    fixture.report(&first, call, Verdict::Raised)?;
    assert!(fixture.call(call)?.state.unfinished());

    fixture.now = fixture.now.after(60_000);
    let (_, second) = fixture.started()?;
    fixture.take(&second, &[])?;
    follow(&mut fixture, call, Some(second.attempt), 4)?;
    fixture.report(&second, call, Verdict::Raised)?;
    assert!(matches!(fixture.outcome(call)?, Outcome::Raised { .. }));

    // A reader with a part from a sandbox that was lost gets no other stream.
    let call = send(&mut fixture)?;
    let (_, third) = fixture.started()?;
    fixture.take(&third, &[])?;
    let lost = follow(&mut fixture, call, Some(first.attempt), 4)?;
    assert!(matches!(lost, Followed::Ended(Some(_))));
    assert!(matches!(
        fixture.outcome(call)?,
        Outcome::Failed { reason } if reason.contains("broke off")
    ));
    let measured = fixture.store.measures(Scope::All)?.functions.remove(0);
    assert_eq!(
        measured.calls,
        [("raised".to_owned(), 1), ("failed".to_owned(), 1)].into()
    );
    Ok(())
}

fn step_name(name: &str) -> Result<StepName> {
    Ok(StepName::create(name)?)
}

#[test]
fn test_a_step_keeps_its_first_result_and_a_sleep_frees_the_sandbox() -> Result {
    let mut fixture = Fixture::create(|spec| spec.retries = 1)?;
    let id = fixture.submit(1)?[0];
    let (runner, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    let charge = step_name("charge")?;
    assert_eq!(fixture.store.call_step(&instance, id, &charge)?, None);
    fixture
        .store
        .record_step(&instance, id, &charge, stored(b"1"))?;
    // A second record, as from a request sent again, changes nothing.
    fixture
        .store
        .record_step(&instance, id, &charge, stored(b"2"))?;
    assert_eq!(
        fixture.store.call_step(&instance, id, &charge)?,
        Some(stored(b"1"))
    );

    let nap = step_name("nap")?;
    let slept = fixture
        .store
        .sleep_step(&instance, id, &nap, 60_000, fixture.now)?;
    assert!(!slept.done);
    fixture.report(&instance, id, Verdict::Suspended)?;
    let call = fixture.call(id)?;
    assert_eq!(
        call.state,
        CallState::Queued {
            not_before: Some(fixture.now.after(60_000))
        }
    );
    assert_eq!((call.errors, call.losses), (0, 0));
    assert_eq!(fixture.runner(&runner)?, RunnerState::Retiring);
    // A sleeping call starts no sandbox.
    assert_eq!(fixture.size()?, [] as [Runner; 0]);

    fixture.now = fixture.now.after(60_000);
    let (_, instance) = fixture.started()?;
    assert_eq!(fixture.take(&instance, &[])?.attempt, 1);
    assert_eq!(fixture.call(id)?.waiting, None);
    assert_eq!(
        fixture.store.call_step(&instance, id, &charge)?,
        Some(stored(b"1"))
    );
    let again = fixture
        .store
        .sleep_step(&instance, id, &nap, 60_000, fixture.now)?;
    assert!(again.done);
    assert_eq!(again.until, slept.until);

    fixture.report(&instance, id, Verdict::Returned)?;
    fixture.now = fixture.now.after(DEFAULT_KEEP_MS);
    fixture.store.expire_calls(fixture.now)?;
    assert!(fixture.store.call_files()?.is_empty());
    Ok(())
}

#[test]
fn test_a_message_wakes_a_waiting_call_and_a_late_one_is_refused() -> Result {
    let mut fixture = Fixture::create(|_| {})?;
    let id = fixture.submit(1)?[0];
    let (_, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    let approval = step_name("approval")?;
    let waiting = fixture
        .store
        .receive_step(&instance, id, &approval, 3_600_000, fixture.now)?;
    assert!(matches!(waiting, Receipt::Waiting { .. }));
    fixture.report(&instance, id, Verdict::Suspended)?;
    assert_eq!(
        fixture.call(id)?.state,
        CallState::Queued {
            not_before: Some(fixture.now.after(3_600_000))
        }
    );

    let function = fixture.function.id;
    let send = |name: &StepName, value: &[u8]| SendRequest {
        call: id,
        name: name.clone(),
        value: stored(value),
    };
    fixture.store.send_message(
        function,
        &send(&approval, b"true"),
        &Readable::All,
        fixture.now,
    )?;
    assert_eq!(
        fixture.call(id)?.state,
        CallState::Queued {
            not_before: Some(fixture.now)
        }
    );
    assert!(
        fixture
            .store
            .send_message(
                function,
                &send(&approval, b"false"),
                &Readable::All,
                fixture.now
            )
            .is_err()
    );

    let (_, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    let received = fixture
        .store
        .receive_step(&instance, id, &approval, 3_600_000, fixture.now)?;
    assert!(matches!(received, Receipt::Message { value } if value == stored(b"true")));

    // A wait that ends without its message stays ended.
    let other = step_name("other")?;
    let timed_out = fixture
        .store
        .receive_step(&instance, id, &other, 0, fixture.now)?;
    assert!(matches!(timed_out, Receipt::TimedOut));
    assert!(
        fixture
            .store
            .send_message(function, &send(&other, b"1"), &Readable::All, fixture.now)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_stream_may_not_wait_and_steps_are_bounded() -> Result {
    let mut fixture = Fixture::create(|_| {})?;
    let id = CallId::new();
    let request = SubmitRequest {
        calls: vec![NewCall {
            stream: true,
            parameters: Default::default(),
            id,
            input: stored(b"[]"),
        }],
        keep_ms: None,
        batch: false,
    };
    fixture
        .store
        .submit_calls("square", &request, fixture.now)?;
    let (_, instance) = fixture.started()?;
    fixture.take(&instance, &[])?;
    assert!(
        fixture
            .store
            .sleep_step(&instance, id, &step_name("nap")?, 1_000, fixture.now)
            .is_err()
    );
    for index in 0..MAX_STEPS {
        let name = step_name(&format!("step-{index}"))?;
        fixture
            .store
            .record_step(&instance, id, &name, stored(b"0"))?;
    }
    let past = step_name("one-too-many")?;
    assert!(
        fixture
            .store
            .record_step(&instance, id, &past, stored(b"0"))
            .is_err()
    );
    Ok(())
}
