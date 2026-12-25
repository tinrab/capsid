use std::collections::BTreeSet;

use capsid_core::testing::Result;
use capsid_model::{
    CallId, Instance, InstanceSpec, NamedCreation, ObservedState, ProjectId, RequestId, TokenId,
    Valid,
    access::{Object, Principal},
    function::{
        Call, CallState, Content, DEFAULT_KEEP_MS, DeployRequest, Format, NewCall, Next, Outcome,
        Parameters, Report, Runner, RunnerState, Spec, StepName, Stored, StreamRequest,
        SubmitRequest, Verdict, Work,
    },
    run::RunSource,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use crate::{
    ControllerStore, Scope,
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
