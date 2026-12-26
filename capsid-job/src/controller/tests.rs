use std::slice;

use capsid_controller::{Core, testing};
use capsid_core::testing::Result;
use capsid_egress::{
    access::{Definition, Destination, Limits, Operation, Permission, Permissions, Policy},
    grants::{Handle, Issue, Scope, Target},
};
use capsid_host::StateRoot;
use capsid_model::{
    EgressPolicy, Instance, InstanceSpec, NamedCreation, OperationKind, Valid, job::Retry,
    time::UnixMillis, workload,
};
use capsid_placement::node::Capability;
use capsid_store::{
    WorkerPresence,
    testing::{candidate, new_instance},
};

use super::*;

struct Fixture {
    _root: tempfile::TempDir,

    core: Core,

    workload: Workload,

    instance: Instance,
}

fn boot_at(millis: u64) -> UnixMillis {
    UnixMillis::from_ms(millis)
}

impl Fixture {
    fn create() -> Result<Self> {
        Self::with(serde_json::json!({
            "retry":"on_failure", "max_attempts":3, "backoff_ms":100, "timeout_ms":100
        }))
    }

    fn with(job: serde_json::Value) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path().join("node"));
        let mut core = testing::core(&state)?;
        let store = &mut core.store;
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
                    requests: 3,
                    bytes: 20,
                    lifetime_ms: 60_000,
                    idle_ms: 1_000,
                },
            }))?,
            UnixMillis::from_ms(1),
        )?;
        let spec: workload::Spec = serde_json::from_value(serde_json::json!({
            "name":"batch", "kind":"job", "image":"hello",
            "egress":EgressPolicy::Restricted(policy.reference),
            "job":job
        }))?;
        let workload =
            store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
        let revision = store.find_workload_revision(workload.revision)?;
        let run = revision.spec.run(revision.id);
        let resolved: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":run.name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["/bin/true"],"environment":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32},"egress":run.launch.egress
        }))?;
        let instance = store
            .create_instance(
                new_instance(workload.replicas[0].run_request, resolved).run(NamedCreation {
                    run,
                    manifest: capsid_protocol::ContentDigest::read(b"fixture".as_slice())?,
                }),
            )?
            .instance;
        store.observe_replica(
            workload.id,
            workload.replicas[0].id,
            &WorkloadState::Pending,
            WorkloadState::Bound {
                instance: instance.id,
            },
            UnixMillis::now(),
        )?;
        let workload = store.find_workload("batch")?;
        Ok(Self {
            _root: root,
            core,
            workload,
            instance,
        })
    }

    fn context(&mut self, millis: u64) -> Result<Context<'_>> {
        let mut context = self.core.context()?;
        context.wall = UnixMillis::from_ms(millis);
        context.wall = boot_at(millis);
        Ok(context)
    }

    fn poll(&mut self, millis: u64) -> Result {
        let workload = self.workload.clone();
        poll_workload(&mut self.context(millis)?, &workload)?;
        Ok(())
    }

    fn run(&self) -> Result<Run> {
        Ok(self
            .core
            .store
            .find_job_run("batch", self.workload.job.ok_or("missing job")?)?)
    }

    fn observe(&mut self, state: ObservedState) -> Result {
        let instance = self.core.store.find_instance(self.instance.id)?;
        self.core.store.observe_instance(
            instance.id,
            instance.attempt,
            state,
            UnixMillis::now(),
        )?;
        Ok(())
    }
}

#[test]
fn test_a_retrying_job_moves_off_a_lost_worker_and_keeps_the_old_execution_for_removal() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.poll(1000)?;
    fixture.observe(ObservedState::Running {
        application_ready: true,
        readiness: None,
        sidecars: Vec::new(),
    })?;
    fixture.poll(1000)?;
    let report = WorkerPresence {
        node: fixture.instance.worker,
        online: false,
        reported: true,
    };
    for millis in [1000, 31000] {
        fixture
            .core
            .store
            .observe_worker_availability(1, millis, slice::from_ref(&report))?;
    }

    fixture.poll(31000)?;
    let moved = fixture.run()?;
    assert_eq!(moved.state, State::Pending);
    assert_eq!(moved.attempts, 1);
    assert!(moved.last_failure.is_some());
    let workload = fixture.core.store.find_workload("batch")?;
    let next = workload.job_replica().ok_or("the job has no replica")?;
    assert_eq!(next.state, WorkloadState::Pending);
    assert_ne!(next.run_request, fixture.workload.replicas[0].run_request);
    let old = &workload.replicas[0];
    assert_eq!(old.id, fixture.workload.replicas[0].id);
    assert!(old.failure.is_some());
    assert!(matches!(old.state, WorkloadState::Retiring { .. }));

    // The old execution's end says nothing about the new one.
    fixture.observe(ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
    })?;
    fixture.core.store.service_request(
        fixture.instance.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    fixture.workload = workload;
    fixture.poll(32000)?;
    assert_eq!(fixture.run()?, moved);
    Ok(())
}

#[test]
fn test_lost_worker_during_preparation_retains_uncertainty_after_reconnection() -> Result {
    let mut fixture = Fixture::with(serde_json::json!({"timeout_ms":100}))?;
    fixture.poll(1000)?;
    let mut report = WorkerPresence {
        node: fixture.instance.worker,
        online: false,
        reported: true,
    };
    fixture
        .core
        .store
        .observe_worker_availability(1, 1000, slice::from_ref(&report))?;
    fixture
        .core
        .store
        .observe_worker_availability(1, 31000, slice::from_ref(&report))?;
    fixture.poll(31000)?;
    let unknown = fixture.run()?;
    assert_eq!(unknown.attempts, 1);
    assert!(matches!(unknown.state, State::Unknown { .. }));
    assert!(unknown.unavailability.is_some());
    report.online = true;
    fixture
        .core
        .store
        .observe_worker_availability(1, 32000, &[report])?;
    fixture.poll(61000)?;
    assert_eq!(fixture.run()?, unknown);
    assert_eq!(
        fixture
            .core
            .store
            .find_instance(fixture.instance.id)?
            .attempt,
        fixture.instance.attempt
    );
    Ok(())
}

#[test]
fn test_automatic_retry_keeps_policy_pin_and_old_charges_while_new_preparation_waits() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.poll(1000)?;
    fixture.observe(ObservedState::Running {
        application_ready: true,
        readiness: None,
        sidecars: Vec::new(),
    })?;
    fixture.poll(1000)?;
    let scope = Scope {
        cluster: None,
        node: fixture.instance.worker,
        instance: fixture.instance.id,
        attempt: fixture.instance.attempt,
    };
    let grant = fixture.core.store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: scope.clone(),
        },
        UnixMillis::from_ms(1000),
    )?;
    let handle = Handle {
        grant: grant.id,
        scope: scope.clone(),
    };
    let id = RequestId::new();
    fixture.core.store.reserve_egress_operation(
        id,
        &handle,
        Target::Proxy {
            destination: Destination::authority("example.com:443", None)?,
            operation: Operation::Connect,
        },
        UnixMillis::from_ms(1000),
    )?;
    fixture
        .core
        .store
        .reserve_egress_bytes(id, &handle, 7, UnixMillis::from_ms(1000))?;
    fixture
        .core
        .store
        .confirm_egress_termination(&scope, UnixMillis::from_ms(1000))?;
    let charged = fixture.core.store.find_egress_grant(grant.id)?;
    let Definition::Policy(mut replacement) = fixture
        .core
        .store
        .find_egress_revision(grant.policy)?
        .definition
    else {
        return Err("missing policy".into());
    };
    replacement.permissions = Permissions::Any;
    fixture
        .core
        .store
        .remove_egress(RequestId::new(), grant.policy, UnixMillis::from_ms(1))?;
    let reused = fixture.core.store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Valid::create(Definition::Policy(replacement))?,
        UnixMillis::from_ms(1),
    )?;
    assert_ne!(reused.reference.id, grant.policy.id);
    fixture.observe(ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(1)),
    })?;
    let current = fixture.run()?;
    let instance = fixture.core.store.find_instance(fixture.instance.id)?;
    let settings = Settings {
        retry: Retry::OnFailure,
        max_attempts: 3,
        backoff_ms: 100,
        timeout_ms: Some(100),
        ..Settings::default()
    };
    let step = Step {
        run: &current,
        instance: &instance,
        settings: &settings,
        replaced: false,
    };
    step.finish(
        &mut fixture.context(1000)?,
        Outcome::Exited {
            attempt: instance.attempt,
            outcome: capsid_protocol::ExitOutcome::Code(1),
        },
    )?;
    let retry = fixture.run()?;
    let State::Retrying { plan, .. } = &retry.state else {
        return Err("missing retry".into());
    };
    let mut worker = candidate(instance.worker);
    worker
        .report
        .capabilities
        .insert(Capability::RestrictedEgress);
    assert!(
        fixture
            .core
            .store
            .start_job(&retry, instance.id, plan, &[worker], boot_at(1100))?
    );
    let next = fixture.core.store.find_instance(instance.id)?;
    assert_ne!(next.attempt, instance.attempt);
    assert_eq!(next.spec.egress, EgressPolicy::Restricted(grant.policy));
    fixture.poll(121_000)?;
    assert_eq!(fixture.run()?.attempts, 1);
    assert_eq!(
        fixture.run()?.state,
        State::Preparing {
            attempt: next.attempt
        }
    );
    let allowance = fixture.core.store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                attempt: next.attempt,
                ..scope
            },
        },
        UnixMillis::from_ms(121_000),
    )?;
    assert_ne!(allowance.id, grant.id);
    assert_eq!(allowance.policy, grant.policy);
    assert_eq!(allowance.usage.requests, 0);
    assert_eq!(allowance.usage.bytes, 0);
    assert_eq!(fixture.core.store.find_egress_grant(grant.id)?, charged);
    fixture.observe(ObservedState::Pending {
        stage: StartupStage::Boot,
        reason: None,
    })?;
    fixture.poll(121_000)?;
    assert_eq!(fixture.run()?.attempts, 2);
    fixture.poll(121_001)?;
    assert_eq!(fixture.run()?.attempts, 2);
    Ok(())
}
