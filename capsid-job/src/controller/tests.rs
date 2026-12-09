#[cfg(feature = "fault-injection")]
use std::fs;
use std::slice;

use capsid_authority::Authority;
use capsid_controller::{Core, testing};
use capsid_core::{Category, testing::Result};
use capsid_egress::{
    access::{Definition, Destination, Limits, Operation, Permission, Policy},
    grants::{Handle, Issue, Scope, Target},
};
use capsid_host::StateRoot;
#[cfg(feature = "fault-injection")]
use capsid_model::PendingReason;
use capsid_model::{
    EgressPolicy, Instance, InstanceSpec, NamedCreation, NodeId, OperationKind, Valid,
    job::RetryPolicy,
    time::{BootTime, UnixMillis},
    workload,
};
use capsid_store::{NewInstance, Placement, WorkerPresence};

use super::*;

struct Fixture {
    _root: tempfile::TempDir,
    state: StateRoot,
    core: Core,
    workload: Workload,
    instance: Instance,
}

fn boot_at(millis: u64) -> BootTime {
    BootTime {
        boot_id: "fixture-boot".into(),
        ms: millis,
    }
}

impl Fixture {
    fn create() -> Result<Self> {
        Self::on(None)
    }

    fn on(node: Option<NodeId>) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path().join("node"));
        let mut core = testing::core(&state)?;
        let store = &mut core.store;
        let policy = store.put_egress(
            RequestId::new(),
            "agent",
            None,
            Valid::create(Definition::Policy(Policy {
                permissions: vec![Permission {
                    destination: Destination::authority("example.com:443", None)?,
                    operation: Operation::Connect,
                }],
                brokers: Default::default(),
                limits: Limits {
                    concurrent: 2,
                    requests: 3,
                    bytes: 20,
                    lifetime_seconds: 60,
                    idle_seconds: 1,
                },
            }))?,
        )?;
        let spec: workload::Spec = serde_json::from_value(serde_json::json!({
            "name":"batch", "kind":"job", "image":"hello",
            "egress":EgressPolicy::Restricted(policy.reference),
            "job":{"retry":"on_failure", "max_attempts":3,"backoff_ms":100,"timeout_ms":100}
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
            .create_instance(NewInstance {
                placement: node.map_or(Placement::Local, Placement::Worker),
                ..NewInstance::new(workload.replicas[0].run_request, resolved).run(NamedCreation {
                    run,
                    manifest: capsid_protocol::ContentDigest::read(b"fixture".as_slice())?,
                })
            })?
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
            state,
            core,
            workload,
            instance,
        })
    }

    fn context(&mut self, millis: u64) -> Result<Context<'_>> {
        let mut context = self.core.context()?;
        context.wall = UnixMillis::from_ms(millis);
        context.boot = boot_at(millis);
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
        self.core
            .store
            .observe_instance(instance.id, instance.attempt, state)?;
        Ok(())
    }
}

#[test]
fn test_terminal_startup_rejection_finishes_an_on_failure_job_without_allocating_a_retry() -> Result
{
    let mut fixture = Fixture::create()?;
    fixture.poll(1000)?;
    fixture.observe(ObservedState::Failed {
        stage: StartupStage::Preparation,
        category: Some(Category::PermissionDenied),
        reason: "sanitized rejection".into(),
    })?;
    fixture.core.worker.reconcile(&mut fixture.core.store)?;
    fixture.poll(2000)?;
    fixture.poll(3000)?;
    let finished = fixture.run()?;
    assert_eq!(finished.attempts, 1);
    assert!(matches!(
        finished.state,
        State::Finished {
            result: Outcome::Failed {
                category: Some(Category::PermissionDenied),
                ..
            }
        }
    ));
    fixture.poll(61000)?;
    assert_eq!(fixture.run()?, finished);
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
#[cfg(feature = "fault-injection")]
fn test_blocked_worker_admission_keeps_job_preparing_and_cancelled_work_cannot_start() -> Result {
    let mut fixture = Fixture::create()?;
    let flag = fixture.state.join("faults/worker_admission_busy");
    fs::create_dir_all(flag.parent().ok_or("missing faults directory")?)?;
    fs::write(&flag, b"busy")?;
    for millis in [1000, 61000, 121_000] {
        fixture.core.worker.reconcile(&mut fixture.core.store)?;
        fixture.poll(millis)?;
        let run = fixture.run()?;
        assert_eq!(run.attempts, 0);
        assert_eq!(
            run.state,
            State::Preparing {
                attempt: fixture.instance.attempt
            }
        );
        assert_eq!(
            fixture
                .core
                .store
                .find_instance(fixture.instance.id)?
                .observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: Some(PendingReason::ResourceCapacity),
            }
        );
        assert!(!fixture.state.attempt(fixture.instance.attempt).exists());
    }
    assert!(flag.with_extension("reached").exists());
    fixture.core.store.request_operation(
        fixture.instance.id,
        RequestId::new(),
        OperationKind::Stop,
    )?;
    fixture.core.worker.reconcile(&mut fixture.core.store)?;
    fixture.poll(122_000)?;
    assert_eq!(fixture.run()?.attempts, 0);
    let stopped = fixture.core.store.find_instance(fixture.instance.id)?;
    assert_eq!(stopped.observed, ObservedState::Stopped { outcome: None });
    fs::remove_file(flag)?;
    fixture.core.worker.reconcile(&mut fixture.core.store)?;
    let retained = fixture.core.store.find_instance(fixture.instance.id)?;
    assert_eq!(retained.attempt, stopped.attempt);
    assert_eq!(retained.observed, stopped.observed);
    Ok(())
}

#[test]
fn test_preparation_survives_controller_reopen_without_spending_attempts_or_timeout() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.poll(1000)?;
    fixture.poll(2000)?;
    fixture.observe(ObservedState::Pending {
        stage: StartupStage::Preparation,
        reason: None,
    })?;
    fixture.poll(61000)?;
    let before = fixture.run()?;
    assert_eq!(before.attempts, 0);
    assert_eq!(
        before.state,
        State::Preparing {
            attempt: fixture.instance.attempt
        }
    );
    let path = fixture.state.controller_db();
    drop(fixture.core.store);
    fixture.core.store = ControllerStore::open(&Authority::isolated(&path)?)?;
    fixture.poll(121_000)?;
    assert_eq!(fixture.run()?, before);
    fixture.observe(ObservedState::Pending {
        stage: StartupStage::Boot,
        reason: None,
    })?;
    fixture.poll(121_000)?;
    assert_eq!(fixture.run()?.attempts, 1);
    assert_eq!(
        fixture.run()?.state,
        State::Watching {
            attempt: fixture.instance.attempt,
            started: boot_at(121_000)
        }
    );
    fixture.poll(121_099)?;
    assert!(matches!(fixture.run()?.state, State::Watching { .. }));
    fixture.poll(121_100)?;
    assert!(matches!(
        fixture.run()?.state,
        State::Stopping {
            timed_out: true,
            ..
        }
    ));
    assert_eq!(fixture.run()?.attempts, 1);
    Ok(())
}

#[test]
fn test_manual_stop_during_preparation_does_not_spend_an_application_attempt() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.poll(1000)?;
    fixture.core.store.request_operation(
        fixture.instance.id,
        RequestId::new(),
        OperationKind::Stop,
    )?;
    fixture.poll(61000)?;
    let run = fixture.run()?;
    assert_eq!(run.attempts, 0);
    assert!(matches!(
        run.state,
        State::Stopping {
            timed_out: false,
            ..
        }
    ));
    Ok(())
}

#[test]
fn test_unknown_preparation_is_charged_once_and_never_automatically_retried() -> Result {
    let mut fixture = Fixture::create()?;
    fixture.poll(1000)?;
    fixture.observe(ObservedState::Unknown {
        reason: "worker observation lost".into(),
    })?;
    fixture.poll(61000)?;
    let unknown = fixture.run()?;
    assert_eq!(unknown.attempts, 1);
    assert!(matches!(unknown.state, State::Unknown { .. }));
    fixture.poll(121_000)?;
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
fn test_lost_worker_during_preparation_retains_uncertainty_after_reconnection() -> Result {
    let node = NodeId::new();
    let mut fixture = Fixture::on(Some(node))?;
    fixture.poll(1000)?;
    let mut report = WorkerPresence {
        node,
        online: false,
        reported: true,
    };
    fixture
        .core
        .store
        .observe_worker_availability(1, &boot_at(1000), slice::from_ref(&report))?;
    fixture
        .core
        .store
        .observe_worker_availability(1, &boot_at(31000), slice::from_ref(&report))?;
    fixture.poll(31000)?;
    let unknown = fixture.run()?;
    assert_eq!(unknown.attempts, 1);
    assert!(matches!(unknown.state, State::Unknown { .. }));
    assert!(unknown.unavailability.is_some());
    report.online = true;
    fixture
        .core
        .store
        .observe_worker_availability(1, &boot_at(32000), &[report])?;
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
        node: NodeId::new(),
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
    replacement.permissions[0].destination = Destination::authority("other.example.com:443", None)?;
    fixture
        .core
        .store
        .remove_egress(RequestId::new(), grant.policy)?;
    let reused = fixture.core.store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Valid::create(Definition::Policy(replacement))?,
    )?;
    assert_ne!(reused.reference.id, grant.policy.id);
    fixture.observe(ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(1)),
    })?;
    let current = fixture.run()?;
    let instance = fixture.core.store.find_instance(fixture.instance.id)?;
    let settings = Settings {
        retry: RetryPolicy::OnFailure,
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
    assert!(
        fixture
            .core
            .store
            .start_job(&retry, instance.id, plan, &boot_at(1100), &[])?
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
