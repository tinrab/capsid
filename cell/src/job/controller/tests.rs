use super::*;
use crate::{
    cluster::{Availability, Node},
    domain::{
        EgressPolicy, Instance, InstanceSpec, NamedCreation, NodeId, OperationKind,
        restart::BootTime,
    },
    egress::{
        access::{Definition, Destination, Limits, Operation, Permission, Policy},
        grants::{Handle, Issue, Scope, Target},
    },
    error::Category,
    host::StateLayout,
    runtime::Firecracker,
    store::{NewInstance, Placement},
    supervisor::RuntimeMode,
    worker::{DriverPaths, Worker, WorkerConfig},
};

#[cfg(feature = "fault-injection")]
use crate::domain::PendingReason;
#[cfg(feature = "fault-injection")]
use std::fs;
use std::{error::Error, path::PathBuf, slice, time::Instant};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

struct Fixture {
    _root: tempfile::TempDir,
    state: PathBuf,
    worker: Worker,
    management: management::Controller,
    store: ControllerStore,
    workload: Workload,
    instance: Instance,
}

fn now(millis: u64) -> BootTime {
    BootTime {
        boot_id: "fixture-boot".into(),
        millis,
    }
}

impl Fixture {
    fn create() -> Result<Self> {
        Self::on(None)
    }

    fn on(node: Option<NodeId>) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let state = root.path().join("node");
        let paths = DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: Some(Firecracker {
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            }),
            docker: None,
        };
        let mode = RuntimeMode::DiagnosticUnjailed;
        let worker = Worker::open(WorkerConfig::new(state.clone(), mode, paths.clone()))?;
        let management =
            management::Controller::open(&state, mode, paths, None, management::Recovery::Release)?;
        let mut store = ControllerStore::open(&state.controller_db())?;
        let policy = store.put_egress(
            RequestId::new(),
            "agent",
            None,
            Definition::Policy(Policy {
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
            }),
        )?;
        let spec = serde_json::from_value(serde_json::json!({
            "name":"batch", "kind":"job", "image":"hello",
            "egress":EgressPolicy::Restricted(policy.reference),
            "job":{"retry":"on_failure", "max_attempts":3,"backoff_ms":100,"timeout_ms":100}
        }))?;
        let workload = store.deploy_workload(RequestId::new(), spec)?;
        let revision = store.find_workload_revision(workload.revision)?;
        let run = revision.spec.run(revision.id);
        let resolved: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"environment":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32},"egress":run.launch.egress
        }))?;
        let instance = store
            .create_instance(NewInstance {
                placement: Placement::from_worker(node),
                ..NewInstance::new(workload.replicas[0].run_request, resolved).run(NamedCreation {
                    run,
                    manifest: cell_protocol::ContentDigest::read(b"fixture".as_slice())?,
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
        )?;
        let workload = store.find_workload("batch")?;
        Ok(Self {
            _root: root,
            state,
            worker,
            management,
            store,
            workload,
            instance,
        })
    }

    fn context(&mut self, millis: u64) -> Context<'_> {
        Context {
            root: &self.state,
            store: &mut self.store,
            worker: &mut self.worker,
            now: Instant::now(),
            unix_ms: millis,
            boot: now(millis),
        }
    }

    fn poll(&mut self, millis: u64) -> Result {
        let workload = self.workload.clone();
        let management = &self.management;
        let mut context = Context {
            root: &self.state,
            store: &mut self.store,
            worker: &mut self.worker,
            now: Instant::now(),
            unix_ms: millis,
            boot: now(millis),
        };
        poll_workload(&mut context, management, &workload)?;
        Ok(())
    }

    fn run(&self) -> Result<Run> {
        Ok(self
            .store
            .find_job_run("batch", self.workload.job.ok_or("missing job")?)?)
    }

    fn observe(&mut self, state: ObservedState) -> Result {
        let instance = self.store.find_instance(self.instance.id)?;
        self.store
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
        code: Some(Category::PermissionDenied),
        reason: "sanitized rejection".into(),
    })?;
    fixture.worker.reconcile(&mut fixture.store)?;
    fixture.poll(2000)?;
    fixture.poll(3000)?;
    let finished = fixture.run()?;
    assert_eq!(finished.attempts, 1);
    assert!(matches!(
        finished.state,
        State::Finished {
            result: Outcome::Failed {
                code: Some(Category::PermissionDenied),
                ..
            }
        }
    ));
    fixture.poll(61000)?;
    assert_eq!(fixture.run()?, finished);
    assert_eq!(
        fixture.store.find_instance(fixture.instance.id)?.attempt,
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
    for millis in [1000, 61000, 121000] {
        fixture.worker.reconcile(&mut fixture.store)?;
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
            fixture.store.find_instance(fixture.instance.id)?.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: Some(PendingReason::ResourceCapacity),
            }
        );
        assert!(!fixture.state.attempt(fixture.instance.attempt).exists());
    }
    assert!(flag.with_extension("reached").exists());
    fixture
        .store
        .request_operation(fixture.instance.id, RequestId::new(), OperationKind::Stop)?;
    fixture.worker.reconcile(&mut fixture.store)?;
    fixture.poll(122000)?;
    assert_eq!(fixture.run()?.attempts, 0);
    let stopped = fixture.store.find_instance(fixture.instance.id)?;
    assert_eq!(stopped.observed, ObservedState::Stopped { outcome: None });
    fs::remove_file(flag)?;
    fixture.worker.reconcile(&mut fixture.store)?;
    let retained = fixture.store.find_instance(fixture.instance.id)?;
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
    drop(fixture.store);
    fixture.store = ControllerStore::open(&path)?;
    fixture.poll(121000)?;
    assert_eq!(fixture.run()?, before);
    fixture.observe(ObservedState::Pending {
        stage: StartupStage::Boot,
        reason: None,
    })?;
    fixture.poll(121000)?;
    assert_eq!(fixture.run()?.attempts, 1);
    assert_eq!(
        fixture.run()?.state,
        State::Watching {
            attempt: fixture.instance.attempt,
            started: now(121000)
        }
    );
    fixture.poll(121099)?;
    assert!(matches!(fixture.run()?.state, State::Watching { .. }));
    fixture.poll(121100)?;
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
    fixture
        .store
        .request_operation(fixture.instance.id, RequestId::new(), OperationKind::Stop)?;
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
    fixture.poll(121000)?;
    assert_eq!(fixture.run()?, unknown);
    assert_eq!(
        fixture.store.find_instance(fixture.instance.id)?.attempt,
        fixture.instance.attempt
    );
    Ok(())
}

#[test]
fn test_lost_worker_during_preparation_retains_uncertainty_after_reconnection() -> Result {
    let node = NodeId::new();
    let mut fixture = Fixture::on(Some(node))?;
    fixture.poll(1000)?;
    let mut report: Node = serde_json::from_value(serde_json::json!({
        "id":node,"role":"worker","availability":"offline","agent":null,
        "controller_epoch":1,"last_sequence":1,"observation_age_ms":0,
        "report":{"id":node,"boot_id":"worker-boot","architecture":"x86_64",
            "operating_system":"linux","runtimes":["firecracker"],"diagnostic_unjailed":true,
            "capacity":{"logical_cpus":8,"memory_total_mib":8192,"memory_available_mib":8192,
                "storage_total_bytes":10000000000u64,"storage_available_bytes":10000000000u64}}
    }))?;
    fixture
        .store
        .observe_worker_availability(1, &now(1000), slice::from_ref(&report))?;
    fixture
        .store
        .observe_worker_availability(1, &now(31000), slice::from_ref(&report))?;
    fixture.poll(31000)?;
    let unknown = fixture.run()?;
    assert_eq!(unknown.attempts, 1);
    assert!(matches!(unknown.state, State::Unknown { .. }));
    assert!(unknown.unavailability.is_some());
    report.availability = Availability::Online;
    fixture
        .store
        .observe_worker_availability(1, &now(32000), &[report])?;
    fixture.poll(61000)?;
    assert_eq!(fixture.run()?, unknown);
    assert_eq!(
        fixture.store.find_instance(fixture.instance.id)?.attempt,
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
    })?;
    fixture.poll(1000)?;
    let scope = Scope {
        cluster: None,
        node: NodeId::new(),
        instance: fixture.instance.id,
        attempt: fixture.instance.attempt,
    };
    let grant = fixture.store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: scope.clone(),
        },
        1000,
    )?;
    let handle = Handle {
        grant: grant.id,
        scope: scope.clone(),
    };
    let id = RequestId::new();
    fixture.store.reserve_egress_operation(
        id,
        &handle,
        Target::Proxy {
            destination: Destination::authority("example.com:443", None)?,
            operation: Operation::Connect,
        },
        1000,
    )?;
    fixture.store.reserve_egress_bytes(id, &handle, 7, 1000)?;
    fixture.store.confirm_egress_termination(&scope, 1000)?;
    let charged = fixture.store.find_egress_grant(grant.id)?;
    let Definition::Policy(mut replacement) =
        fixture.store.find_egress_revision(grant.policy)?.definition
    else {
        return Err("missing policy".into());
    };
    replacement.permissions[0].destination = Destination::authority("other.example.com:443", None)?;
    fixture
        .store
        .remove_egress(RequestId::new(), grant.policy)?;
    let reused = fixture.store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Definition::Policy(replacement),
    )?;
    assert_ne!(reused.reference.id, grant.policy.id);
    fixture.observe(ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(1)),
    })?;
    let current = fixture.run()?;
    let instance = fixture.store.find_instance(fixture.instance.id)?;
    let settings = Settings {
        retry: super::super::RetryPolicy::OnFailure,
        max_attempts: 3,
        backoff_ms: 100,
        timeout_ms: Some(100),
    };
    let step = Step {
        run: &current,
        instance: &instance,
        settings: &settings,
    };
    step.finish(
        &mut fixture.context(1000),
        Outcome::Exited {
            attempt: instance.attempt,
            outcome: cell_protocol::ExitOutcome::Code(1),
        },
    )?;
    let retry = fixture.run()?;
    let State::Retrying { plan, .. } = &retry.state else {
        return Err("missing retry".into());
    };
    assert!(
        fixture
            .store
            .start_job(&retry, instance.id, plan, &now(1100), &[])?
    );
    let next = fixture.store.find_instance(instance.id)?;
    assert_ne!(next.attempt, instance.attempt);
    assert_eq!(next.spec.egress, EgressPolicy::Restricted(grant.policy));
    fixture.poll(121000)?;
    assert_eq!(fixture.run()?.attempts, 1);
    assert_eq!(
        fixture.run()?.state,
        State::Preparing {
            attempt: next.attempt
        }
    );
    let allowance = fixture.store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                attempt: next.attempt,
                ..scope
            },
        },
        121000,
    )?;
    assert_ne!(allowance.id, grant.id);
    assert_eq!(allowance.policy, grant.policy);
    assert_eq!(allowance.usage.requests, 0);
    assert_eq!(allowance.usage.bytes, 0);
    assert_eq!(fixture.store.find_egress_grant(grant.id)?, charged);
    fixture.observe(ObservedState::Pending {
        stage: StartupStage::Boot,
        reason: None,
    })?;
    fixture.poll(121000)?;
    assert_eq!(fixture.run()?.attempts, 2);
    fixture.poll(121001)?;
    assert_eq!(fixture.run()?.attempts, 2);
    Ok(())
}
