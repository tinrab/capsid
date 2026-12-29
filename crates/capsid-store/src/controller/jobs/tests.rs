use std::slice;

use capsid_core::testing::Result;
use capsid_model::{Instance, OperationKind, Valid, job::group, time::UnixMillis, workload::Spec};

use crate::{
    controller::{failure, jobs::*},
    testing::{self, candidate, new_instance, node, valid_name},
};

fn retry(request_id: RequestId) -> RetryRequest {
    RetryRequest {
        request_id,
        allow_unknown: false,
    }
}

fn setup(store: &mut ControllerStore) -> Result<(RequestId, Workload, Instance)> {
    setup_job(store, false)
}

fn setup_job(
    store: &mut ControllerStore,
    grouped: bool,
) -> Result<(RequestId, Workload, Instance)> {
    setup_on(store, grouped, None)
}

fn setup_on(
    store: &mut ControllerStore,
    grouped: bool,
    worker: Option<capsid_model::NodeId>,
) -> Result<(RequestId, Workload, Instance)> {
    let spec = serde_json::json!({"name":"batch","kind":"job","image":"hello","egress":"none"});
    setup_spec(store, grouped, worker, spec)
}

fn setup_spec(
    store: &mut ControllerStore,
    grouped: bool,
    worker: Option<capsid_model::NodeId>,
    spec: serde_json::Value,
) -> Result<(RequestId, Workload, Instance)> {
    let spec: Spec = serde_json::from_value(spec)?;
    let request = RequestId::new();
    let workload = if grouped {
        store.create_job_group(
            RequestId::new(),
            Valid::create(group::Spec {
                name: valid_name("group"),
                concurrency: 1.try_into()?,
            })?,
            UnixMillis::now(),
        )?;
        let workload =
            store.submit_group_job("group", request, Valid::create(spec)?, UnixMillis::now())?;
        let member = store
            .list_group_memberships()?
            .pop()
            .ok_or("missing member")?;
        let run = store.find_job_run("batch", workload.job.ok_or("missing run")?)?;
        store.reconcile_job_groups(
            &[job_groups::Observation {
                member,
                run,
                instance: None,
                terminated: true,
            }],
            UnixMillis::now(),
        )?;
        workload
    } else {
        store.deploy_workload(request, Valid::create(spec)?, UnixMillis::now())?
    };
    let revision = store.find_workload_revision(workload.revision)?;
    let run = revision.spec.run(revision.id);
    let resolved = testing::small_spec(run.name.as_str());
    let instance = store
        .create_instance(
            new_instance(workload.replicas[0].run_request, resolved)
                .run(capsid_model::NamedCreation {
                    run,
                    manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
                })
                .on(worker.unwrap_or_else(node)),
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
    let workload = store.find_workload(workload.id)?;
    let run = store.find_job_run("batch", workload.job.ok_or("missing job")?)?;
    let mut finished = run.clone();
    finished.attempts = 1;
    finished.state = State::Finished {
        result: Outcome::Exited {
            attempt: instance.attempt,
            outcome: capsid_protocol::ExitOutcome::Code(0),
        },
    };
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
        UnixMillis::now(),
    )?;
    store.observe_job(&run, &finished, UnixMillis::now())?;
    Ok((request, workload, instance))
}

#[test]
fn test_retry_is_atomic_and_original_deploy_receipt_keeps_its_run() -> Result {
    let mut store = testing::store()?;
    let (deploy, workload, instance) = setup(&mut store)?;
    assert!(
        store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Start,
                UnixMillis::now()
            )
            .is_err()
    );
    let request = RequestId::new();
    let now = UnixMillis::from_ms(1000);
    let retried = store.retry_job("batch", &retry(request), now)?;
    assert_ne!(retried.job, workload.job);
    assert_eq!(store.get_job_submission(deploy)?, workload.job);
    assert_eq!(store.get_job_submission(request)?, retried.job);
    assert_eq!(store.retry_job("batch", &retry(request), now)?, retried);
    let run = store.find_job_run("batch", retried.job.ok_or("missing retry")?)?;
    let State::Retrying { plan, .. } = &run.state else {
        return Err("missing retry plan".into());
    };
    assert!(store.start_job(&run, instance.id, plan, &[candidate(node())], now)?);
    let started = store.find_instance(instance.id)?;
    assert_ne!(started.attempt, instance.attempt);
    assert!(!store.start_job(&run, instance.id, plan, &[candidate(node())], now)?);
    assert_eq!(store.find_instance(instance.id)?.attempt, started.attempt);
    assert_eq!(store.find_job_run("batch", run.id)?.attempts, 0);
    assert_eq!(
        store.find_job_run("batch", run.id)?.state,
        State::Preparing {
            attempt: started.attempt
        }
    );
    Ok(())
}

#[test]
fn test_uncertainty_requires_acknowledgement_even_after_explicit_stop() -> Result {
    let mut store = testing::store()?;
    let (_, workload, instance) = setup(&mut store)?;
    let run = store.find_job_run("batch", workload.job.ok_or("missing job")?)?;
    let mut unknown = run.clone();
    let now = UnixMillis::from_ms(1000);
    unknown.state = State::Unknown {
        attempt: instance.attempt,
        reason: "lost VM".into(),
        started_at: now,
    };
    store.observe_job(&run, &unknown, UnixMillis::now())?;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(
        store
            .retry_job("batch", &retry(RequestId::new()), now)
            .is_err()
    );
    let next = store.retry_job(
        "batch",
        &RetryRequest {
            request_id: RequestId::new(),
            allow_unknown: true,
        },
        now,
    )?;
    let next = store.find_job_run("batch", next.job.ok_or("missing retry")?)?;
    let State::Retrying { plan, .. } = &next.state else {
        return Err("missing retry".into());
    };
    assert!(matches!(plan.previous, ObservedState::Unknown { .. }));
    assert!(store.start_job(&next, instance.id, plan, &[candidate(node())], now)?);
    assert_eq!(
        store.find_job_run("batch", unknown.id)?.state,
        unknown.state
    );
    Ok(())
}

#[test]
fn test_a_retry_leaves_a_worker_that_is_gone_unless_the_job_is_bound_to_it() -> Result {
    for bound in [false, true] {
        let mut store = testing::store()?;
        let (_, workload, mut instance) = setup(&mut store)?;
        if bound {
            instance = store.find_instance(instance.id)?;
            instance.spec.placement.node = Some(instance.worker);
            instances::update_instance(&store.connection, &instance, UnixMillis::now())?;
        }

        let run = store.find_job_run("batch", workload.job.ok_or("missing job")?)?;
        let mut unknown = run.clone();
        unknown.state = State::Unknown {
            attempt: instance.attempt,
            reason: "worker unavailable".into(),
            started_at: UnixMillis::from_ms(1000),
        };
        store.observe_job(&run, &unknown, UnixMillis::now())?;
        let away = failure::WorkerPresence {
            node: instance.worker,
            online: false,
            reported: true,
        };
        for millis in [1_000, 31_000] {
            store.observe_worker_availability(1, millis, slice::from_ref(&away))?;
        }

        let retried = store.retry_job(
            "batch",
            &RetryRequest {
                request_id: RequestId::new(),
                allow_unknown: true,
            },
            UnixMillis::from_ms(31_000),
        );
        if bound {
            assert!(retried.is_err());
            continue;
        }

        let retried = retried?;
        let next = store.find_job_run("batch", retried.job.ok_or("missing retry")?)?;
        assert_eq!(next.state, State::Pending);
        let replica = retried.job_replica().ok_or("missing replica")?;
        assert_eq!(replica.state, WorkloadState::Pending);
        assert!(matches!(
            retried.replicas[0].state,
            WorkloadState::Retiring { .. }
        ));
    }
    Ok(())
}

#[test]
fn test_deletion_cannot_erase_a_newly_observed_unknown_outcome() -> Result {
    let mut store = testing::store()?;
    let (_, _, instance) = setup(&mut store)?;
    let now = UnixMillis::from_ms(1000);
    let workload = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let id = workload.job.ok_or("missing job")?;
    let run = store.find_job_run("batch", id)?;
    let State::Retrying { plan, .. } = &run.state else {
        return Err("missing retry".into());
    };
    store.start_job(&run, instance.id, plan, &[candidate(node())], now)?;
    let instance = store.find_instance(instance.id)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Unknown {
            reason: "VM result lost".into(),
        },
        UnixMillis::now(),
    )?;
    let deleted = UnixMillis::from_ms(7_000);
    let tx = store.connection.write()?;
    deleting(&tx, &workload, deleted)?;
    tx.commit()?;
    let tx = store.connection.write()?;
    removed(&tx, &workload, UnixMillis::now())?;
    tx.commit()?;
    assert!(matches!(
        store.find_job_run("batch", id)?.state,
        State::Unknown { started_at, .. } if started_at == deleted
    ));
    Ok(())
}
