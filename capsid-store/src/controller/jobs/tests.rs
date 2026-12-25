use std::num;

use capsid_authority::Authority;
use capsid_core::{Category, len_u64, testing::Result};
use capsid_model::{
    Instance, OperationKind, OperationState, StartupStage, Valid,
    cluster::Marks,
    drain, execution,
    job::group,
    time::{BootId, UnixMillis},
    worker,
    workload::Spec,
};
use capsid_placement::node::Capability;

use crate::{
    controller::jobs::*,
    scope::Scope,
    testing::{self, candidate, new_instance, node, valid_name},
};

fn capacity(node: capsid_model::NodeId, cpu: usize, memory: u64) -> Result<Vec<Candidate>> {
    Ok(vec![Candidate {
        node,
        marks: Marks::default(),
        report: serde_json::from_value(serde_json::json!({
            "id":node,"boot_id":BootId::new(),"architecture":"x86_64","operating_system":"linux",
            "runtimes":["firecracker"],"mode":"confined","settled_at":0,"capabilities":["execution"],
            "scheduling":{"public_egress":false,"overhead_mib":128,"public_egress_mib":256},
            "capacity":{"logical_cpus":cpu,"vcpus":cpu,"memory_total_mib":memory,"memory_available_mib":memory,"storage_total_bytes":8u64<<30,"storage_available_bytes":8u64<<30,"checkpoint_total_bytes":0,"checkpoint_free_bytes":0}
        }))?,
    }])
}

fn retry(request_id: RequestId) -> RetryRequest {
    RetryRequest {
        request_id,
        allow_unknown: false,
    }
}

#[test]
fn test_dormant_group_retry_reacquires_capacity_without_spending_attempts() -> Result {
    for (axis, cpu, memory, prior_attempts) in [
        ("cpu", 1, 4096, 0),
        ("memory", 4, 800, 1),
        ("disk", 4, 4096, 1),
        ("peer", 4, 1050, 1),
        ("authority", 4, 1050, 1),
    ] {
        let mut store = testing::store()?;
        let node = capsid_model::NodeId::new();
        let (_, workload, instance) = setup_on(&mut store, true, Some(node))?;
        let now = UnixMillis::now();
        let command = store.worker_command(node, None)?.ok_or("missing command")?;
        store.worker_command(node, Some(&command.receipt()?))?;
        store.worker_observation(
            node,
            &execution::Observation {
                checkpoints: Vec::new(),
                lease: None,
                management: Vec::new(),
                collected: Vec::new(),
                sequence: num::NonZeroU64::MIN,
                command_sequence: command.sequence,
                instance: command.instance.clone(),
                held: None,
                completion: None,
                ownership: Some(worker::WorkerRecord {
                    instance: instance.id,
                    attempt: instance.attempt,
                    host_boot_id: BootId::new(),
                    supervisor: None,
                    observed: command.instance.observed.clone(),
                    cleanup: worker::CleanupState::TerminationConfirmed,
                }),
            },
            UnixMillis::from_ms(1),
        )?;
        let run = store.find_job_run("batch", workload.job.ok_or("missing run")?)?;
        let member = store
            .list_group_memberships()?
            .pop()
            .ok_or("missing member")?;
        store.reconcile_job_groups(
            &[job_groups::Observation {
                member,
                run,
                instance: Some(store.find_instance(instance.id)?),
                terminated: true,
            }],
            now,
        )?;
        assert_eq!(store.inspect_job_group("group")?.occupied, 0);
        let mut spec = instance.spec.clone();
        spec.name = valid_name("competing");
        let peer = store
            .create_instance(new_instance(RequestId::new(), spec).on(node))?
            .instance;
        let retry = store.retry_job("batch", &retry(RequestId::new()), now)?;
        let current = store.find_job_run("batch", retry.job.ok_or("missing retry")?)?;
        let mut run = current.clone();
        run.attempts = prior_attempts;
        store.observe_job(&current, &run, UnixMillis::now())?;
        let member = store
            .list_group_memberships()?
            .pop()
            .ok_or("missing member")?;
        store.reconcile_job_groups(
            &[job_groups::Observation {
                member,
                run: run.clone(),
                instance: Some(store.find_instance(instance.id)?),
                terminated: true,
            }],
            now,
        )?;
        assert_eq!(store.inspect_job_group("group")?.occupied, 1);
        assert!(job_groups::dormant(
            &store.connection,
            &store.find_instance(instance.id)?
        )?);
        let mut candidates = capacity(node, cpu, memory)?;
        match axis {
            "disk" => {
                candidates[0].report.capacity.storage_available_bytes =
                    (512 + 2 * u64::from(instance.spec.resources.writable_mib) - 1) * 1024 * 1024;
            }
            "peer" => {
                candidates[0].report.peer_network = Some(capsid_p2p::MemoryReservation {
                    version: capsid_p2p::MEMORY_RESERVATION_VERSION,
                    memory_mib: 64,
                });
            }
            "authority" => {
                candidates[0]
                    .report
                    .capabilities
                    .insert(Capability::RestrictedEgress);
            }
            _ => {}
        }
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry plan".into());
        };
        assert!(matches!(
            store.start_job(&run, instance.id, plan, &candidates, now),
            Err(StoreError::Unplaced(_))
        ));
        assert_eq!(store.find_instance(instance.id)?.attempt, instance.attempt);
        assert_eq!(store.find_job_run("batch", run.id)?, run);
        store.observe_instance(
            peer.id,
            peer.attempt,
            ObservedState::Stopped { outcome: None },
            UnixMillis::now(),
        )?;
        store.request_operation(
            peer.id,
            RequestId::new(),
            OperationKind::Remove,
            UnixMillis::now(),
        )?;
        store.observe_instance(
            peer.id,
            peer.attempt,
            ObservedState::Removed,
            UnixMillis::now(),
        )?;
        assert!(store.start_job(&run, instance.id, plan, &candidates, now)?);
        assert_eq!(
            store.find_job_run("batch", run.id)?.attempts,
            prior_attempts
        );
    }
    Ok(())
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
fn test_grouped_lifecycle_replays_are_bounded_without_suppressing_a_new_retry_cancellation()
-> Result {
    let mut store = testing::store()?;
    let (_, _, instance) = setup_job(&mut store, true)?;
    assert!(
        store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Stop,
                UnixMillis::now()
            )
            .is_err()
    );
    let now = UnixMillis::now();
    let pending = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let pending_run = store.find_job_run("batch", pending.job.ok_or("missing pending run")?)?;
    let first = RequestId::new();
    let stopped =
        store.request_operation(instance.id, first, OperationKind::Stop, UnixMillis::now())?;
    assert_eq!(
        store
            .request_operation(instance.id, first, OperationKind::Stop, UnixMillis::now())?
            .id,
        stopped.id
    );
    assert!(
        store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Stop,
                UnixMillis::now()
            )
            .is_err()
    );
    let mut finished = pending_run.clone();
    finished.state = State::Finished {
        result: Outcome::Cancelled {
            attempt: Some(instance.attempt),
        },
    };
    assert!(store.observe_job(&pending_run, &finished, UnixMillis::now())?);
    let retried = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let run = store.find_job_run("batch", retried.job.ok_or("missing run")?)?;
    let later = RequestId::new();
    let cancelled =
        store.request_operation(instance.id, later, OperationKind::Stop, UnixMillis::now())?;
    assert_ne!(cancelled.id, stopped.id);
    assert!(
        store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Stop,
                UnixMillis::now()
            )
            .is_err()
    );
    let State::Retrying { plan, .. } = &run.state else {
        return Err("missing retry plan".into());
    };
    assert!(!store.start_job(&run, instance.id, plan, &[candidate(node())], now)?);
    let remove = RequestId::new();
    let removed = store.request_operation(
        instance.id,
        remove,
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .request_operation(
                instance.id,
                remove,
                OperationKind::Remove,
                UnixMillis::now()
            )?
            .id,
        removed.id
    );
    assert!(
        store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Remove,
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.find_instance(instance.id)?.attempt, instance.attempt);
    Ok(())
}

#[test]
fn test_group_cancellation_suppresses_an_already_accepted_retry_without_replacing_its_attempt()
-> Result {
    let mut store = testing::store()?;
    let (_, initial, instance) = setup_job(&mut store, true)?;
    let now = UnixMillis::now();
    let selected = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let run = store.find_job_run("batch", selected.job.ok_or("missing run")?)?;
    let State::Retrying { plan, .. } = &run.state else {
        return Err("missing retry plan".into());
    };
    store.cancel_job_group("group", RequestId::new(), UnixMillis::now())?;
    assert!(!store.start_job(&run, instance.id, plan, &[candidate(node())], now)?);
    assert_eq!(store.find_instance(instance.id)?.attempt, instance.attempt);
    assert_eq!(store.inspect_job_group("group")?.occupied, 1);
    assert_eq!(store.page_job_runs("batch", None)?.records.len(), 2);
    assert!(matches!(
        store
            .find_job_run("batch", initial.job.ok_or("missing initial run")?)?
            .state,
        State::Finished {
            result: Outcome::Exited {
                outcome: capsid_protocol::ExitOutcome::Code(0),
                ..
            }
        }
    ));
    assert!(
        store
            .retry_job("batch", &retry(RequestId::new()), now)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_admitted_group_retry_waits_for_node_resume_before_creating_a_new_attempt() -> Result {
    let mut store = testing::store()?;
    let node = capsid_model::NodeId::new();
    let (_, _, instance) = setup_on(&mut store, true, Some(node))?;
    let now = UnixMillis::now();
    let workload = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let run = store.find_job_run("batch", workload.job.ok_or("missing run")?)?;
    let State::Retrying { plan, .. } = &run.state else {
        return Err("missing retry plan".into());
    };
    store.drain_node(
        node,
        Valid::create(drain::DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::from_ms(0),
    )?;
    assert!(matches!(
        store.start_job(&run, instance.id, plan, &capacity(node, 1, 4096)?, now),
        Err(StoreError::Unplaced(_))
    ));
    assert_eq!(store.find_instance(instance.id)?.attempt, instance.attempt);
    assert_eq!(store.find_job_run("batch", run.id)?, run);
    assert_eq!(store.inspect_job_group("group")?.occupied, 1);
    store.resume_node(node, RequestId::new(), UnixMillis::from_ms(1))?;
    assert!(store.start_job(&run, instance.id, plan, &capacity(node, 1, 4096)?, now)?);
    assert_ne!(store.find_instance(instance.id)?.attempt, instance.attempt);
    Ok(())
}

#[test]
fn test_grouped_retry_limit_rolls_back_new_run_and_preserves_original_receipts() -> Result {
    let mut store = testing::store()?;
    let (deploy, initial, instance) = setup_job(&mut store, true)?;
    let now = UnixMillis::now();
    let mut selected = initial;
    let mut last_request = deploy;
    for _ in 1..group::MAX_RETAINED_RUNS {
        last_request = RequestId::new();
        selected = store.retry_job("batch", &retry(last_request), now)?;
        let run = store.find_job_run("batch", selected.job.ok_or("missing run")?)?;
        let mut finished = run.clone();
        finished.state = State::Finished {
            result: Outcome::Exited {
                attempt: instance.attempt,
                outcome: capsid_protocol::ExitOutcome::Code(0),
            },
        };
        assert!(store.observe_job(&run, &finished, UnixMillis::now())?);
    }
    let started = store.page_job_runs("batch", None)?.records;
    let first = started.first().ok_or("missing run")?.id.to_string();
    assert_eq!(
        store.page_job_runs("batch", Some(&first))?.records,
        started[1..]
    );
    let rejected = RequestId::new();
    assert!(matches!(
        store.retry_job("batch", &retry(rejected), now),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    assert_eq!(store.find_workload("batch")?, selected);
    assert_eq!(
        len_u64(store.page_job_runs("batch", None)?.records.len()),
        group::MAX_RETAINED_RUNS
    );
    assert!(
        receipts::get::<workloads::Request>(
            &store.connection,
            Scope::All,
            RequestKind::Workload,
            rejected
        )?
        .is_none()
    );
    assert_eq!(
        store.retry_job("batch", &retry(last_request), now)?,
        selected
    );
    assert_eq!(store.get_job_submission(last_request)?, selected.job);
    assert_eq!(
        store.get_job_submission(deploy)?,
        store
            .page_job_runs("batch", None)?
            .records
            .first()
            .map(|run| run.id)
    );
    Ok(())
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
fn test_an_old_manual_stop_allows_explicit_retry_but_a_later_stop_cancels_it() -> Result {
    let mut store = testing::store()?;
    let (_, _, instance) = setup(&mut store)?;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    let now = UnixMillis::from_ms(1000);
    let workload = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let run = store.find_job_run("batch", workload.job.ok_or("missing job")?)?;
    let State::Retrying { plan, .. } = &run.state else {
        return Err("missing retry".into());
    };
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(!store.start_job(&run, instance.id, plan, &[candidate(node())], now)?);
    assert_eq!(store.find_instance(instance.id)?.attempt, instance.attempt);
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
fn test_removing_a_job_preserves_an_observed_result_but_cancels_a_pending_retry() -> Result {
    let mut store = testing::store()?;
    let (_, workload, instance) = setup(&mut store)?;
    let id = workload.job.ok_or("missing job")?;
    let original = store.find_job_run("batch", id)?;
    let tx = store.connection.write()?;
    deleting(&tx, &workload, UnixMillis::now())?;
    tx.commit()?;
    assert_eq!(store.find_job_run("batch", id)?, original);
    let now = UnixMillis::from_ms(1000);
    let retried = store.retry_job("batch", &retry(RequestId::new()), now)?;
    let tx = store.connection.write()?;
    deleting(&tx, &retried, UnixMillis::now())?;
    tx.commit()?;
    assert!(matches!(
        store
            .find_job_run("batch", retried.job.ok_or("missing retry")?)?
            .state,
        State::Stopping {
            timed_out: false,
            ..
        }
    ));
    let tx = store.connection.write()?;
    removed(&tx, &retried, UnixMillis::now())?;
    tx.commit()?;
    assert!(
        matches!(store.find_job_run("batch", retried.job.ok_or("missing retry")?)?.state, State::Finished { result: Outcome::Cancelled { attempt: Some(attempt) } } if attempt == instance.attempt)
    );
    assert_eq!(store.find_job_run("batch", id)?, original);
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

fn scheduled(store: &mut ControllerStore, concurrency: &str) -> Result<Workload> {
    let spec = serde_json::json!({
        "name":"batch","kind":"job","image":"hello","egress":"none",
        "job":{"schedule":"* * * * *","concurrency":concurrency},
    });
    Ok(setup_spec(store, false, None, spec)?.1)
}

const MINUTE: u64 = 60_000;

fn minute(index: u64) -> UnixMillis {
    UnixMillis::from_ms(1_800_000_000_000 - 1_800_000_000_000 % MINUTE + index * MINUTE + 1)
}

fn runs(store: &ControllerStore) -> Result<usize> {
    Ok(store.page_job_runs("batch", None)?.records.len())
}

#[test]
fn test_a_schedule_starts_one_run_for_missed_slots_and_a_new_controller_does_not_repeat_it()
-> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let workload = scheduled(&mut store, "skip")?;
    store.schedule_job(workload.id, minute(0))?;
    assert_eq!(runs(&store)?, 1);

    store.schedule_job(workload.id, minute(5))?;
    let state = store
        .find_workload(workload.id)?
        .schedule
        .ok_or("no schedule")?;
    assert_eq!((runs(&store)?, state.started), (2, 1));
    assert_eq!(
        state.next_slot,
        Some(UnixMillis::from_ms(minute(6).as_ms() - 1))
    );

    // A controller that takes over at the same moment sees the slot handled.
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    store.schedule_job(workload.id, minute(5))?;
    assert_eq!(runs(&store)?, 2);

    // The new run has not finished, so `skip` drops the next slot.
    store.schedule_job(workload.id, minute(6))?;
    let state = store
        .find_workload(workload.id)?
        .schedule
        .ok_or("no schedule")?;
    assert_eq!((runs(&store)?, state.skipped, state.pending), (2, 1, false));
    Ok(())
}

#[test]
fn test_a_queued_slot_starts_when_the_running_job_finishes() -> Result {
    let mut store = testing::store()?;
    let workload = scheduled(&mut store, "queue")?;
    store.schedule_job(workload.id, minute(0))?;
    store.schedule_job(workload.id, minute(1))?;
    store.schedule_job(workload.id, minute(2))?;
    let current = store.find_workload(workload.id)?;
    assert!(current.schedule.as_ref().is_some_and(|state| state.pending));
    assert_eq!(runs(&store)?, 2);

    let run = store.find_job_run("batch", current.job.ok_or("no run")?)?;
    let mut finished = run.clone();
    finished.state = State::Finished {
        result: Outcome::Cancelled { attempt: None },
    };
    store.observe_job(&run, &finished, UnixMillis::now())?;
    store.schedule_job(workload.id, minute(2))?;
    let state = store
        .find_workload(workload.id)?
        .schedule
        .ok_or("no schedule")?;
    assert_eq!((runs(&store)?, state.started, state.pending), (3, 2, false));
    Ok(())
}

#[test]
fn test_a_startup_rejection_keeps_its_category_after_the_operation_and_a_reopen() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let creation =
        store.create_instance(new_instance(RequestId::new(), testing::spec("refused")))?;
    let instance = &creation.instance;
    let category = Category::PermissionDenied;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Failed {
            stage: StartupStage::Preparation,
            reason: "sanitized rejection".into(),
            category: Some(category),
        },
        UnixMillis::now(),
    )?;
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert!(matches!(store.find_operation(creation.operation.id)?.state,
        OperationState::Failed { category: Some(retained), .. } if retained == category));
    assert!(matches!(job::known(&store.find_instance(instance.id)?),
        Some(Outcome::Failed { category: Some(retained), .. }) if retained == category));
    assert!(matches!(store.list_attempts("refused")?[0].observed,
        ObservedState::Failed { category: Some(retained), .. } if retained == category));
    Ok(())
}
