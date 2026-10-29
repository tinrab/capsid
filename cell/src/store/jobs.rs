//! Job run receipts and atomic retry ownership share the controller transaction.

use super::{ControllerStore, StoreError, workloads};
use crate::{
    domain::{DesiredState, InstanceId, JobRunId, ObservedState, OperationKind, RequestId},
    job::{Outcome, RetryPlan, Run, State},
    restart::{BootTime, Origin},
    workload::{Lifecycle, State as WorkloadState, Workload},
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

pub(super) fn read(connection: &Connection, id: JobRunId) -> Result<Run, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM job_runs WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Conflict(format!("job run not found: {id}")))?;
    Ok(serde_json::from_str(&record)?)
}
pub(super) fn save(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE job_runs SET record=?1 WHERE id=?2",
        params![serde_json::to_string(run)?, run.id.to_string()],
    )?;
    Ok(())
}
fn insert(connection: &Connection, run: &Run) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO job_runs(id,workload,record) VALUES(?1,?2,?3)",
        params![
            run.id.to_string(),
            run.workload.to_string(),
            serde_json::to_string(run)?
        ],
    )?;
    Ok(())
}
pub(super) fn insert_initial(
    connection: &Connection,
    workload: &Workload,
) -> Result<(), StoreError> {
    if let Some(id) = workload.job {
        insert(
            connection,
            &Run {
                unavailability: None,
                id,
                workload: workload.id,
                revision: workload.revision,
                attempts: 0,
                last_failure: None,
                state: State::Pending,
            },
        )?;
    }
    Ok(())
}
pub(super) fn removed(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    if let Some(id) = workload.job {
        let mut run = read(connection, id)?;
        if !matches!(run.state, State::Finished { .. } | State::Unknown { .. }) {
            let attempt = match &run.state {
                State::Preparing { attempt }
                | State::Watching { attempt, .. }
                | State::Stopping { attempt, .. } => Some(*attempt),
                State::Retrying { plan, .. } => Some(plan.attempt),
                _ => None,
            };
            run.state = State::Finished {
                result: Outcome::Cancelled { attempt },
            };
            save(connection, &run)?;
        }
    }
    Ok(())
}

/// Preserve an already observed result before removal overwrites instance state.
pub(super) fn deleting(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    let Some(id) = workload.job else {
        return Ok(());
    };
    let mut run = read(connection, id)?;
    if matches!(run.state, State::Finished { .. } | State::Unknown { .. }) {
        return Ok(());
    }
    let instance: Option<String> = connection
        .query_row(
            "SELECT record FROM instances WHERE creation_request=?1",
            [workload
                .job_replica()
                .ok_or_else(|| StoreError::Conflict("finite job allocation is missing".into()))?
                .run_request
                .to_string()],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(instance) = instance {
        let instance: crate::domain::Instance = serde_json::from_str(&instance)?;
        if let ObservedState::Unknown { reason } = &instance.observed
            && matches!(run.state, State::Preparing { .. } | State::Watching { .. })
        {
            let started = if let State::Watching { started, .. } = &run.state {
                started.clone()
            } else {
                run.attempts = run
                    .attempts
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Conflict("job attempt counter exhausted".into()))?;
                crate::host::boot_time()?
            };
            run.state = State::Unknown {
                attempt: instance.attempt,
                reason: reason.clone(),
                started,
            };
        } else if !matches!(run.state, State::Stopping { .. } | State::Retrying { .. })
            && let Some(result) = crate::job::known(&instance)
        {
            run.attempts = run.attempts.max(1);
            run.state = State::Finished { result };
        } else {
            run.state = State::Stopping {
                attempt: instance.attempt,
                stop: RequestId::internal(),
                timed_out: false,
            };
        }
    } else {
        run.state = State::Finished {
            result: Outcome::Cancelled { attempt: None },
        };
    }
    save(connection, &run)
}

pub(super) fn instance_removing(
    connection: &Connection,
    instance: &crate::domain::Instance,
) -> Result<(), StoreError> {
    if let Some(workload) = workloads::owner(connection, instance.id)? {
        deleting(connection, &workload)?;
    }
    Ok(())
}

fn selected(tx: &Transaction<'_>, expected: &Run) -> Result<Option<Workload>, StoreError> {
    let workload = workloads::find(tx, &expected.workload.to_string())?;
    if workload.job != Some(expected.id)
        || matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed)
        || read(tx, expected.id)? != *expected
    {
        return Ok(None);
    }
    Ok(Some(workload))
}

pub(super) fn needs_operator_stop(
    connection: &Connection,
    instance: &crate::domain::Instance,
) -> Result<bool, StoreError> {
    let operation: crate::domain::Operation = serde_json::from_str(&connection.query_row(
        "SELECT record FROM operations WHERE id=?1",
        [instance.operation.to_string()],
        |row| row.get::<_, String>(0),
    )?)?;
    if !operation.source.is_operator() {
        return Ok(true);
    }
    let Some(workload) = workloads::owner(connection, instance.id)? else {
        return Ok(false);
    };
    let Some(run) = workload.job else {
        return Ok(false);
    };
    Ok(
        matches!(read(connection, run)?.state, State::Retrying { plan, .. } if plan.accepted_operation == instance.operation),
    )
}

impl ControllerStore {
    /// Read a finite run by immutable identity, verifying its declaration owner.
    pub fn job_run(&self, target: &str, id: JobRunId) -> Result<Run, StoreError> {
        let workload = workloads::find(&self.connection, target)?;
        let run = read(&self.connection, id)?;
        if run.workload != workload.id {
            return Err(StoreError::Conflict(
                "job run belongs to another workload".into(),
            ));
        }
        Ok(run)
    }
    /// List retained operator-requested runs, including uncertainty and final results.
    pub fn job_runs(&self, target: &str) -> Result<Vec<Run>, StoreError> {
        let workload = workloads::find(&self.connection, target)?;
        if workload.job.is_none() {
            return Err(StoreError::Conflict(
                "workload is a service, not a finite job".into(),
            ));
        }
        let mut statement = self
            .connection
            .prepare("SELECT record FROM job_runs WHERE workload=?1 ORDER BY rowid")?;
        statement
            .query_map([workload.id.to_string()], |row| row.get::<_, String>(0))?
            .map(|record| serde_json::from_str(&record?).map_err(StoreError::from))
            .collect()
    }
    /// Resolve the original run of a deployment/retry response without rerunning it.
    pub(crate) fn job_submission(&self, id: RequestId) -> Result<Option<JobRunId>, StoreError> {
        Ok(match workloads::request(&self.connection, id)? {
            Some(workloads::Request::Deploy { job, .. }) => job,
            Some(workloads::Request::RetryJob { job, .. }) => Some(job),
            _ => None,
        })
    }
    /// Compare and save only the currently selected finite run.
    pub(crate) fn observe_job(&mut self, expected: &Run, next: &Run) -> Result<bool, StoreError> {
        if expected == next {
            return Ok(true);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if selected(&tx, expected)?.is_none() {
            return Ok(false);
        }
        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }
    /// Accept an explicit new run, requiring acknowledgement of uncertain effects.
    pub fn retry_job(
        &mut self,
        target: &str,
        id: RequestId,
        allow_unknown: bool,
        now: &BootTime,
    ) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(request) = workloads::request(&tx, id)? {
            return match request {
                workloads::Request::RetryJob {
                    target: original,
                    workload,
                    allow_unknown: accepted,
                    ..
                } if accepted == allow_unknown
                    && (target == original || target == workload.to_string()) =>
                {
                    workloads::find(&tx, &workload.to_string())
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID already used with different input".into(),
                )),
            };
        }
        let mut workload = workloads::find(&tx, target)?;
        let current = read(
            &tx,
            workload
                .job
                .ok_or_else(|| StoreError::Conflict("only finite jobs can be retried".into()))?,
        )?;
        let replica = workload
            .job_replica()
            .ok_or_else(|| StoreError::Conflict("finite job allocation is missing".into()))?;
        if workload.state != Lifecycle::Active
            || !matches!(replica.state, WorkloadState::Bound { .. })
        {
            return Err(StoreError::Conflict("job must have a retained instance before retry; remove and redeploy if acquisition failed or the declaration was removed".into()));
        }
        if !matches!(
            current.state,
            State::Finished { .. } | State::Unknown { .. }
        ) {
            return Err(StoreError::Conflict(
                "job is still active; stop it or wait for its result before retry".into(),
            ));
        }
        let instance = super::find_instance(
            &tx,
            match replica.state {
                WorkloadState::Bound { instance } => instance,
                _ => return Err(StoreError::Conflict("job has no instance".into())),
            },
        )?;
        if instance.desired == DesiredState::Absent {
            return Err(StoreError::Conflict(
                "job instance was removed; deploy a fresh declaration".into(),
            ));
        }
        if let Some(node) = instance.worker {
            super::drain::admit(&tx, node)?;
            super::failure::admit(&tx, node)?;
        }
        let uncertain = matches!(current.state, State::Unknown { .. })
            || matches!(instance.observed, ObservedState::Unknown { .. });
        if uncertain && !allow_unknown {
            return Err(StoreError::Conflict("job outcome is unknown; retry requires --allow-unknown because application effects may repeat".into()));
        }
        let previous = match &current.state {
            State::Unknown { reason, .. } => ObservedState::Unknown {
                reason: reason.clone(),
            },
            _ => instance.observed.clone(),
        };
        let next = Run {
            unavailability: None,
            id: JobRunId::new(),
            workload: workload.id,
            revision: workload.revision,
            attempts: 0,
            last_failure: None,
            state: State::Retrying {
                plan: Box::new(RetryPlan {
                    attempt: instance.attempt,
                    previous,
                    accepted_operation: instance.operation,
                    stop: RequestId::internal(),
                    start: RequestId::internal(),
                    delay_ms: 0,
                    not_before: now.clone(),
                }),
                blocked: None,
            },
        };
        insert(&tx, &next)?;
        super::job_groups::retry_member(&tx, workload.id, next.id)?;
        workload.job = Some(next.id);
        workloads::save(&tx, &workload)?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                id.to_string(),
                serde_json::to_string(&workloads::Request::RetryJob {
                    target: target.into(),
                    workload: workload.id,
                    job: next.id,
                    allow_unknown
                })?
            ],
        )?;
        tx.commit()?;
        Ok(workload)
    }
    /// Quiesce the same attempt with a job-owned stop, preserving uncertainty.
    pub(crate) fn stop_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        request: RequestId,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if selected(&tx, run)?.is_none() {
            return Ok(());
        }
        super::request_in_transaction(
            &tx,
            instance,
            request,
            OperationKind::Stop,
            Origin::Job { previous: None },
        )?;
        tx.commit()?;
        Ok(())
    }
    /// Commit an authorized attempt and its updated finite-run state atomically.
    pub(crate) fn start_job(
        &mut self,
        run: &Run,
        instance: InstanceId,
        plan: &RetryPlan,
        now: &BootTime,
        candidates: &[crate::placement::Candidate],
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if selected(&tx, run)?.is_none() || !plan.not_before.reached_by(now) {
            return Ok(false);
        }
        if !super::job_groups::admitted(&tx, run.workload)? {
            return Ok(false);
        }
        let previous = super::find_instance(&tx, instance)?;
        if previous.attempt != plan.attempt || previous.desired == DesiredState::Absent {
            return Ok(false);
        }
        if let Some(node) = previous.worker {
            super::drain::admit(&tx, node)?;
            super::failure::admit(&tx, node)?;
        }
        if previous.operation != plan.accepted_operation && {
            let operation: crate::domain::Operation = serde_json::from_str(&tx.query_row(
                "SELECT record FROM operations WHERE id=?1",
                [previous.operation.to_string()],
                |row| row.get::<_, String>(0),
            )?)?;
            operation.source.is_operator()
                && matches!(
                    operation.action,
                    OperationKind::Stop | OperationKind::Remove
                )
        } {
            return Ok(false);
        }
        if previous.worker.is_some() {
            crate::placement::admit_restart(&tx, &previous, candidates)?;
        }
        super::request_in_transaction(
            &tx,
            instance,
            plan.start,
            OperationKind::Start,
            Origin::Job {
                previous: Some(&plan.previous),
            },
        )?;
        let current = super::find_instance(&tx, instance)?;
        let mut next = run.clone();
        next.state = State::Preparing {
            attempt: current.attempt,
        };
        save(&tx, &next)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Capability;
    use crate::versions;
    use crate::{
        domain::{Instance, OperationKind},
        workload::Spec,
    };

    type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn capacity(
        node: crate::domain::NodeId,
        cpu: usize,
        memory: u64,
    ) -> Result<Vec<crate::placement::Candidate>> {
        Ok(vec![crate::placement::Candidate {
            node,
            report: serde_json::from_value(serde_json::json!({
                "id":node,"boot_id":"test","architecture":"x86_64","operating_system":"linux",
                "runtime":"firecracker","diagnostic_unjailed":true,"capabilities":["execution"],
                "scheduling":{"version":1,"labels":{},"public_egress":false,"overhead_mib":128,"public_egress_mib":256,"jobs_version":versions::CLUSTER},
                "capacity":{"logical_cpus":cpu,"memory_total_mib":memory,"memory_available_mib":memory,"storage_total_bytes":8u64<<30,"storage_available_bytes":8u64<<30}
            }))?,
        }])
    }

    #[test]
    fn dormant_group_retry_reacquires_capacity_without_spending_attempts() -> Result {
        for (axis, cpu, memory, prior_attempts) in [
            ("cpu", 1, 4096, 0),
            ("memory", 4, 800, 1),
            ("disk", 4, 4096, 1),
            ("peer", 4, 1050, 1),
            ("authority", 4, 1050, 1),
        ] {
            let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
            let node = crate::domain::NodeId::new();
            let (_, workload, instance) = setup_on(&mut store, true, Some(node))?;
            let now = crate::host::boot_time()?;
            let command = store
                .worker_command(node, None, false)?
                .ok_or("missing command")?;
            store.worker_command(
                node,
                Some(&crate::execution::command_receipt(&command)?),
                false,
            )?;
            store.worker_observation(
                node,
                &crate::execution::Observation {
                    management: Vec::new(),
                    collected: Vec::new(),
                    sequence: std::num::NonZeroU64::MIN,
                    command_sequence: command.sequence,
                    instance: command.instance.clone(),
                    completion: None,
                    ownership: Some(crate::domain::WorkerRecord {
                        instance: instance.id,
                        attempt: instance.attempt,
                        host_boot_id: "boot".into(),
                        supervisor: None,
                        observed: command.instance.observed.clone(),
                        cleanup: crate::domain::CleanupState::TerminationConfirmed,
                    }),
                },
            )?;
            let run = store.job_run("batch", workload.job.ok_or("missing run")?)?;
            let member = store.group_memberships()?.pop().ok_or("missing member")?;
            store.reconcile_job_groups(
                &[super::super::job_groups::Observation {
                    member,
                    run,
                    instance: Some(store.get(&instance.id.to_string())?),
                    terminated: true,
                }],
                &now,
            )?;
            assert_eq!(store.inspect_job_group("group")?.occupied, 0);
            let mut spec = instance.spec.clone();
            spec.name = "competing".into();
            let peer = store
                .create_on(RequestId::new(), spec, Some(node))?
                .instance;
            let retry = store.retry_job("batch", RequestId::new(), false, &now)?;
            let current = store.job_run("batch", retry.job.ok_or("missing retry")?)?;
            let mut run = current.clone();
            run.attempts = prior_attempts;
            store.observe_job(&current, &run)?;
            let member = store.group_memberships()?.pop().ok_or("missing member")?;
            store.reconcile_job_groups(
                &[super::super::job_groups::Observation {
                    member,
                    run: run.clone(),
                    instance: Some(store.get(&instance.id.to_string())?),
                    terminated: true,
                }],
                &now,
            )?;
            assert_eq!(store.inspect_job_group("group")?.occupied, 1);
            assert!(super::super::job_groups::dormant(
                &store.connection,
                &store.get(&instance.id.to_string())?
            )?);
            let mut candidates = capacity(node, cpu, memory)?;
            match axis {
                "disk" => {
                    candidates[0].report.capacity.storage_available_bytes =
                        (512 + 2 * u64::from(instance.spec.resources.writable_mib) - 1)
                            * 1024
                            * 1024
                }
                "peer" => {
                    candidates[0].report.peer_network = Some(cell_p2p::MemoryReservation {
                        version: cell_p2p::MEMORY_RESERVATION_VERSION,
                        memory_mib: 64,
                    })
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
                store.start_job(&run, instance.id, plan, &now, &candidates),
                Err(StoreError::Busy(_))
            ));
            assert_eq!(
                store.get(&instance.id.to_string())?.attempt,
                instance.attempt
            );
            assert_eq!(store.job_run("batch", run.id)?, run);
            store.observe(
                peer.id,
                peer.attempt,
                ObservedState::Stopped { outcome: None },
            )?;
            store.request(peer.id, RequestId::new(), OperationKind::Remove)?;
            store.observe(peer.id, peer.attempt, ObservedState::Removed)?;
            assert!(store.start_job(&run, instance.id, plan, &now, &candidates)?);
            assert_eq!(store.job_run("batch", run.id)?.attempts, prior_attempts);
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
        worker: Option<crate::domain::NodeId>,
    ) -> Result<(RequestId, Workload, Instance)> {
        let spec: Spec = serde_json::from_value(
            serde_json::json!({"name":"batch","kind":"job","image":"hello","egress":"none"}),
        )?;
        let request = RequestId::new();
        let workload = if grouped {
            store.create_job_group(
                RequestId::new(),
                crate::job_group::Spec {
                    name: "group".into(),
                    concurrency: 1.try_into()?,
                },
            )?;
            let workload = store.submit_group_job("group", request, spec)?;
            let member = store.group_memberships()?.pop().ok_or("missing member")?;
            let run = store.job_run("batch", workload.job.ok_or("missing run")?)?;
            store.reconcile_job_groups(
                &[super::super::job_groups::Observation {
                    member,
                    run,
                    instance: None,
                    terminated: true,
                }],
                &crate::host::boot_time()?,
            )?;
            workload
        } else {
            store.deploy_workload(request, spec)?
        };
        let revision = store.workload_revision(workload.revision)?;
        let run = revision.spec.run(revision.id);
        let resolved = serde_json::from_value(
            serde_json::json!({"name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
        )?;
        let instance = store
            .create_test_run_on(
                workload.replicas[0].run_request,
                crate::domain::NamedCreation {
                    run,
                    manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
                },
                resolved,
                worker,
            )?
            .instance;
        store.observe_replica(
            workload.id,
            workload.replicas[0].id,
            &WorkloadState::Pending,
            WorkloadState::Bound {
                instance: instance.id,
            },
        )?;
        let workload = store.workload(&workload.id.to_string())?;
        let run = store.job_run("batch", workload.job.ok_or("missing job")?)?;
        let mut finished = run.clone();
        finished.attempts = 1;
        finished.state = State::Finished {
            result: Outcome::Exited {
                attempt: instance.attempt,
                outcome: cell_protocol::ExitOutcome::Code(0),
            },
        };
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(0)),
            },
        )?;
        store.observe_job(&run, &finished)?;
        Ok((request, workload, instance))
    }

    #[test]
    fn grouped_lifecycle_replays_are_bounded_without_suppressing_a_new_retry_cancellation() -> Result
    {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let (_, _, instance) = setup_job(&mut store, true)?;
        assert!(
            store
                .request(instance.id, RequestId::new(), OperationKind::Stop)
                .is_err()
        );
        let now = crate::host::boot_time()?;
        let pending = store.retry_job("batch", RequestId::new(), false, &now)?;
        let pending_run = store.job_run("batch", pending.job.ok_or("missing pending run")?)?;
        let first = RequestId::new();
        let stopped = store.request(instance.id, first, OperationKind::Stop)?;
        assert_eq!(
            store.request(instance.id, first, OperationKind::Stop)?.id,
            stopped.id
        );
        assert!(
            store
                .request(instance.id, RequestId::new(), OperationKind::Stop)
                .is_err()
        );
        let mut finished = pending_run.clone();
        finished.state = State::Finished {
            result: Outcome::Cancelled {
                attempt: Some(instance.attempt),
            },
        };
        assert!(store.observe_job(&pending_run, &finished)?);
        let retried = store.retry_job("batch", RequestId::new(), false, &now)?;
        let run = store.job_run("batch", retried.job.ok_or("missing run")?)?;
        let later = RequestId::new();
        let cancelled = store.request(instance.id, later, OperationKind::Stop)?;
        assert_ne!(cancelled.id, stopped.id);
        assert!(
            store
                .request(instance.id, RequestId::new(), OperationKind::Stop)
                .is_err()
        );
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry plan".into());
        };
        assert!(!store.start_job(&run, instance.id, plan, &now, &[])?);
        let remove = RequestId::new();
        let removed = store.request(instance.id, remove, OperationKind::Remove)?;
        assert_eq!(
            store
                .request(instance.id, remove, OperationKind::Remove)?
                .id,
            removed.id
        );
        assert!(
            store
                .request(instance.id, RequestId::new(), OperationKind::Remove)
                .is_err()
        );
        assert_eq!(
            store.get(&instance.id.to_string())?.attempt,
            instance.attempt
        );
        Ok(())
    }

    #[test]
    fn group_cancellation_suppresses_an_already_accepted_retry_without_replacing_its_attempt()
    -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let (_, initial, instance) = setup_job(&mut store, true)?;
        let now = crate::host::boot_time()?;
        let selected = store.retry_job("batch", RequestId::new(), false, &now)?;
        let run = store.job_run("batch", selected.job.ok_or("missing run")?)?;
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry plan".into());
        };
        store.cancel_job_group("group", RequestId::new())?;
        assert!(!store.start_job(&run, instance.id, plan, &now, &[])?);
        assert_eq!(
            store.get(&instance.id.to_string())?.attempt,
            instance.attempt
        );
        assert_eq!(store.inspect_job_group("group")?.occupied, 1);
        assert_eq!(store.job_runs("batch")?.len(), 2);
        assert!(matches!(
            store
                .job_run("batch", initial.job.ok_or("missing initial run")?)?
                .state,
            State::Finished {
                result: Outcome::Exited {
                    outcome: cell_protocol::ExitOutcome::Code(0),
                    ..
                }
            }
        ));
        assert!(
            store
                .retry_job("batch", RequestId::new(), false, &now)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn admitted_group_retry_waits_for_node_resume_before_creating_a_new_attempt() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let node = crate::domain::NodeId::new();
        let (_, _, instance) = setup_on(&mut store, true, Some(node))?;
        let now = crate::host::boot_time()?;
        let workload = store.retry_job("batch", RequestId::new(), false, &now)?;
        let run = store.job_run("batch", workload.job.ok_or("missing run")?)?;
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry plan".into());
        };
        store.drain_node(
            node,
            crate::drain::DrainRequest {
                request_id: RequestId::new(),
                timeout_seconds: 60,
            },
            0,
        )?;
        assert!(matches!(
            store.start_job(&run, instance.id, plan, &now, &capacity(node, 1, 4096)?),
            Err(StoreError::Busy(_))
        ));
        assert_eq!(
            store.get(&instance.id.to_string())?.attempt,
            instance.attempt
        );
        assert_eq!(store.job_run("batch", run.id)?, run);
        assert_eq!(store.inspect_job_group("group")?.occupied, 1);
        store.resume_node(node, RequestId::new(), 1)?;
        assert!(store.start_job(&run, instance.id, plan, &now, &capacity(node, 1, 4096)?)?);
        assert_ne!(
            store.get(&instance.id.to_string())?.attempt,
            instance.attempt
        );
        Ok(())
    }

    #[test]
    fn grouped_retry_limit_rolls_back_new_run_and_preserves_original_receipts() -> Result {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let (deploy, initial, instance) = setup_job(&mut store, true)?;
        let now = crate::host::boot_time()?;
        let mut selected = initial;
        let mut last_request = deploy;
        for _ in 1..crate::job_group::MAX_RETAINED_RUNS {
            last_request = RequestId::new();
            selected = store.retry_job("batch", last_request, false, &now)?;
            let run = store.job_run("batch", selected.job.ok_or("missing run")?)?;
            let mut finished = run.clone();
            finished.state = State::Finished {
                result: Outcome::Exited {
                    attempt: instance.attempt,
                    outcome: cell_protocol::ExitOutcome::Code(0),
                },
            };
            assert!(store.observe_job(&run, &finished)?);
        }
        let rejected = RequestId::new();
        assert!(matches!(
            store.retry_job("batch", rejected, false, &now),
            Err(StoreError::Conflict(_))
        ));
        assert_eq!(store.workload("batch")?, selected);
        assert_eq!(
            store.job_runs("batch")?.len(),
            crate::job_group::MAX_RETAINED_RUNS
        );
        assert!(workloads::request(&store.connection, rejected)?.is_none());
        assert_eq!(
            store.retry_job("batch", last_request, false, &now)?,
            selected
        );
        assert_eq!(store.job_submission(last_request)?, selected.job);
        assert_eq!(
            store.job_submission(deploy)?,
            store.job_runs("batch")?.first().map(|run| run.id)
        );
        Ok(())
    }

    #[test]
    fn retry_is_atomic_and_original_deploy_receipt_keeps_its_run() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (deploy, workload, instance) = setup(&mut store)?;
        assert!(
            store
                .request(instance.id, RequestId::new(), OperationKind::Start)
                .is_err()
        );
        let request = RequestId::new();
        let now = BootTime {
            boot_id: "boot".into(),
            millis: 1000,
        };
        let retried = store.retry_job("batch", request, false, &now)?;
        assert_ne!(retried.job, workload.job);
        assert_eq!(store.job_submission(deploy)?, workload.job);
        assert_eq!(store.job_submission(request)?, retried.job);
        assert_eq!(store.retry_job("batch", request, false, &now)?, retried);
        let run = store.job_run("batch", retried.job.ok_or("missing retry")?)?;
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry plan".into());
        };
        assert!(store.start_job(&run, instance.id, plan, &now, &[])?);
        let started = store.get(&instance.id.to_string())?;
        assert_ne!(started.attempt, instance.attempt);
        assert!(!store.start_job(&run, instance.id, plan, &now, &[])?);
        assert_eq!(
            store.get(&instance.id.to_string())?.attempt,
            started.attempt
        );
        assert_eq!(store.job_run("batch", run.id)?.attempts, 0);
        assert_eq!(
            store.job_run("batch", run.id)?.state,
            State::Preparing {
                attempt: started.attempt
            }
        );
        Ok(())
    }

    #[test]
    fn an_old_manual_stop_allows_explicit_retry_but_a_later_stop_cancels_it() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, _, instance) = setup(&mut store)?;
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        let now = BootTime {
            boot_id: "boot".into(),
            millis: 1000,
        };
        let workload = store.retry_job("batch", RequestId::new(), false, &now)?;
        let run = store.job_run("batch", workload.job.ok_or("missing job")?)?;
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry".into());
        };
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        assert!(!store.start_job(&run, instance.id, plan, &now, &[])?);
        assert_eq!(
            store.get(&instance.id.to_string())?.attempt,
            instance.attempt
        );
        Ok(())
    }

    #[test]
    fn uncertainty_requires_acknowledgement_even_after_explicit_stop() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, workload, instance) = setup(&mut store)?;
        let run = store.job_run("batch", workload.job.ok_or("missing job")?)?;
        let mut unknown = run.clone();
        let now = BootTime {
            boot_id: "boot".into(),
            millis: 1000,
        };
        unknown.state = State::Unknown {
            attempt: instance.attempt,
            reason: "lost VM".into(),
            started: now.clone(),
        };
        store.observe_job(&run, &unknown)?;
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        assert!(
            store
                .retry_job("batch", RequestId::new(), false, &now)
                .is_err()
        );
        let next = store.retry_job("batch", RequestId::new(), true, &now)?;
        let next = store.job_run("batch", next.job.ok_or("missing retry")?)?;
        let State::Retrying { plan, .. } = &next.state else {
            return Err("missing retry".into());
        };
        assert!(matches!(plan.previous, ObservedState::Unknown { .. }));
        assert!(store.start_job(&next, instance.id, plan, &now, &[])?);
        assert_eq!(store.job_run("batch", unknown.id)?.state, unknown.state);
        Ok(())
    }

    #[test]
    fn removing_a_job_preserves_an_observed_result_but_cancels_a_pending_retry() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, workload, instance) = setup(&mut store)?;
        let id = workload.job.ok_or("missing job")?;
        let original = store.job_run("batch", id)?;
        let tx = store.connection.transaction()?;
        deleting(&tx, &workload)?;
        tx.commit()?;
        assert_eq!(store.job_run("batch", id)?, original);
        let now = BootTime {
            boot_id: "boot".into(),
            millis: 1000,
        };
        let retried = store.retry_job("batch", RequestId::new(), false, &now)?;
        let tx = store.connection.transaction()?;
        deleting(&tx, &retried)?;
        tx.commit()?;
        assert!(matches!(
            store
                .job_run("batch", retried.job.ok_or("missing retry")?)?
                .state,
            State::Stopping {
                timed_out: false,
                ..
            }
        ));
        let tx = store.connection.transaction()?;
        removed(&tx, &retried)?;
        tx.commit()?;
        assert!(
            matches!(store.job_run("batch", retried.job.ok_or("missing retry")?)?.state, State::Finished { result: Outcome::Cancelled { attempt: Some(attempt) } } if attempt == instance.attempt)
        );
        assert_eq!(store.job_run("batch", id)?, original);
        Ok(())
    }

    #[test]
    fn deletion_cannot_erase_a_newly_observed_unknown_outcome() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, _, instance) = setup(&mut store)?;
        let now = BootTime {
            boot_id: "boot".into(),
            millis: 1000,
        };
        let workload = store.retry_job("batch", RequestId::new(), false, &now)?;
        let id = workload.job.ok_or("missing job")?;
        let run = store.job_run("batch", id)?;
        let State::Retrying { plan, .. } = &run.state else {
            return Err("missing retry".into());
        };
        store.start_job(&run, instance.id, plan, &now, &[])?;
        let instance = store.get(&instance.id.to_string())?;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Unknown {
                reason: "VM result lost".into(),
            },
        )?;
        let tx = store.connection.transaction()?;
        deleting(&tx, &workload)?;
        tx.commit()?;
        let tx = store.connection.transaction()?;
        removed(&tx, &workload)?;
        tx.commit()?;
        assert!(matches!(
            store.job_run("batch", id)?.state,
            State::Unknown { .. }
        ));
        Ok(())
    }
}
