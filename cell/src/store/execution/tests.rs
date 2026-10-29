use super::*;
use crate::{
    domain::{
        ClusterId, DesiredState, InstanceSpec, OperationId, OperationKind, RequestId,
        ResourceLimits, StartupStage, WorkerRecord,
    },
    execution::Command,
    store::ControllerStore,
};

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

#[test]
fn test_workspace_startup_requirements_are_immutable_within_an_attempt() -> Result {
    let mut f = Fixture::new()?;
    f.journal.accept_execution(&f.delivery)?;
    let receipt = f.journal.execution_receipt()?;
    f.delivery.command.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.delivery
        .command
        .instance
        .startup_workspaces
        .push(cell_protocol::workspace::RequiredMount {
            attachment: crate::domain::WorkspaceAttachmentId::new().to_string(),
            target: "/workspaces/required".into(),
            access: cell_protocol::workspace::Access::ReadOnly,
        });
    assert!(f.journal.accept_execution(&f.delivery).is_err());
    assert_eq!(f.journal.execution_receipt()?, receipt);
    Ok(())
}

struct Fixture {
    root: tempfile::TempDir,
    journal: WorkerJournal,
    delivery: Delivery,
}

#[test]
fn retained_restricted_commands_keep_receipts_after_failure_diagnostics_upgrade() -> Result {
    for version in [5, 6] {
        let mut f = Fixture::new()?;
        f.delivery.command.protocol = version;
        if version == 6 {
            f.delivery.command.instance.observed = ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: Some(crate::domain::PendingReason::ResourceCapacity),
            };
        }
        f.delivery.command.instance.spec.egress =
            crate::egress::EgressPolicy::Restricted(crate::egress::access::Reference {
                id: uuid::Uuid::new_v4(),
                revision: NonZeroU64::MIN,
            });
        let expected = execution::command_receipt(&f.delivery.command)?;
        assert_eq!(f.journal.accept_execution(&f.delivery)?, expected);
        let path = f.root.path().join("worker/worker.db");
        drop(f.journal);
        Connection::open(&path)?.pragma_update(
            None,
            "user_version",
            if version == 5 { 29 } else { 30 },
        )?;
        f.journal = WorkerJournal::open(&path)?;
        assert_eq!(f.journal.accept_execution(&f.delivery)?, expected);
        f.delivery.command.protocol = execution::VERSION;
        f.delivery.command.sequence = next(f.delivery.command.sequence)?;
        f.delivery.command.instance.desired = DesiredState::Stopped;
        f.delivery.command.instance.operation = OperationId::new();
        f.journal.accept_execution(&f.delivery)?;
    }
    Ok(())
}

#[test]
fn pending_diagnostics_survive_worker_reopen_and_only_changes_advance_observation_order() -> Result
{
    use crate::domain::PendingReason;
    let mut f = Fixture::new()?;
    f.journal.accept_execution(&f.delivery)?;
    let instance = &f.delivery.command.instance;
    let memory = ObservedState::Pending {
        stage: StartupStage::Admission,
        reason: Some(PendingReason::MemoryCapacity),
    };
    f.journal
        .observe_execution(instance.id, instance.attempt, memory.clone())?;
    let first = f.journal.execution_observations()?.remove(0);
    f.journal
        .observe_execution(instance.id, instance.attempt, memory)?;
    assert_eq!(
        f.journal.execution_observations()?.remove(0).sequence,
        first.sequence
    );
    let disk = ObservedState::Pending {
        stage: StartupStage::Admission,
        reason: Some(PendingReason::DiskCapacity),
    };
    f.journal
        .observe_execution(instance.id, instance.attempt, disk.clone())?;
    let changed = f.journal.execution_observations()?.remove(0);
    assert!(changed.sequence > first.sequence);
    drop(f.journal);
    f.journal = WorkerJournal::open(&f.root.path().join("worker/worker.db"))?;
    let retained = f.journal.execution_observations()?.remove(0);
    assert_eq!(retained.sequence, changed.sequence);
    assert_eq!(retained.instance.observed, disk);
    let encoded = serde_json::to_vec(&retained)?;
    assert_eq!(
        serde_json::from_slice::<Observation>(&encoded)?
            .instance
            .observed,
        disk
    );
    Ok(())
}

#[test]
fn retained_v4_commands_keep_receipts_but_cannot_introduce_restricted_policy() -> Result {
    let mut f = Fixture::new()?;
    f.delivery.command.protocol = 4;
    let receipt = f.journal.accept_execution(&f.delivery)?;
    assert_eq!(f.journal.accept_execution(&f.delivery)?, receipt);
    let mut f = Fixture::new()?;
    f.delivery.command.protocol = 4;
    f.delivery.command.instance.spec.egress =
        crate::egress::EgressPolicy::Restricted(crate::egress::access::Reference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        });
    assert!(f.journal.accept_execution(&f.delivery).is_err());
    assert_eq!(f.journal.execution_receipt()?, None);
    f.delivery.command.protocol = execution::VERSION;
    let current = f.journal.accept_execution(&f.delivery)?;
    assert_eq!(f.journal.execution_receipt()?, Some(current));
    Ok(())
}

impl Fixture {
    fn new() -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        std::fs::create_dir(root.path().join("worker"))?;
        let mut source = ControllerStore::open(&root.path().join("source.db"))?;
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"accepted","image":"a".repeat(64),"argv":["/bin/true"],"env":{},
            "resources":ResourceLimits {vcpus:1,memory_mib:128,writable_mib:32}
        }))?;
        let instance = source.create(RequestId::new(), spec)?.instance;
        let attempts = source.attempts(&instance.id.to_string())?;
        let mut journal = WorkerJournal::open(&root.path().join("worker/worker.db"))?;
        let cluster = ClusterId::new();
        journal.join_cluster(cluster, &"b".repeat(64), crate::cluster::Role::Worker)?;
        let (agent, _) = journal.begin_agent()?;
        journal.accept_controller_epoch(NonZeroU64::MIN)?;
        let delivery = Delivery {
            cluster,
            node: journal.node_id()?,
            agent,
            controller_epoch: NonZeroU64::MIN,
            command: Command {
                management: Vec::new(),
                collect: Vec::new(),
                protocol: execution::VERSION,
                sequence: NonZeroU64::MIN,
                instance,
                attempts,
            },
        };
        Ok(Self {
            root,
            journal,
            delivery,
        })
    }
}

#[test]
fn retained_v1_delivery_keeps_its_receipt_and_allows_v2_stop_and_removal() -> Result {
    let mut f = Fixture::new()?;
    let node = f.delivery.node;
    let path = f.root.path().join("controller.db");
    let mut source = ControllerStore::open(&path)?;
    let instance = source
        .create_on(
            RequestId::new(),
            f.delivery.command.instance.spec.clone(),
            Some(node),
        )?
        .instance;
    let mut original = source
        .worker_command(node, None, false)?
        .ok_or("missing delivery")?;
    original.protocol = 1;
    source.connection.execute("UPDATE execution_channels SET record=json_set(record,'$.pending.protocol',1) WHERE node=?1",[node.to_string()])?;
    let original_bytes = serde_json::to_vec(&original)?;
    assert!(!String::from_utf8(original_bytes.clone())?.contains("job_group"));
    let receipt = execution::command_receipt(&original)?;
    source.request(instance.id, RequestId::new(), OperationKind::Stop)?;
    drop(source);
    let mut source = ControllerStore::open(&path)?;
    let pending = source
        .worker_command(node, None, false)?
        .ok_or("lost retained delivery")?;
    assert_eq!(serde_json::to_vec(&pending)?, original_bytes);
    f.delivery.command = pending;
    assert_eq!(f.journal.accept_execution(&f.delivery)?, receipt);
    f.journal = WorkerJournal::open(&f.root.path().join("worker/worker.db"))?;
    assert_eq!(f.journal.accept_execution(&f.delivery)?, receipt);
    let stop = source
        .worker_command(node, Some(&receipt), false)?
        .ok_or("missing stop")?;
    assert_eq!(stop.protocol, execution::VERSION);
    assert_eq!(stop.sequence.get(), original.sequence.get() + 1);
    assert_eq!(stop.instance.desired, DesiredState::Stopped);
    f.delivery.command = stop;
    let stopped = f.journal.accept_execution(&f.delivery)?;
    source.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    source.request(instance.id, RequestId::new(), OperationKind::Remove)?;
    f.delivery.command = source
        .worker_command(node, Some(&stopped), false)?
        .ok_or("missing removal")?;
    assert_eq!(f.delivery.command.instance.desired, DesiredState::Absent);
    f.journal.accept_execution(&f.delivery)?;
    Ok(())
}

#[test]
fn v1_delivery_cannot_introduce_group_ownership_or_unknown_versions() -> Result {
    for version in [0, 1, execution::VERSION + 1] {
        let mut f = Fixture::new()?;
        f.delivery.command.protocol = version;
        if version == 1 {
            f.delivery.command.instance.job_group = Some(crate::domain::JobGroupId::new());
        }
        assert!(f.journal.accept_execution(&f.delivery).is_err());
        assert!(f.journal.execution_receipt()?.is_none());
    }
    Ok(())
}

#[test]
fn secret_request_scope_tracks_accepted_spec_attempt_worker_and_stop_command() -> Result {
    let mut f = Fixture::new()?;
    f.journal.accept_execution(&f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    assert_eq!(
        f.journal.accepted_execution_command(&instance)?,
        f.delivery.command.sequence
    );
    for mismatch in 0..4 {
        let mut other = instance.clone();
        match mismatch {
            0 => other.attempt = AttemptId::new(),
            1 => other.worker = Some(crate::domain::NodeId::new()),
            2 => {
                other.spec.env.insert("OTHER".into(), "changed".into());
            }
            _ => other.id = InstanceId::new(),
        }
        assert!(f.journal.accepted_execution_command(&other).is_err());
    }
    let mut stopped = f.delivery.clone();
    stopped.command.sequence = next(stopped.command.sequence)?;
    stopped.command.instance.desired = DesiredState::Stopped;
    f.journal.accept_execution(&stopped)?;
    assert!(f.journal.accepted_execution_command(&instance).is_err());
    assert!(
        f.journal
            .accepted_execution_command(&stopped.command.instance)
            .is_err()
    );
    Ok(())
}

#[test]
fn command_replay_and_stale_observation_ack_preserve_newer_facts_without_controller_state() -> Result
{
    let mut f = Fixture::new()?;
    let receipt = f.journal.accept_execution(&f.delivery)?;
    let first = f.journal.execution_observations()?.remove(0);
    let id = first.instance.id;
    let attempt = first.instance.attempt;
    let running = ObservedState::Running {
        application_ready: false,
        readiness: None,
    };
    f.journal.observe_execution(id, attempt, running.clone())?;
    assert_eq!(f.journal.accept_execution(&f.delivery)?, receipt);
    assert_eq!(f.journal.execution_instance(id)?.observed, running);
    assert!(
        !f.journal
            .acknowledge_execution(id, attempt, first.sequence)?
    );
    let current = f.journal.execution_observations()?.remove(0);
    assert_eq!(current.sequence, next(first.sequence)?);
    assert!(
        f.journal
            .acknowledge_execution(id, attempt, current.sequence)?
    );
    assert!(
        !f.journal
            .acknowledge_execution(id, attempt, current.sequence)?
    );
    assert!(f.journal.execution_observations()?.is_empty());
    f.journal.observe_execution(
        id,
        attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        },
    )?;
    f.journal.observe_execution(id, attempt, running)?;
    assert_eq!(
        f.journal.execution_observations()?.remove(0).sequence,
        next(current.sequence)?
    );
    let state = f.journal.execution_instance(id)?;
    assert!(matches!(
        state.observed,
        ObservedState::Stopped { outcome: Some(_) }
    ));
    assert_eq!(
        state.desired,
        DesiredState::Running,
        "observations cannot invent controller intent"
    );
    drop(f.journal);
    let mut journal = WorkerJournal::open(&f.root.path().join("worker/worker.db"))?;
    assert_eq!(journal.accept_execution(&f.delivery)?, receipt);
    assert_eq!(journal.execution_instance(id)?.observed, state.observed);
    assert!(!f.root.path().join("worker/controller.db").exists());
    Ok(())
}

#[test]
fn command_identity_fences_wrong_sessions_gaps_and_conflicting_retries() -> Result {
    let mut f = Fixture::new()?;
    let receipt = f.journal.accept_execution(&f.delivery)?;
    let mut changed = f.delivery.clone();
    changed.command.instance.desired = DesiredState::Stopped;
    assert!(f.journal.accept_execution(&changed).is_err());
    changed.command.sequence = NonZeroU64::new(3).ok_or("zero")?;
    assert!(f.journal.accept_execution(&changed).is_err());
    changed = f.delivery.clone();
    changed.cluster = ClusterId::new();
    assert!(f.journal.accept_execution(&changed).is_err());
    changed = f.delivery.clone();
    changed.node = crate::domain::NodeId::new();
    assert!(f.journal.accept_execution(&changed).is_err());
    let (agent, _) = f.journal.begin_agent()?;
    assert!(f.journal.accept_execution(&f.delivery).is_err());
    let mut reconnected = f.delivery.clone();
    reconnected.agent = agent;
    assert_eq!(f.journal.accept_execution(&reconnected)?, receipt);
    let epoch = NonZeroU64::new(2).ok_or("zero")?;
    f.journal.accept_controller_epoch(epoch)?;
    assert!(f.journal.accept_execution(&reconnected).is_err());
    reconnected.controller_epoch = epoch;
    assert_eq!(f.journal.accept_execution(&reconnected)?, receipt);
    assert_eq!(f.journal.execution_observations()?.len(), 1);
    Ok(())
}

#[test]
fn a_new_attempt_requires_termination_proof_and_cannot_resurrect_an_older_attempt() -> Result {
    let mut f = Fixture::new()?;
    f.journal.accept_execution(&f.delivery)?;
    let original = f.delivery.command.instance.clone();
    let mut start = f.delivery.clone();
    start.command.sequence = next(start.command.sequence)?;
    start.command.instance.attempt = AttemptId::new();
    start.command.instance.previous_attempt = Some(original.attempt);
    start.command.instance.operation = OperationId::new();
    start.command.attempts.push(Attempt {
        id: start.command.instance.attempt,
        instance: original.id,
        observed: ObservedState::Pending {
            stage: StartupStage::Admission,
            reason: None,
        },
    });
    assert!(f.journal.accept_execution(&start).is_err());
    f.journal.observe_execution(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(f.journal.accept_execution(&start).is_err());
    f.journal.save(&WorkerRecord {
        instance: original.id,
        attempt: original.attempt,
        host_boot_id: "boot".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    })?;
    f.journal.accept_execution(&start)?;
    let saved = f.journal.execution_observations()?.remove(0);
    f.journal
        .observe_execution(original.id, original.attempt, ObservedState::Removed)?;
    assert_eq!(
        f.journal.execution_observations()?.remove(0).sequence,
        saved.sequence
    );
    let mut old = start.clone();
    old.command.sequence = next(old.command.sequence)?;
    old.command.instance.attempt = original.attempt;
    old.command.instance.previous_attempt = Some(start.command.instance.attempt);
    assert!(f.journal.accept_execution(&old).is_err());
    let mut missing_history = start.clone();
    missing_history.command.sequence = next(missing_history.command.sequence)?;
    missing_history
        .command
        .attempts
        .retain(|a| a.id != original.attempt);
    assert!(f.journal.accept_execution(&missing_history).is_err());
    f.journal.check_execution_history()?;
    Ok(())
}

#[test]
fn automatic_completion_waits_for_controller_removal_and_retains_bounded_logs() -> Result {
    let mut f = Fixture::new()?;
    f.delivery.command.instance.spec.auto_remove = true;
    f.journal.accept_execution(&f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    f.journal.observe_execution(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        },
    )?;
    let application = RetainedLog {
        start: 7,
        end: 11,
        bytes: b"done".to_vec(),
    };
    f.journal.complete_execution(
        instance.id,
        instance.attempt,
        &application,
        &RetainedLog::default(),
    )?;
    let completion = f.journal.execution_observations()?.remove(0);
    f.journal.complete_execution(
        instance.id,
        instance.attempt,
        &application,
        &RetainedLog::default(),
    )?;
    assert_eq!(
        f.journal.execution_observations()?.remove(0).sequence,
        completion.sequence
    );
    assert_eq!(
        f.journal.execution_instance(instance.id)?.desired,
        DesiredState::Running
    );
    assert_eq!(
        completion.completion.ok_or("missing logs")?.application,
        application
    );
    f.journal
        .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
    assert_ne!(
        f.journal.execution_instance(instance.id)?.observed,
        ObservedState::Removed
    );
    let mut remove = f.delivery.clone();
    remove.command.sequence = next(remove.command.sequence)?;
    remove.command.instance.desired = DesiredState::Absent;
    f.journal.accept_execution(&remove)?;
    f.journal
        .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
    let removed = f.journal.execution_observations()?.remove(0);
    assert!(removed.completion.is_some());
    f.journal
        .acknowledge_execution(instance.id, instance.attempt, removed.sequence)?;
    assert!(f.journal.execution_observations()?.is_empty());
    Ok(())
}

#[test]
fn damaged_modern_execution_projection_is_refused_before_initialization() -> Result {
    for mutation in [
        "DROP TABLE execution_head",
        "DELETE FROM execution_head",
        "DROP TABLE execution_intents",
        "DROP TABLE execution_attempts",
        "DROP TABLE execution_outbox",
    ] {
        let f = Fixture::new()?;
        let path = f.root.path().join("worker/worker.db");
        f.journal.connection.execute_batch(mutation)?;
        drop(f.journal);
        let before = std::fs::read(&path)?;
        assert!(super::super::check_controller_binding(&f.root.path().join("worker")).is_err());
        assert_eq!(before, std::fs::read(&path)?);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(!f.root.path().join("worker/controller.db").exists());
    }
    Ok(())
}

#[test]
fn unrecognized_live_or_terminated_attempts_remain_fenced_until_owned_resources_are_removed()
-> Result {
    let mut f = Fixture::new()?;
    let mut record = WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: "boot".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::Pending,
    };
    f.journal.save(&record)?;
    assert!(f.journal.check_execution_history().is_err());
    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.save(&record)?;
    assert!(f.journal.check_execution_history().is_err());
    record.cleanup = CleanupState::ResourcesRemoved;
    f.journal.save(&record)?;
    f.journal.check_execution_history()?;
    Ok(())
}

#[test]
fn termination_proof_updates_the_outbox_even_when_application_state_is_unchanged() -> Result {
    let mut f = Fixture::new()?;
    f.journal.accept_execution(&f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    let mut record = WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: "boot".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::Pending,
    };
    f.journal
        .observe_execution(instance.id, instance.attempt, record.observed.clone())?;
    f.journal.save(&record)?;
    let before = f.journal.execution_observations()?.remove(0);
    assert_eq!(
        before.ownership.ok_or("missing owner")?.cleanup,
        CleanupState::Pending
    );
    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.save(&record)?;
    let after = f.journal.execution_observations()?.remove(0);
    assert!(after.sequence > before.sequence);
    assert_eq!(
        after.ownership.ok_or("missing proof")?.cleanup,
        CleanupState::TerminationConfirmed
    );
    assert!(
        !f.journal
            .acknowledge_execution(instance.id, instance.attempt, before.sequence)?
    );
    f.journal.save(&record)?;
    assert_eq!(
        f.journal.execution_observations()?.remove(0).sequence,
        after.sequence
    );
    Ok(())
}

#[test]
fn removed_execution_ownership_cannot_be_reused_by_a_new_command() -> Result {
    let mut f = Fixture::new()?;
    f.journal.save(&WorkerRecord {
        instance: InstanceId::new(),
        attempt: f.delivery.command.instance.attempt,
        host_boot_id: "previous-boot".into(),
        supervisor: None,
        observed: ObservedState::Removed,
        cleanup: CleanupState::ResourcesRemoved,
    })?;
    f.journal.check_execution_history()?;
    assert!(
        f.journal.accept_execution(&f.delivery).is_err(),
        "an old execution identity must never be reassigned"
    );
    assert!(f.journal.execution_receipt()?.is_none());
    Ok(())
}
