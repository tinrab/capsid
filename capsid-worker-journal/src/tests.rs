use std::{
    fs::{self, File},
    num::NonZeroU64,
    path::Path,
};

use capsid_authority::{Authority, ReplicatedConnection, log_path};
use capsid_core::{Category, testing::Result};
use capsid_database::{AuthorityEpoch, StoreError};
use capsid_host::StateRoot;
use capsid_model::{
    Attempt, AttemptId, ClusterId, DesiredState, InstanceId, NodeId, ObservedState, OperationId,
    PendingReason, StartupStage, WorkspaceAttachmentId,
    cluster::Role,
    execution::Observation,
    logs::RetainedLog,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::ContentDigest;

use crate::{
    WorkerJournal,
    agent::{self, AgentState},
    authority, check_controller_binding,
    execution::remapped,
    node::check_worker_cluster,
    testing::{Fixture, enrolled_journal},
};

fn next(sequence: NonZeroU64) -> Result<NonZeroU64> {
    Ok(sequence.checked_add(1).ok_or("sequence exhausted")?)
}

fn epoch() -> AuthorityEpoch {
    AuthorityEpoch::generate()
}

// Opens the controller authority at `path` and returns its epoch.
fn controller_epoch(path: &Path) -> Result<AuthorityEpoch> {
    let authority = Authority::isolated(path)?;
    Ok(ReplicatedConnection::open_controller(&authority)?
        .epoch()
        .clone())
}

#[test]
fn test_generation_and_controller_fence_survive_reopen() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).worker_db();
    let mut journal = WorkerJournal::open(&path)?;
    journal.join_cluster(ClusterId::new(), &ContentDigest::of(b"a"), Role::Worker)?;
    let first = journal.begin_agent()?;
    assert_eq!((first.tag.generation.get(), first.controller_epoch), (1, 0));
    journal.accept_controller_epoch(NonZeroU64::new(4).ok_or("zero")?)?;
    assert!(
        journal
            .accept_controller_epoch(NonZeroU64::new(3).ok_or("zero")?)
            .is_err()
    );
    drop(journal);
    let mut journal = WorkerJournal::open(&path)?;
    let second = journal.begin_agent()?;
    assert_eq!(
        (second.tag.generation.get(), second.controller_epoch),
        (2, 4)
    );
    assert_ne!(second.tag.id, first.tag.id);
    Ok(())
}

#[test]
fn test_enrolled_proxy_role_cannot_change_or_start_a_worker_agent() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).worker_db();
    let cluster = ClusterId::new();
    let ca = ContentDigest::of(b"b");
    let mut journal = WorkerJournal::open(&path)?;
    journal.join_cluster(cluster, &ca, Role::Proxy)?;
    let node = journal.node_id()?;
    assert!(journal.begin_agent().is_err());
    assert_eq!(
        agent::find_state(&journal.connection)?,
        AgentState {
            agent: None,
            controller_epoch: 0,
        }
    );
    assert!(journal.join_cluster(cluster, &ca, Role::Worker).is_err());
    drop(journal);
    let mut journal = WorkerJournal::open(&path)?;
    journal.join_cluster(cluster, &ca, Role::Proxy)?;
    assert!(journal.begin_agent().is_err());
    check_worker_cluster(
        &StateRoot::new(root.path()),
        node,
        cluster,
        &ca,
        Role::Proxy,
    )?;
    assert!(
        check_worker_cluster(
            &StateRoot::new(root.path()),
            node,
            cluster,
            &ca,
            Role::Worker
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn test_worker_binding_is_repeatable_and_cannot_switch_controller_epochs() -> Result {
    let root = tempfile::tempdir()?;
    let first = epoch();
    let mut worker = WorkerJournal::open(&StateRoot::new(root.path()).worker_db())?;
    worker.bind_authority(&first)?;
    worker.bind_authority(&first)?;
    assert!(matches!(
        worker.bind_authority(&epoch()),
        Err(StoreError::Authority(_))
    ));
    assert_eq!(authority(&worker.connection)?, Some(first));
    Ok(())
}

#[test]
fn test_workspace_startup_requirements_are_immutable_within_an_attempt() -> Result {
    let mut f = Fixture::create()?;
    f.journal.accept_execution(&f.delivery)?;
    let receipt = f.journal.get_execution_receipt()?;
    f.delivery.command.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.delivery.command.instance.startup_workspaces.push(
        capsid_protocol::workspace::RequiredMount {
            attachment: WorkspaceAttachmentId::new(),
            target: "/workspaces/required".into(),
            access: capsid_protocol::workspace::Access::ReadOnly,
        },
    );
    assert!(f.journal.accept_execution(&f.delivery).is_err());
    assert_eq!(f.journal.get_execution_receipt()?, receipt);
    Ok(())
}

#[test]
fn test_an_execution_command_cannot_move_an_instance_to_another_project() -> Result {
    let mut f = Fixture::create()?;
    f.journal.accept_execution(&f.delivery)?;
    let receipt = f.journal.get_execution_receipt()?;
    f.delivery.command.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.delivery.command.instance.project = capsid_model::ProjectId::new();
    assert!(matches!(
        f.journal.accept_execution(&f.delivery),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(f.journal.get_execution_receipt()?, receipt);
    Ok(())
}

#[test]
fn test_pending_diagnostics_survive_worker_reopen_and_only_changes_advance_observation_order()
-> Result {
    let mut f = Fixture::create()?;
    f.journal.accept_execution(&f.delivery)?;
    let instance = &f.delivery.command.instance;
    let memory = ObservedState::Pending {
        stage: StartupStage::Admission,
        reason: Some(PendingReason::MemoryCapacity),
    };
    f.journal
        .observe_execution(instance.id, instance.attempt, memory.clone())?;
    let first = f.journal.list_execution_observations()?.remove(0);
    f.journal
        .observe_execution(instance.id, instance.attempt, memory)?;
    assert_eq!(
        f.journal.list_execution_observations()?.remove(0).sequence,
        first.sequence
    );
    let disk = ObservedState::Pending {
        stage: StartupStage::Admission,
        reason: Some(PendingReason::DiskCapacity),
    };
    f.journal
        .observe_execution(instance.id, instance.attempt, disk.clone())?;
    let changed = f.journal.list_execution_observations()?.remove(0);
    assert!(changed.sequence > first.sequence);
    let path = f.path();
    drop(f.journal);
    f.journal = WorkerJournal::open(&path)?;
    let retained = f.journal.list_execution_observations()?.remove(0);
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
fn test_deliveries_with_another_protocol_version_are_refused() -> Result {
    for version in [0, versions::CLUSTER_PROTOCOL + 1] {
        let mut f = Fixture::create()?;
        f.delivery.command.protocol = version;
        assert!(f.journal.accept_execution(&f.delivery).is_err());
        assert!(f.journal.get_execution_receipt()?.is_none());
    }
    Ok(())
}

#[test]
fn test_secret_request_scope_tracks_accepted_spec_attempt_worker_and_stop_command() -> Result {
    let mut f = Fixture::create()?;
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
            1 => other.worker = Some(NodeId::new()),
            2 => {
                other
                    .spec
                    .environment
                    .insert("OTHER".into(), "changed".into());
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
fn test_command_replay_and_stale_observation_ack_preserve_newer_facts_without_controller_state()
-> Result {
    let mut f = Fixture::create()?;
    let receipt = f.journal.accept_execution(&f.delivery)?;
    let first = f.journal.list_execution_observations()?.remove(0);
    let id = first.instance.id;
    let attempt = first.instance.attempt;
    let running = ObservedState::Running {
        application_ready: false,
        readiness: None,
        sidecars: Vec::new(),
    };
    f.journal.observe_execution(id, attempt, running.clone())?;
    assert_eq!(f.journal.accept_execution(&f.delivery)?, receipt);
    assert_eq!(f.journal.find_execution_instance(id)?.observed, running);
    assert!(
        !f.journal
            .acknowledge_execution(id, attempt, first.sequence)?
    );
    let current = f.journal.list_execution_observations()?.remove(0);
    assert_eq!(current.sequence, next(first.sequence)?);
    assert!(
        f.journal
            .acknowledge_execution(id, attempt, current.sequence)?
    );
    assert!(
        !f.journal
            .acknowledge_execution(id, attempt, current.sequence)?
    );
    assert!(f.journal.list_execution_observations()?.is_empty());
    f.journal.observe_execution(
        id,
        attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
    )?;
    f.journal.observe_execution(id, attempt, running)?;
    assert_eq!(
        f.journal.list_execution_observations()?.remove(0).sequence,
        next(current.sequence)?
    );
    let state = f.journal.find_execution_instance(id)?;
    assert!(matches!(
        state.observed,
        ObservedState::Stopped { outcome: Some(_) }
    ));
    assert_eq!(
        state.desired,
        DesiredState::Running,
        "observations cannot invent controller intent"
    );
    let path = f.path();
    drop(f.journal);
    let mut journal = WorkerJournal::open(&path)?;
    assert_eq!(journal.accept_execution(&f.delivery)?, receipt);
    assert_eq!(
        journal.find_execution_instance(id)?.observed,
        state.observed
    );
    assert!(!f.root.path().join("worker/controller.db").exists());
    Ok(())
}

#[test]
fn test_command_identity_fences_wrong_sessions_gaps_and_conflicting_retries() -> Result {
    let mut f = Fixture::create()?;
    let receipt = f.journal.accept_execution(&f.delivery)?;
    let mut changed = f.delivery.clone();
    changed.command.instance.desired = DesiredState::Stopped;
    assert!(f.journal.accept_execution(&changed).is_err());
    changed.command.sequence = NonZeroU64::new(3).ok_or("zero")?;
    assert!(f.journal.accept_execution(&changed).is_err());
    changed = f.delivery.clone();
    changed.session.cluster = ClusterId::new();
    assert!(f.journal.accept_execution(&changed).is_err());
    changed = f.delivery.clone();
    changed.session.node = NodeId::new();
    assert!(f.journal.accept_execution(&changed).is_err());
    let agent = f.journal.begin_agent()?.tag;
    assert!(f.journal.accept_execution(&f.delivery).is_err());
    let mut reconnected = f.delivery.clone();
    reconnected.session.agent = agent;
    assert_eq!(f.journal.accept_execution(&reconnected)?, receipt);
    let epoch = NonZeroU64::new(2).ok_or("zero")?;
    f.journal.accept_controller_epoch(epoch)?;
    assert!(f.journal.accept_execution(&reconnected).is_err());
    reconnected.session.controller_epoch = epoch;
    assert_eq!(f.journal.accept_execution(&reconnected)?, receipt);
    assert_eq!(f.journal.list_execution_observations()?.len(), 1);
    Ok(())
}

#[test]
fn test_a_new_attempt_requires_termination_proof_and_cannot_resurrect_an_older_attempt() -> Result {
    let mut f = Fixture::create()?;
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
    f.journal.put(&WorkerRecord {
        instance: original.id,
        attempt: original.attempt,
        host_boot_id: "boot".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    })?;
    f.journal.accept_execution(&start)?;
    let saved = f.journal.list_execution_observations()?.remove(0);
    f.journal
        .observe_execution(original.id, original.attempt, ObservedState::Removed)?;
    assert_eq!(
        f.journal.list_execution_observations()?.remove(0).sequence,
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
fn test_an_unknown_outcome_restarts_once_termination_is_confirmed() -> Result {
    let mut f = Fixture::create()?;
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
    // A killed VM: its result is unknown, but it ended.
    let killed = ObservedState::Unknown {
        reason: "VMM exited without a confirmed application result".into(),
    };
    f.journal
        .observe_execution(original.id, original.attempt, killed.clone())?;
    assert!(f.journal.accept_execution(&start).is_err());
    f.journal.put(&WorkerRecord {
        instance: original.id,
        attempt: original.attempt,
        host_boot_id: "boot".into(),
        supervisor: None,
        observed: killed,
        cleanup: CleanupState::TerminationConfirmed,
    })?;
    f.journal.accept_execution(&start)?;
    Ok(())
}

#[test]
fn test_automatic_completion_waits_for_controller_removal_and_retains_bounded_logs() -> Result {
    let mut f = Fixture::create()?;
    f.delivery.command.instance.spec.auto_remove = true;
    f.journal.accept_execution(&f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    f.journal.observe_execution(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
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
    let completion = f.journal.list_execution_observations()?.remove(0);
    f.journal.complete_execution(
        instance.id,
        instance.attempt,
        &application,
        &RetainedLog::default(),
    )?;
    assert_eq!(
        f.journal.list_execution_observations()?.remove(0).sequence,
        completion.sequence
    );
    assert_eq!(
        f.journal.find_execution_instance(instance.id)?.desired,
        DesiredState::Running
    );
    assert_eq!(
        completion.completion.ok_or("missing logs")?.application,
        application
    );
    f.journal
        .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
    assert_ne!(
        f.journal.find_execution_instance(instance.id)?.observed,
        ObservedState::Removed
    );
    let mut remove = f.delivery.clone();
    remove.command.sequence = next(remove.command.sequence)?;
    remove.command.instance.desired = DesiredState::Absent;
    f.journal.accept_execution(&remove)?;
    f.journal
        .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
    let removed = f.journal.list_execution_observations()?.remove(0);
    assert!(removed.completion.is_some());
    f.journal
        .acknowledge_execution(instance.id, instance.attempt, removed.sequence)?;
    assert!(f.journal.list_execution_observations()?.is_empty());
    Ok(())
}

#[test]
fn test_unrecognized_live_or_terminated_attempts_remain_fenced_until_owned_resources_are_removed()
-> Result {
    let mut f = Fixture::create()?;
    let mut record = WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: "boot".into(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::Pending,
    };
    f.journal.put(&record)?;
    assert!(f.journal.check_execution_history().is_err());
    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.put(&record)?;
    assert!(f.journal.check_execution_history().is_err());
    record.cleanup = CleanupState::ResourcesRemoved;
    f.journal.put(&record)?;
    f.journal.check_execution_history()?;
    Ok(())
}

#[test]
fn test_termination_proof_updates_the_outbox_even_when_application_state_is_unchanged() -> Result {
    let mut f = Fixture::create()?;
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
    f.journal.put(&record)?;
    let before = f.journal.list_execution_observations()?.remove(0);
    assert_eq!(
        before.ownership.ok_or("missing owner")?.cleanup,
        CleanupState::Pending
    );
    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.put(&record)?;
    let after = f.journal.list_execution_observations()?.remove(0);
    assert!(after.sequence > before.sequence);
    assert_eq!(
        after.ownership.ok_or("missing proof")?.cleanup,
        CleanupState::TerminationConfirmed
    );
    assert!(
        !f.journal
            .acknowledge_execution(instance.id, instance.attempt, before.sequence)?
    );
    f.journal.put(&record)?;
    assert_eq!(
        f.journal.list_execution_observations()?.remove(0).sequence,
        after.sequence
    );
    Ok(())
}

#[test]
fn test_removed_execution_ownership_cannot_be_reused_by_a_new_command() -> Result {
    let mut f = Fixture::create()?;
    f.journal.put(&WorkerRecord {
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
    assert!(f.journal.get_execution_receipt()?.is_none());
    Ok(())
}

#[test]
fn test_a_stopped_instance_takes_a_restored_volume_but_a_running_one_does_not() -> Result {
    let f = Fixture::create()?;
    let mut old = f.delivery.command.instance.clone();
    old.spec.mounts = vec![capsid_model::VolumeMount {
        volume: capsid_model::VolumeId::new(),
        target: "/data".into(),
        read_only: false,
    }];
    let mut incoming = old.clone();
    incoming.spec.mounts[0].volume = capsid_model::VolumeId::new();
    old.desired = DesiredState::Running;
    assert!(!remapped(&old, &incoming));
    old.desired = DesiredState::Stopped;
    assert!(remapped(&old, &incoming));
    incoming.spec.mounts[0].target = "/other".into();
    assert!(!remapped(&old, &incoming));
    Ok(())
}

#[test]
fn test_another_roots_history_is_rejected_before_controller_open() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut worker = WorkerJournal::open(&StateRoot::new(root.path()).worker_db())?;
    worker.bind_authority(&controller_epoch(&path)?)?;
    drop(worker);
    let other = root.path().join("other.db");
    controller_epoch(&other)?;
    fs::copy(log_path(&other), log_path(&path))?;
    assert!(matches!(
        check_controller_binding(&StateRoot::new(root.path())),
        Err(StoreError::Authority(_))
    ));
    Ok(())
}

#[test]
fn test_an_empty_staged_worker_database_is_not_modified_by_binding_preflight() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).worker_db();
    File::create(&path)?;
    check_controller_binding(&StateRoot::new(root.path()))?;
    assert_eq!(fs::metadata(path)?.len(), 0);
    assert!(!StateRoot::new(root.path()).controller_db().exists());
    Ok(())
}

#[test]
fn test_missing_worker_binding_is_not_treated_as_a_fresh_initialization() -> Result {
    for mutation in [
        "DELETE FROM controller_authority",
        "DROP TABLE controller_authority",
    ] {
        let root = tempfile::tempdir()?;
        let mut worker = WorkerJournal::open(&StateRoot::new(root.path()).worker_db())?;
        worker.bind_authority(&controller_epoch(
            &StateRoot::new(root.path()).controller_db(),
        )?)?;
        worker.connection.execute_batch(mutation)?;
        drop(worker);
        assert!(matches!(
            check_controller_binding(&StateRoot::new(root.path())),
            Err(StoreError::Authority(_))
        ));
    }
    Ok(())
}

#[test]
fn test_damaged_modern_agent_history_is_not_reinitialized() -> Result {
    for damage in [
        "DROP TABLE agent_state",
        "DELETE FROM agent_state",
        "UPDATE agent_state SET generation = 1, agent = 'invalid'",
    ] {
        let root = tempfile::tempdir()?;
        let path = StateRoot::new(root.path()).worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(
            check_controller_binding(&StateRoot::new(root.path())).is_err(),
            "{damage}"
        );
        assert!(!StateRoot::new(root.path()).controller_db().exists());
        assert_eq!(fs::read(&path)?, before);
        assert!(WorkerJournal::open(&path).is_err(), "{damage}");
    }
    Ok(())
}

#[test]
fn test_damaged_modern_execution_projection_is_refused_before_initialization() -> Result {
    for mutation in [
        "DROP TABLE execution_head",
        "DELETE FROM execution_head",
        "DROP TABLE execution_intents",
        "DROP TABLE execution_attempts",
        "DROP TABLE execution_outbox",
    ] {
        let root = tempfile::tempdir()?;
        let path = StateRoot::new(root.path()).worker_db();
        let (journal, _) = enrolled_journal(&path)?;
        journal.connection.execute_batch(mutation)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(check_controller_binding(&StateRoot::new(root.path())).is_err());
        assert_eq!(before, fs::read(&path)?);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(!StateRoot::new(root.path()).controller_db().exists());
    }
    Ok(())
}

#[test]
fn test_worker_identity_survives_reopen_and_controller_rebuild() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).worker_db();
    let controller = StateRoot::new(root.path()).controller_db();
    let expected_epoch = controller_epoch(&controller)?;
    let mut journal = WorkerJournal::open(&path)?;
    let id = journal.node_id()?;
    journal.bind_authority(&expected_epoch)?;
    drop(journal);
    fs::remove_file(&controller)?;
    assert_eq!(controller_epoch(&controller)?, expected_epoch);
    assert_eq!(WorkerJournal::open(&path)?.node_id()?, id);
    assert_ne!(
        WorkerJournal::open(&root.path().join("other.db"))?.node_id()?,
        id
    );
    Ok(())
}

#[test]
fn test_modern_missing_or_malformed_identity_is_not_regenerated() -> Result {
    for damage in [
        "DROP TABLE node_identity",
        "DELETE FROM node_identity",
        "UPDATE node_identity SET node = 'not-a-node-id'",
    ] {
        let root = tempfile::tempdir()?;
        let path = StateRoot::new(root.path()).worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(
            check_controller_binding(&StateRoot::new(root.path())).is_err(),
            "{damage}"
        );
        assert!(!StateRoot::new(root.path()).controller_db().exists());
        assert_eq!(fs::read(&path)?, before);
        assert!(WorkerJournal::open(&path).is_err(), "{damage}");
    }
    Ok(())
}

#[test]
fn test_modern_role_damage_is_rejected_before_migration_can_recreate_it() -> Result {
    for damage in ["DELETE FROM node_role", "DROP TABLE node_role"] {
        let root = tempfile::tempdir()?;
        let path = StateRoot::new(root.path()).worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(check_controller_binding(&StateRoot::new(root.path())).is_err());
    }
    Ok(())
}
