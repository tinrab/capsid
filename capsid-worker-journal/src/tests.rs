use std::{
    collections::BTreeSet,
    fs::{self, File},
    num::NonZeroU64,
};

use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Attempt, AttemptId, CheckpointId, ClusterId, DesiredState, InstanceId, Name, NodeId,
    ObservedState, OperationId, PendingReason, ProjectId, RequestId, StartupStage, VolumeId,
    VolumeMount, WorkspaceAttachmentId,
    cluster::{ERA_BITS, Role, WorkerSession},
    execution::Observation,
    logs::RetainedLog,
    time::{BootId, UnixMillis},
    versions,
    volume::{self, Source, Volume, remote::Snapshot},
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::{ContentDigest, workspace};

use crate::{
    WorkerJournal,
    agent::{self, AgentState},
    check_journal,
    execution::remapped,
    fixture::Fixture,
    node::check_worker_cluster,
    testing::{accept_execution, enrolled_journal},
};

fn next(sequence: NonZeroU64) -> Result<NonZeroU64> {
    Ok(sequence.checked_add(1).ok_or("sequence exhausted")?)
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
    let state = StateRoot::new(root.path());
    let path = state.worker_db();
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
    check_worker_cluster(&state, node, cluster, &ca, Role::Proxy)?;
    assert!(check_worker_cluster(&state, node, cluster, &ca, Role::Worker).is_err());
    Ok(())
}

#[test]
fn test_workspace_startup_requirements_are_immutable_within_an_attempt() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
    let receipt = f.journal.get_execution_receipt()?;
    f.delivery.command.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.delivery
        .command
        .instance
        .startup_workspaces
        .push(workspace::RequiredMount {
            attachment: WorkspaceAttachmentId::new(),
            target: "/workspaces/required".into(),
            access: workspace::Access::ReadOnly,
        });
    assert!(accept_execution(&mut f.journal, &f.delivery).is_err());
    assert_eq!(f.journal.get_execution_receipt()?, receipt);
    Ok(())
}

#[test]
fn test_an_execution_command_cannot_move_an_instance_to_another_project() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
    let receipt = f.journal.get_execution_receipt()?;
    f.delivery.command.sequence = NonZeroU64::new(2).ok_or("sequence")?;
    f.delivery.command.instance.project = ProjectId::new();
    assert!(matches!(
        accept_execution(&mut f.journal, &f.delivery),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(f.journal.get_execution_receipt()?, receipt);
    Ok(())
}

#[test]
fn test_pending_diagnostics_survive_worker_reopen_and_only_changes_advance_observation_order()
-> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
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
        assert!(accept_execution(&mut f.journal, &f.delivery).is_err());
        assert!(f.journal.get_execution_receipt()?.is_none());
    }
    Ok(())
}

#[test]
fn test_secret_request_scope_tracks_accepted_spec_attempt_worker_and_stop_command() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    assert_eq!(
        f.journal.accepted_execution_command(&instance)?,
        f.delivery.command.sequence
    );
    for mismatch in 0..4 {
        let mut other = instance.clone();
        match mismatch {
            0 => other.attempt = AttemptId::new(),
            1 => other.worker = NodeId::new(),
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
    accept_execution(&mut f.journal, &stopped)?;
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
    let receipt = accept_execution(&mut f.journal, &f.delivery)?;
    let first = f.journal.list_execution_observations()?.remove(0);
    let id = first.instance.id;
    let attempt = first.instance.attempt;
    let running = ObservedState::Running {
        application_ready: false,
        readiness: None,
        sidecars: Vec::new(),
    };
    f.journal.observe_execution(id, attempt, running.clone())?;
    assert_eq!(accept_execution(&mut f.journal, &f.delivery)?, receipt);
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
    assert_eq!(
        f.journal.list_execution_observations()?,
        [] as [Observation; 0]
    );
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
    assert_eq!(accept_execution(&mut journal, &f.delivery)?, receipt);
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
    let receipt = accept_execution(&mut f.journal, &f.delivery)?;
    let mut changed = f.delivery.clone();
    changed.command.instance.desired = DesiredState::Stopped;
    assert!(accept_execution(&mut f.journal, &changed).is_err());
    changed.command.sequence = NonZeroU64::new(3).ok_or("zero")?;
    assert!(accept_execution(&mut f.journal, &changed).is_err());
    changed = f.delivery.clone();
    changed.session.cluster = ClusterId::new();
    assert!(accept_execution(&mut f.journal, &changed).is_err());
    changed = f.delivery.clone();
    changed.session.node = NodeId::new();
    assert!(accept_execution(&mut f.journal, &changed).is_err());
    let agent = f.journal.begin_agent()?.tag;
    assert!(accept_execution(&mut f.journal, &f.delivery).is_err());
    let mut reconnected = f.delivery.clone();
    reconnected.session.agent = agent;
    assert_eq!(accept_execution(&mut f.journal, &reconnected)?, receipt);
    let epoch = NonZeroU64::new(2).ok_or("zero")?;
    f.journal.accept_controller_epoch(epoch)?;
    assert!(accept_execution(&mut f.journal, &reconnected).is_err());
    reconnected.session.controller_epoch = epoch;
    assert_eq!(accept_execution(&mut f.journal, &reconnected)?, receipt);
    assert_eq!(f.journal.list_execution_observations()?.len(), 1);
    Ok(())
}

#[test]
fn test_a_new_attempt_requires_termination_proof_and_cannot_resurrect_an_older_attempt() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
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
    assert!(accept_execution(&mut f.journal, &start).is_err());
    f.journal.observe_execution(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(accept_execution(&mut f.journal, &start).is_err());
    f.journal.put_attempt(
        &WorkerRecord {
            instance: original.id,
            attempt: original.attempt,
            host_boot_id: BootId::new(),
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        },
        UnixMillis::now(),
    )?;
    accept_execution(&mut f.journal, &start)?;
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
    assert!(accept_execution(&mut f.journal, &old).is_err());
    let mut missing_history = start.clone();
    missing_history.command.sequence = next(missing_history.command.sequence)?;
    missing_history
        .command
        .attempts
        .retain(|a| a.id != original.attempt);
    assert!(accept_execution(&mut f.journal, &missing_history).is_err());
    f.journal.check_execution_history()?;
    Ok(())
}

#[test]
fn test_an_unknown_outcome_restarts_once_termination_is_confirmed() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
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
    assert!(accept_execution(&mut f.journal, &start).is_err());
    f.journal.put_attempt(
        &WorkerRecord {
            instance: original.id,
            attempt: original.attempt,
            host_boot_id: BootId::new(),
            supervisor: None,
            observed: killed,
            cleanup: CleanupState::TerminationConfirmed,
        },
        UnixMillis::now(),
    )?;
    accept_execution(&mut f.journal, &start)?;
    Ok(())
}

#[test]
fn test_automatic_completion_waits_for_controller_removal_and_retains_bounded_logs() -> Result {
    let mut f = Fixture::create()?;
    f.delivery.command.instance.spec.auto_remove = true;
    accept_execution(&mut f.journal, &f.delivery)?;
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
    accept_execution(&mut f.journal, &remove)?;
    f.journal
        .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
    let removed = f.journal.list_execution_observations()?.remove(0);
    assert!(removed.completion.is_some());
    f.journal
        .acknowledge_execution(instance.id, instance.attempt, removed.sequence)?;
    assert_eq!(
        f.journal.list_execution_observations()?,
        [] as [Observation; 0]
    );
    Ok(())
}

#[test]
fn test_unrecognized_live_or_terminated_attempts_remain_fenced_until_owned_resources_are_removed()
-> Result {
    let mut f = Fixture::create()?;
    let mut record = WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: BootId::new(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::Pending,
    };
    f.journal.put_attempt(&record, UnixMillis::now())?;
    assert!(f.journal.check_execution_history().is_err());
    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.put_attempt(&record, UnixMillis::now())?;
    assert!(f.journal.check_execution_history().is_err());
    record.cleanup = CleanupState::ResourcesRemoved;
    f.journal.put_attempt(&record, UnixMillis::now())?;
    f.journal.check_execution_history()?;
    Ok(())
}

#[test]
fn test_termination_proof_updates_the_outbox_even_when_application_state_is_unchanged() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    let mut record = WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: BootId::new(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::Pending,
    };
    f.journal
        .observe_execution(instance.id, instance.attempt, record.observed.clone())?;
    f.journal.put_attempt(&record, UnixMillis::now())?;
    let before = f.journal.list_execution_observations()?.remove(0);
    assert_eq!(
        before.ownership.ok_or("missing owner")?.cleanup,
        CleanupState::Pending
    );
    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.put_attempt(&record, UnixMillis::now())?;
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
    f.journal.put_attempt(&record, UnixMillis::now())?;
    assert_eq!(
        f.journal.list_execution_observations()?.remove(0).sequence,
        after.sequence
    );
    Ok(())
}

#[test]
fn test_removed_execution_ownership_cannot_be_reused_by_a_new_command() -> Result {
    let mut f = Fixture::create()?;
    f.journal.put_attempt(
        &WorkerRecord {
            instance: InstanceId::new(),
            attempt: f.delivery.command.instance.attempt,
            host_boot_id: BootId::new(),
            supervisor: None,
            observed: ObservedState::Removed,
            cleanup: CleanupState::ResourcesRemoved,
        },
        UnixMillis::now(),
    )?;
    f.journal.check_execution_history()?;
    assert!(
        accept_execution(&mut f.journal, &f.delivery).is_err(),
        "an old execution identity must never be reassigned"
    );
    assert!(f.journal.get_execution_receipt()?.is_none());
    Ok(())
}

#[test]
fn test_an_instance_comes_back_to_a_worker_only_after_that_removed_it() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
    let mut delivery = f.delivery.clone();
    for _ in 0..2 {
        let left = delivery.command.instance.clone();
        let mut back = delivery.clone();
        back.command.sequence = next(next(delivery.command.sequence)?)?;
        back.command.instance.attempt = AttemptId::new();
        back.command.attempts = vec![Attempt {
            id: back.command.instance.attempt,
            instance: left.id,
            observed: left.observed.clone(),
        }];

        let mut removal = delivery.clone();
        removal.command.sequence = next(delivery.command.sequence)?;
        removal.command.instance.desired = DesiredState::Absent;
        accept_execution(&mut f.journal, &removal)?;
        assert!(accept_execution(&mut f.journal, &back).is_err());
        f.journal
            .observe_execution(left.id, left.attempt, ObservedState::Removed)?;
        let mut removed = WorkerRecord {
            instance: left.id,
            attempt: left.attempt,
            host_boot_id: BootId::new(),
            supervisor: None,
            observed: ObservedState::Removed,
            cleanup: CleanupState::ResourcesRemoved,
        };
        f.journal.put_attempt(&removed, UnixMillis::now())?;

        // Its old attempt stays retired.
        let mut old = back.clone();
        old.command.instance.attempt = left.attempt;
        old.command.attempts[0].id = left.attempt;
        assert!(accept_execution(&mut f.journal, &old).is_err());
        accept_execution(&mut f.journal, &back)?;

        // Nor does whoever still removes it bring its record back.
        removed.cleanup = CleanupState::TerminationConfirmed;
        assert!(f.journal.put_attempt(&removed, UnixMillis::now()).is_err());
        f.journal.check_execution_history()?;
        delivery = back;
    }
    Ok(())
}

fn created_volume(session: WorkerSession) -> Result<Volume> {
    Ok(Volume {
        created_by: None,
        worker: session.node,
        source: Some(Source::Checkpoint {
            id: CheckpointId::new(),
            mount: 0,
        }),
        backup: None,
        backups: None,
        moving: None,
        move_error: None,
        owner: None,
        spare: false,
        id: VolumeId::new(),
        project: ProjectId::DEFAULT,
        request_id: RequestId::new(),
        attempt: AttemptId::new(),
        spec: volume::Spec {
            name: Name::create("data".to_owned())?,
            size_mib: 64,
            uid: 0,
            gid: 0,
            filesystem: Default::default(),
            runtime: Default::default(),
        },
        state: volume::State::Creating,
    })
}

#[test]
fn test_orders_of_an_attempt_are_taken_after_its_volume_left() -> Result {
    let mut f = Fixture::create()?;
    let session = f.delivery.session;
    let mut volume = created_volume(session)?;
    let mut catalogue = Snapshot {
        protocol: versions::CLUSTER_PROTOCOL,
        cluster: session.cluster,
        node: session.node,
        volumes: vec![volume.clone()],
    };
    f.delivery.command.instance.spec.mounts = vec![VolumeMount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    // A new attempt waits for its volume.
    assert!(accept_execution(&mut f.journal, &f.delivery).is_err());
    f.journal.accept_volumes(session, &catalogue)?;
    accept_execution(&mut f.journal, &f.delivery)?;

    volume.state = volume::State::Deleting;
    catalogue.volumes = vec![volume];
    f.journal.accept_volumes(session, &catalogue)?;
    let mut late = f.delivery.clone();
    late.command.sequence = next(late.command.sequence)?;
    accept_execution(&mut f.journal, &late)?;
    let mut removal = late;
    removal.command.sequence = next(removal.command.sequence)?;
    removal.command.instance.desired = DesiredState::Absent;
    accept_execution(&mut f.journal, &removal)?;
    Ok(())
}

#[test]
fn test_a_worker_keeps_the_volumes_that_restored_controllers_do_not_know() -> Result {
    let mut f = Fixture::create()?;
    let mut session = f.delivery.session;
    let volumes = vec![created_volume(session)?, created_volume(session)?];
    let mut catalogue = Snapshot {
        protocol: versions::CLUSTER_PROTOCOL,
        cluster: session.cluster,
        node: session.node,
        volumes: volumes.clone(),
    };
    f.journal.accept_volumes(session, &catalogue)?;
    for volume in &volumes {
        f.journal
            .observe_worker_volume(volume.id, volume::State::Ready)?;
    }

    // The same controllers can't forget a volume.
    catalogue.volumes.truncate(1);
    catalogue.volumes[0].state = volume::State::Ready;
    assert!(f.journal.accept_volumes(session, &catalogue).is_err());

    for (era, known) in [(1, 1), (2, 2)] {
        session.controller_epoch = NonZeroU64::new(era << ERA_BITS).ok_or("zero")?;
        f.journal
            .accept_controller_epoch(session.controller_epoch)?;
        catalogue.volumes = volumes[..known].to_vec();
        for volume in &mut catalogue.volumes {
            volume.state = volume::State::Ready;
        }

        f.journal.accept_volumes(session, &catalogue)?;
        assert_eq!(f.journal.list_worker_volumes()?.len(), known);
        assert_eq!(f.journal.list_held_volumes()?.len(), 2);
        assert_eq!(f.journal.volume_report()?.volumes.len(), known);
    }
    Ok(())
}

#[test]
fn test_an_inventory_names_what_a_worker_has_and_what_it_removed() -> Result {
    let mut f = Fixture::create()?;
    accept_execution(&mut f.journal, &f.delivery)?;
    let instance = f.delivery.command.instance.clone();
    let inventory = f.journal.inventory(&[instance.id])?;
    assert_eq!(inventory.instances.len(), 1);
    assert_eq!(inventory.instances[0].instance, instance.id);
    assert_eq!(inventory.instances[0].attempt, instance.attempt);
    assert_eq!(
        inventory.instances[0].attempts,
        BTreeSet::from([instance.attempt])
    );
    assert_eq!(inventory.removed, []);

    let mut removal = f.delivery.clone();
    removal.command.sequence = next(removal.command.sequence)?;
    removal.command.instance.desired = DesiredState::Absent;
    accept_execution(&mut f.journal, &removal)?;
    f.journal
        .observe_execution(instance.id, instance.attempt, ObservedState::Removed)?;
    let inventory = f.journal.inventory(&[instance.id, InstanceId::new()])?;
    assert!(inventory.instances.is_empty());
    assert_eq!(inventory.removed, [instance.id]);
    assert_eq!(f.journal.inventory(&[])?.removed, []);
    Ok(())
}

#[test]
fn test_a_stopped_instance_takes_a_restored_volume_but_a_running_one_does_not() -> Result {
    let f = Fixture::create()?;
    let mut old = f.delivery.command.instance.clone();
    old.spec.mounts = vec![VolumeMount {
        volume: VolumeId::new(),
        target: "/data".into(),
        read_only: false,
    }];
    let mut incoming = old.clone();
    incoming.spec.mounts[0].volume = VolumeId::new();
    old.desired = DesiredState::Running;
    assert!(!remapped(&old, &incoming));
    old.desired = DesiredState::Stopped;
    assert!(remapped(&old, &incoming));
    // Restored controllers that know only the volume from before stop it.
    old.desired = DesiredState::Running;
    incoming.desired = DesiredState::Stopped;
    assert!(remapped(&old, &incoming));
    incoming.spec.mounts[0].target = "/other".into();
    assert!(!remapped(&old, &incoming));
    Ok(())
}

#[test]
fn test_an_empty_staged_worker_database_is_not_modified_by_its_check() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let path = state.worker_db();
    File::create(&path)?;
    check_journal(&state)?;
    assert_eq!(fs::metadata(path)?.len(), 0);
    assert!(!state.controller_db().exists());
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
        let state = StateRoot::new(root.path());
        let path = state.worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(check_journal(&state).is_err(), "{damage}");
        assert!(!state.controller_db().exists());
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
        let state = StateRoot::new(root.path());
        let path = state.worker_db();
        let (journal, _) = enrolled_journal(&path)?;
        journal.connection.execute_batch(mutation)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(check_journal(&state).is_err());
        assert_eq!(before, fs::read(&path)?);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(!state.controller_db().exists());
    }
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
        let state = StateRoot::new(root.path());
        let path = state.worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(check_journal(&state).is_err(), "{damage}");
        assert!(!state.controller_db().exists());
        assert_eq!(fs::read(&path)?, before);
        assert!(WorkerJournal::open(&path).is_err(), "{damage}");
    }
    Ok(())
}

#[test]
fn test_modern_role_damage_is_rejected_before_migration_can_recreate_it() -> Result {
    for damage in ["DELETE FROM node_role", "DROP TABLE node_role"] {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path());
        let path = state.worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(check_journal(&state).is_err());
    }
    Ok(())
}
