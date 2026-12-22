mod declarations;

use std::fs;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Valid, checkpoint, event,
    time::UnixMillis,
    workspace::{Access, CreateRequest, DetachMode, DetachRequest, Grant, MountState, Quota},
};
use capsid_protocol::workspace::RequiredMount;

use crate::{
    controller::workspaces::*,
    scope::Scope,
    testing::{event_states, new_instance, valid_name, workspace::Fixture},
};

#[test]
fn test_restart_freezes_attached_workspaces_before_dispatch() -> Result {
    use capsid_model::{ObservedState, OperationKind};

    let mut f = Fixture::create()?;
    let value = f.store.attach_workspace(
        "shared",
        Valid::create(f.input(Access::ReadOnly)?)?,
        UnixMillis::now(),
    )?;
    assert_eq!(f.client.startup_workspaces, []);
    f.store.request_operation(
        f.client.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    f.store.observe_instance(
        f.client.id,
        f.client.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    f.store.request_operation(
        f.client.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let current = f.store.find_instance(f.client.id)?;
    assert_ne!(current.attempt, f.client.attempt);
    assert_eq!(
        current.startup_workspaces,
        vec![RequiredMount {
            attachment: value.id,
            target: value.target,
            access: Access::ReadOnly,
        }]
    );
    f.store.detach_workspace(
        value.id,
        DetachRequest {
            request_id: RequestId::new(),
            mode: DetachMode::Revoke,
        },
        UnixMillis::now(),
    )?;
    assert_eq!(
        f.store.find_instance(f.client.id)?.startup_workspaces,
        current.startup_workspaces
    );
    Ok(())
}

#[test]
fn test_guest_unmount_cannot_release_writer_admission() -> Result {
    let mut f = Fixture::create()?;
    let value = f.mount()?;
    f.store.detach_workspace(
        value.id,
        DetachRequest {
            request_id: RequestId::new(),
            mode: DetachMode::Graceful,
        },
        UnixMillis::now(),
    )?;
    f.store.observe_workspace_mount(
        value.id,
        value.execution.id,
        value.execution.attempt,
        MountState::Detached,
        None,
    )?;
    let mut next = f.input(Access::ReadWrite)?;
    next.target = "/workspaces/replacement".into();
    assert!(matches!(
        f.store.attach_workspace("shared", Valid::create(next.clone())?, UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    assert!(f.store.observe_workspace_grant(
        value.id,
        value.execution.id,
        f.storage.attempt,
        GrantReport::Revoked
    )?);
    f.store
        .attach_workspace("shared", Valid::create(next)?, UnixMillis::now())?;
    assert!(!f.store.observe_workspace_grant(
        value.id,
        value.execution.id,
        f.storage.attempt,
        GrantReport::Active
    )?);
    Ok(())
}

#[test]
fn test_revocation_allows_replacement_while_busy_mount_still_protects_deletion() -> Result {
    let mut f = Fixture::create()?;
    let value = f.mount()?;
    let graceful = DetachRequest {
        request_id: RequestId::new(),
        mode: DetachMode::Graceful,
    };
    f.store
        .detach_workspace(value.id, graceful.clone(), UnixMillis::now())?;
    f.store.observe_workspace_mount(
        value.id,
        value.execution.id,
        value.execution.attempt,
        MountState::Busy,
        Some("open handle".into()),
    )?;
    let revoke = DetachRequest {
        request_id: RequestId::new(),
        mode: DetachMode::Revoke,
    };
    f.store
        .detach_workspace(value.id, revoke.clone(), UnixMillis::now())?;
    f.store.observe_workspace_grant(
        value.id,
        value.execution.id,
        f.storage.attempt,
        GrantReport::Revoked,
    )?;
    assert!(matches!(
        f.store.remove_workspace("shared", RequestId::new(), UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    let mut next = f.input(Access::ReadWrite)?;
    next.target = "/workspaces/replacement".into();
    f.store
        .attach_workspace("shared", Valid::create(next)?, UnixMillis::now())?;
    assert_eq!(
        f.store
            .detach_workspace(value.id, graceful, UnixMillis::now())?
            .intent,
        f.store
            .detach_workspace(value.id, revoke, UnixMillis::now())?
            .intent
    );
    Ok(())
}

#[test]
fn test_execution_recovery_replaces_grant_and_rejects_old_observations() -> Result {
    let mut f = Fixture::create()?;
    let input = f.input(Access::ReadWrite)?;
    let value =
        f.store
            .attach_workspace("shared", Valid::create(input.clone())?, UnixMillis::now())?;
    let previous = value.execution.id;
    let storage = f.storage.attempt;
    f.store.begin_workspace_grant(value.id, previous, storage)?;
    f.store
        .observe_workspace_grant(value.id, previous, storage, GrantReport::Active)?;
    f.store.begin_workspace_mount(value.id, previous)?;
    f.store.observe_workspace_mount(
        value.id,
        previous,
        value.execution.attempt,
        MountState::Mounted,
        None,
    )?;
    let attempt = AttemptId::new();
    assert!(
        !f.store
            .renew_workspace_execution(value.id, previous, attempt)?
    );
    f.store.begin_workspace_revocation(value.id, previous)?;
    f.store
        .observe_workspace_grant(value.id, previous, storage, GrantReport::Revoked)?;
    f.store.observe_workspace_mount(
        value.id,
        previous,
        value.execution.attempt,
        MountState::Detached,
        None,
    )?;
    let mut client = f.client.clone();
    client.attempt = attempt;
    f.store.connection.execute_unreplicated(
        "UPDATE instances SET attempt = ?1, record = ?2 WHERE id = ?3",
        params![client.attempt, records::encode(&client)?, client.id],
    )?;
    assert!(
        f.store
            .renew_workspace_execution(value.id, previous, attempt)?
    );
    let renewed = f.store.find_workspace_attachment(value.id)?;
    assert_ne!(renewed.execution.id, previous);
    assert_eq!(renewed.execution.generation, 2);
    assert!(
        !f.store
            .observe_workspace_grant(value.id, previous, storage, GrantReport::Revoked)?
    );
    assert!(!f.store.observe_workspace_mount(
        value.id,
        previous,
        value.execution.attempt,
        MountState::Detached,
        None
    )?);
    assert_eq!(
        f.store
            .attach_workspace("shared", Valid::create(input)?, UnixMillis::now())?
            .id,
        value.id
    );
    Ok(())
}

#[test]
fn test_create_and_remove_replay_survive_reopen_and_name_reuse() -> Result {
    let mut f = Fixture::create()?;
    let input = CreateRequest {
        request_id: f.workspace.creation_request,
        name: valid_name("shared"),
        storage: f.storage.id.to_string(),
        quota: f.workspace.quota,
    };
    let request = RequestId::new();
    f.store
        .remove_workspace("shared", request, UnixMillis::now())?;
    f.store.observe_workspace_removed(
        f.workspace.id,
        request,
        f.storage.attempt,
        UnixMillis::now(),
    )?;
    let mut replacement = input.clone();
    replacement.request_id = RequestId::new();
    let replacement = f
        .store
        .create_workspace(Valid::create(replacement)?, UnixMillis::now())?;
    assert_ne!(replacement.id, f.workspace.id);
    assert_ne!(replacement.uid, f.workspace.uid);
    let path = StateRoot::new(f.root.path()).controller_db();
    let mut states = event_states(&f.store, event::Kind::Workspace)?;
    states.truncate(4);
    assert_eq!(states, ["creating", "ready", "deleting", "removed"]);
    drop(f.store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .create_workspace(Valid::create(input)?, UnixMillis::now())?
            .id,
        f.workspace.id
    );
    assert_eq!(
        store
            .remove_workspace("shared", request, UnixMillis::now())?
            .id,
        f.workspace.id
    );
    // The name belongs to another workspace now, but the ID does not.
    assert_eq!(
        store
            .remove_workspace(f.workspace.id, request, UnixMillis::now())?
            .id,
        f.workspace.id
    );
    assert!(!store.observe_workspace_ready(
        f.workspace.id,
        f.storage.attempt,
        UnixMillis::now()
    )?);
    Ok(())
}

#[test]
fn test_quota_rejection_rolls_back_uid_and_name_reservations() -> Result {
    let mut f = Fixture::create()?;
    let make = |name: &str, bytes| CreateRequest {
        request_id: RequestId::new(),
        name: valid_name(name),
        storage: f.storage.id.to_string(),
        quota: Quota { bytes, inodes: 32 },
    };
    let first = f.store.create_workspace(
        Valid::create(make("large", 64 * 1024 * 1024))?,
        UnixMillis::now(),
    )?;
    assert!(matches!(
        f.store.create_workspace(Valid::create(make("another", 64 * 1024 * 1024))?, UnixMillis::now()),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    let next = f.store.create_workspace(
        Valid::create(make("another", 64 * 1024))?,
        UnixMillis::now(),
    )?;
    assert_eq!(next.uid, first.uid + 1);
    Ok(())
}

#[test]
fn test_full_history_keeps_detach_and_removal_available() -> Result {
    let mut f = Fixture::create()?;
    let value = f.store.attach_workspace(
        "shared",
        Valid::create(f.input(Access::ReadWrite)?)?,
        UnixMillis::now(),
    )?;
    let tx = f.store.connection.write()?;
    let receipt = Receipt::Remove {
        target: "retained".into(),
        workspace: f.workspace.id,
    };
    for _ in 2..workspace::MAX_NEW_REQUESTS {
        receipts::insert(
            &tx,
            Scope::All,
            RequestKind::Workspace,
            RequestId::new(),
            &receipt,
            UnixMillis::now(),
        )?;
    }
    tx.commit()?;
    let mut next = f.input(Access::ReadOnly)?;
    next.target = "/workspaces/another".into();
    assert!(matches!(
        f.store.attach_workspace("shared", Valid::create(next)?, UnixMillis::now()),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    f.store.detach_workspace(
        value.id,
        DetachRequest {
            request_id: RequestId::new(),
            mode: DetachMode::Revoke,
        },
        UnixMillis::now(),
    )?;
    assert!(
        !f.store
            .find_workspace_attachment(value.id)?
            .protects_files()
    );
    f.store
        .remove_workspace("shared", RequestId::new(), UnixMillis::now())?;
    Ok(())
}

#[test]
fn test_backing_volume_prevents_competing_storage_and_preserves_uid_lineage() -> Result {
    let mut f = Fixture::create()?;
    let mut replacement = f.storage.spec.clone();
    replacement.name = valid_name("replacement");
    let replacement = f
        .store
        .create_instance(new_instance(RequestId::new(), replacement))?
        .instance;
    let input = CreateRequest {
        request_id: RequestId::new(),
        name: valid_name("other"),
        storage: replacement.id.to_string(),
        quota: f.workspace.quota,
    };
    assert!(
        f.store
            .create_workspace(Valid::create(input.clone())?, UnixMillis::now())
            .is_err()
    );
    let request = RequestId::new();
    f.store
        .remove_workspace("shared", request, UnixMillis::now())?;
    f.store.observe_workspace_removed(
        f.workspace.id,
        request,
        f.storage.attempt,
        UnixMillis::now(),
    )?;
    let created = f
        .store
        .create_workspace(Valid::create(input)?, UnixMillis::now())?;
    assert!(created.uid > f.workspace.uid);
    Ok(())
}

#[test]
fn test_storage_removal_protects_workspaces_and_client_removal_preserves_files() -> Result {
    use capsid_model::{ObservedState, OperationKind};
    let mut f = Fixture::create()?;
    let binding = f.mount()?;
    f.store.observe_instance(
        f.storage.id,
        f.storage.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert!(matches!(
        f.store
            .request_operation(f.storage.id, RequestId::new(), OperationKind::Remove, UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    assert!(
        f.store
            .remove_volume(
                f.workspace.volume.to_string(),
                RequestId::new(),
                UnixMillis::now()
            )
            .is_err()
    );
    f.store.observe_instance(
        f.client.id,
        f.client.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    f.store.request_operation(
        f.client.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    let binding = f.store.find_workspace_attachment(binding.id)?;
    assert!(matches!(
        binding.intent,
        Intent::Detached {
            mode: DetachMode::Revoke,
            ..
        }
    ));
    assert!(matches!(binding.execution.grant, Grant::Revoking { .. }));
    assert_eq!(f.store.find_workspace("shared")?.state, State::Ready);
    Ok(())
}

#[test]
fn test_authority_recovers_workspace_and_writer_ownership_after_database_loss() -> Result {
    let mut f = Fixture::create()?;
    let binding = f.mount()?;
    let path = StateRoot::new(f.root.path()).controller_db();
    drop(f.store);
    fs::remove_file(&path)?;
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_workspace("shared")?.id, f.workspace.id);
    assert_eq!(store.find_workspace_attachment(binding.id)?, binding);
    Ok(())
}

#[test]
fn test_dormant_writer_recovery_cannot_take_another_execution_reservation() -> Result {
    let mut f = Fixture::create()?;
    let old = f.mount()?;
    f.store
        .begin_workspace_revocation(old.id, old.execution.id)?;
    f.store.observe_workspace_grant(
        old.id,
        old.execution.id,
        f.storage.attempt,
        GrantReport::Revoked,
    )?;
    f.store.observe_workspace_mount(
        old.id,
        old.execution.id,
        old.execution.attempt,
        MountState::Detached,
        None,
    )?;
    let mut next = f.input(Access::ReadWrite)?;
    next.target = "/workspaces/replacement".into();
    let next = f
        .store
        .attach_workspace("shared", Valid::create(next)?, UnixMillis::now())?;
    assert!(
        !f.store
            .renew_workspace_execution(old.id, old.execution.id, f.client.attempt)?
    );
    assert_eq!(
        f.store.find_workspace_attachment(next.id)?.execution.grant,
        Grant::Reserved
    );
    Ok(())
}

#[test]
fn test_vm_termination_detaches_client_but_does_not_release_storage_authority() -> Result {
    let mut f = Fixture::create()?;
    let value = f.mount()?;
    f.store
        .observe_workspace_termination(f.client.id, AttemptId::new())?;
    assert_eq!(f.store.find_workspace_attachment(value.id)?, value);
    f.store
        .observe_workspace_termination(f.client.id, value.execution.attempt)?;
    let pending = f.store.find_workspace_attachment(value.id)?;
    assert_eq!(pending.execution.mount, MountState::Detached);
    assert_eq!(
        pending.execution.grant,
        Grant::Revoking {
            storage_attempt: f.storage.attempt
        }
    );
    assert!(
        f.store
            .attach_workspace(
                "shared",
                Valid::create(f.input(Access::ReadWrite)?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    assert_eq!(
        f.store.find_workspace_attachment(value.id)?.execution.grant,
        Grant::Revoked
    );
    Ok(())
}

#[test]
fn test_checkpoint_rejects_detached_workspace_with_unreleased_mount() -> Result {
    let mut f = Fixture::create()?;
    let value = f.mount()?;
    f.store.observe_instance(
        f.client.id,
        f.client.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    f.store.detach_workspace(
        value.id,
        DetachRequest {
            request_id: RequestId::new(),
            mode: DetachMode::Revoke,
        },
        UnixMillis::now(),
    )?;
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    assert_eq!(startup_mounts(&f.store.connection, f.client.id)?, []);
    let error = f
        .store
        .create_checkpoint(
            &checkpoint::CreateRequest {
                request_id: RequestId::new(),
                instance: f.client.id.to_string(),
                name: None,
                keep_running: false,
            },
            UnixMillis::from_ms(1),
        )
        .err()
        .ok_or("unreleased mount must prevent checkpoint acceptance")?;
    assert!(error.to_string().contains("cleanup"));
    assert_eq!(f.store.list_checkpoints()?, []);
    assert_eq!(
        f.store.find_instance("parent")?.desired,
        DesiredState::Running
    );
    Ok(())
}

#[test]
fn test_storage_termination_revokes_grant_without_claiming_live_guest_unmount() -> Result {
    let mut f = Fixture::create()?;
    let value = f.mount()?;
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    let revoked = f.store.find_workspace_attachment(value.id)?;
    assert_eq!(revoked.execution.grant, Grant::Revoked);
    assert_eq!(revoked.execution.mount, MountState::Mounted);
    assert!(revoked.protects_files());
    assert!(
        f.store
            .remove_workspace("shared", RequestId::new(), UnixMillis::now())
            .is_err()
    );
    Ok(())
}

#[test]
fn test_endpoint_cleanup_pins_attempts_until_actual_release() -> Result {
    let mut f = Fixture::create()?;
    let value = f.mount()?;
    assert!(references_attempt(&f.store.connection, f.client.attempt)?);
    assert!(references_attempt(&f.store.connection, f.storage.attempt)?);
    f.store
        .observe_workspace_termination(f.client.id, f.client.attempt)?;
    assert!(!references_attempt(&f.store.connection, f.client.attempt)?);
    assert!(references_attempt(&f.store.connection, f.storage.attempt)?);
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    assert!(!references_attempt(&f.store.connection, f.storage.attempt)?);
    assert_eq!(
        f.store.find_workspace_attachment(value.id)?.execution.mount,
        MountState::Detached
    );
    Ok(())
}
