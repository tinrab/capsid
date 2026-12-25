mod declarations;

use std::fs;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Valid,
    time::UnixMillis,
    workspace::{Access, CreateRequest, DetachMode, DetachRequest, Grant, MountState},
};

use crate::{
    controller::workspaces::*,
    testing::{new_instance, valid_name, workspace::Fixture},
};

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
