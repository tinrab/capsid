use capsid_core::testing::Result;
use capsid_model::{
    RequestId, Valid, WorkspaceGrantId,
    time::UnixMillis,
    workspace::{Access, AttachRequest},
};
use capsid_protocol::workspace;
use capsid_store::testing::{new_instance, valid_name};

use super::*;
use crate::controller::tests::fixture as workspace_fixture;

fn fixture() -> Result<(tempfile::TempDir, ControllerStore, Work)> {
    let (root, mut store, allocation, storage) = workspace_fixture()?;
    store.observe_workspace_ready(allocation.workspace.id, storage.attempt, UnixMillis::now())?;
    let mut client_spec = storage.spec.clone();
    client_spec.name = valid_name("client");
    client_spec.mounts.clear();
    let client = store
        .create_instance(new_instance(RequestId::new(), client_spec))?
        .instance;
    let value = store.attach_workspace(
        "shared",
        Valid::create(AttachRequest {
            request_id: RequestId::new(),
            instance: client.id.to_string(),
            expected_attempt: client.attempt,
            target: "/workspaces/result".into(),
            access: Access::ReadWrite,
        })?,
        UnixMillis::now(),
    )?;
    store.begin_workspace_grant(value.id, value.execution.id, storage.attempt)?;
    let value = store.find_workspace_attachment(value.id)?;
    let work = Work {
        attachment: value,
        storage: storage.id,
        current_storage_attempt: storage.attempt,
        issued_storage_attempt: storage.attempt,
        target: Target {
            project: capsid_model::ProjectId::DEFAULT,
            node: storage.worker,
            instance: storage.id,
            attempt: storage.attempt,
        },
        action: Action::Grant,
    };
    Ok((root, store, work))
}

fn receipt(work: &Work, state: StorageGrantState) -> StorageResult {
    StorageResult::Grant {
        grant: workspace::GrantStatus {
            spec: spec(&work.attachment, work.issued_storage_attempt),
            state,
        },
    }
}

#[test]
fn test_scope_mismatch_cannot_activate_or_revoke_a_grant() -> Result {
    let (_root, mut store, work) = fixture()?;
    let mut invalid = receipt(&work, StorageGrantState::Active);
    if let StorageResult::Grant { grant } = &mut invalid {
        grant.spec.attempt = AttemptId::new();
    }
    assert!(apply(&mut store, &work, invalid).is_err());
    assert_eq!(
        store.find_workspace_attachment(work.attachment.id)?,
        work.attachment
    );
    apply(&mut store, &work, receipt(&work, StorageGrantState::Active))?;
    assert!(matches!(
        store
            .find_workspace_attachment(work.attachment.id)?
            .execution
            .grant,
        Grant::Active { .. }
    ));
    Ok(())
}

#[test]
fn test_delayed_grant_does_not_reverse_accepted_revocation() -> Result {
    let (_root, mut store, work) = fixture()?;
    store.begin_workspace_revocation(work.attachment.id, work.attachment.execution.id)?;
    apply(&mut store, &work, receipt(&work, StorageGrantState::Active))?;
    assert!(matches!(
        store
            .find_workspace_attachment(work.attachment.id)?
            .execution
            .grant,
        Grant::Revoking { .. }
    ));
    apply(
        &mut store,
        &work,
        receipt(&work, StorageGrantState::Revoked),
    )?;
    assert_eq!(
        store
            .find_workspace_attachment(work.attachment.id)?
            .execution
            .grant,
        Grant::Revoked
    );
    let mut stale = work.clone();
    stale.attachment.execution.id = WorkspaceGrantId::new();
    apply(
        &mut store,
        &stale,
        receipt(&stale, StorageGrantState::Active),
    )?;
    assert_eq!(
        store
            .find_workspace_attachment(work.attachment.id)?
            .execution
            .grant,
        Grant::Revoked
    );
    Ok(())
}
