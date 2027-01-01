use std::fs;

use capsid_protocol::{InstanceId, WorkspaceAttachmentId, workspace::MIN_STORAGE_UID};
use uuid::Uuid;

use super::*;

fn id() -> Uuid {
    Uuid::new_v4()
}

fn quota() -> Quota {
    Quota {
        bytes: 4 * 1024 * 1024,
        inodes: 1024,
    }
}

fn ready() -> Result<(Journal, WorkspaceId, AttemptId)> {
    let mut journal = Journal::empty(id());
    let workspace = WorkspaceId::new();
    let storage = AttemptId::new();
    journal.allocate(workspace, MIN_STORAGE_UID, quota(), 1024 * 1024 * 1024)?;
    journal
        .workspaces
        .get_mut(&workspace)
        .ok_or_else(|| Error::not_found("missing fixture record"))?
        .state = StorageState::Ready;
    Ok((journal, workspace, storage))
}

fn grant(workspace: WorkspaceId, storage: AttemptId) -> GrantSpec {
    GrantSpec {
        workspace,
        attachment: WorkspaceAttachmentId::new(),
        id: WorkspaceGrantId::new(),
        generation: 1,
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        storage_attempt: storage,
        access: Access::ReadWrite,
    }
}

#[test]
fn test_revoke_keeps_writer_reserved_until_process_barrier() -> Result<()> {
    let (mut journal, workspace, storage) = ready()?;
    let first = grant(workspace, storage);
    journal.grant(first.clone(), storage)?;
    journal.revoke(first.clone())?;
    let replacement = grant(workspace, storage);
    assert!(journal.grant(replacement.clone(), storage).is_err());
    assert!(journal.delete(workspace, MIN_STORAGE_UID, quota()).is_err());
    journal
        .grants
        .get_mut(&first.id)
        .ok_or_else(|| Error::not_found("missing fixture record"))?
        .state = StorageGrantState::Revoked;
    journal.grant(replacement, storage)?;
    journal.grant(first.clone(), storage)?;
    assert_eq!(journal.grants[&first.id].state, StorageGrantState::Revoked);
    Ok(())
}

#[test]
fn test_unknown_revocation_fences_delayed_delivery_across_reopen() -> Result<()> {
    let (mut journal, workspace, storage) = ready()?;
    let pending = grant(workspace, storage);
    journal.revoke(pending.clone())?;
    let directory = tempfile::tempdir()?;
    journal.save(directory.path())?;
    let mut recovered = Journal::load(directory.path(), id())?;
    recovered.grant(pending.clone(), storage)?;
    assert_eq!(
        recovered.grants[&pending.id].state,
        StorageGrantState::Revoked
    );
    let mut conflicting = pending.clone();
    conflicting.access = Access::ReadOnly;
    assert!(recovered.grant(conflicting, storage).is_err());
    Ok(())
}

#[test]
fn test_generation_renewal_requires_release_and_preserves_binding() -> Result<()> {
    let (mut journal, workspace, storage) = ready()?;
    let first = grant(workspace, storage);
    journal.grant(first.clone(), storage)?;
    let mut next = first.clone();
    next.id = WorkspaceGrantId::new();
    next.attempt = AttemptId::new();
    next.generation = 2;
    assert!(journal.grant(next.clone(), storage).is_err());
    journal
        .grants
        .get_mut(&first.id)
        .ok_or_else(|| Error::not_found("missing fixture record"))?
        .state = StorageGrantState::Revoked;
    let mut invalid = next.clone();
    invalid.instance = InstanceId::new();
    assert!(journal.grant(invalid, storage).is_err());
    journal.grant(next.clone(), storage)?;
    journal
        .grants
        .get_mut(&next.id)
        .ok_or_else(|| Error::not_found("missing fixture record"))?
        .state = StorageGrantState::Revoked;
    let mut stale = first;
    stale.id = WorkspaceGrantId::new();
    assert!(journal.grant(stale, storage).is_err());
    Ok(())
}

#[test]
fn test_corrupt_ledger_fails_closed() -> Result<()> {
    let (mut journal, workspace, storage) = ready()?;
    let first = grant(workspace, storage);
    journal.grant(first, storage)?;
    let conflicting = grant(workspace, storage);
    journal.grants.insert(
        conflicting.id,
        GrantStatus {
            spec: conflicting,
            state: StorageGrantState::Active,
        },
    );
    let directory = tempfile::tempdir()?;
    fs::write(
        directory.path().join("journal.json"),
        serde_json::to_vec(&journal)?,
    )?;
    assert!(Journal::load(directory.path(), journal.boot).is_err());
    Ok(())
}
