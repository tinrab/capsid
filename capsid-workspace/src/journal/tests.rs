use std::fs;

use capsid_core::Category;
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
fn test_removed_workspace_replay_never_recreates_or_reuses_uid() -> Result<()> {
    let (mut journal, workspace, _) = ready()?;
    journal.delete(workspace, MIN_STORAGE_UID, quota())?;
    journal
        .workspaces
        .get_mut(&workspace)
        .ok_or_else(|| Error::not_found("missing fixture record"))?
        .state = StorageState::Removed;
    journal.allocate(workspace, MIN_STORAGE_UID, quota(), 1024 * 1024 * 1024)?;
    assert_eq!(journal.workspaces[&workspace].state, StorageState::Removed);
    assert!(
        journal
            .allocate(
                WorkspaceId::new(),
                MIN_STORAGE_UID,
                quota(),
                1024 * 1024 * 1024
            )
            .is_err()
    );
    assert!(
        journal
            .allocate(workspace, 1_000_001, quota(), 1024 * 1024 * 1024)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_capacity_counts_metadata_and_failed_creates() -> Result<()> {
    let mut journal = Journal::empty(id());
    let first = WorkspaceId::new();
    let allocation = Quota {
        inodes: 16,
        ..quota()
    };
    journal.allocate(first, MIN_STORAGE_UID, allocation, 16 * 1024 * 1024)?;
    assert!(
        journal
            .allocate(WorkspaceId::new(), 1_000_001, allocation, 16 * 1024 * 1024)
            .is_err()
    );
    assert_eq!(journal.workspaces.len(), 1);
    assert_eq!(journal.workspaces[&first].state, StorageState::Creating);
    Ok(())
}

#[test]
fn test_full_history_still_accepts_revocation_and_delete() -> Result<()> {
    let (mut journal, workspace, storage) = ready()?;
    let active = grant(workspace, storage);
    journal.grant(active.clone(), storage)?;
    for _ in 1..MAX_NEW_GRANTS {
        let spec = grant(workspace, storage);
        journal.grants.insert(
            spec.id,
            GrantStatus {
                spec,
                state: StorageGrantState::Revoked,
            },
        );
    }
    assert!(journal.grant(grant(workspace, storage), storage).is_err());
    let delayed = grant(workspace, storage);
    journal.revoke(delayed.clone())?;
    journal.revoke(active.clone())?;
    journal
        .grants
        .get_mut(&active.id)
        .ok_or_else(|| Error::not_found("missing fixture record"))?
        .state = StorageGrantState::Revoked;
    journal.delete(workspace, MIN_STORAGE_UID, quota())?;
    assert_eq!(
        journal.grants[&delayed.id].state,
        StorageGrantState::Revoked
    );
    let directory = tempfile::tempdir()?;
    journal.save(directory.path())?;
    assert_eq!(
        Journal::load(directory.path(), journal.boot)?.grants.len(),
        MAX_NEW_GRANTS + 1
    );
    Ok(())
}

#[test]
fn test_nil_boot_and_corrupt_ledger_fail_closed() -> Result<()> {
    let directory = tempfile::tempdir()?;
    fs::write(
        directory.path().join("journal.json"),
        serde_json::to_vec(&Journal::empty(Uuid::nil()))?,
    )?;
    assert!(Journal::load(directory.path(), id()).is_err());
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

#[test]
fn test_delete_before_create_retains_allocation_and_cleans_partial_files() -> Result<()> {
    let mut journal = Journal::empty(id());
    let workspace = WorkspaceId::new();
    journal.delete(workspace, MIN_STORAGE_UID, quota())?;
    assert_eq!(journal.workspaces[&workspace].state, StorageState::Deleting);
    journal.allocate(workspace, MIN_STORAGE_UID, quota(), 1024 * 1024 * 1024)?;
    assert_eq!(journal.workspaces[&workspace].state, StorageState::Deleting);
    journal
        .workspaces
        .get_mut(&workspace)
        .ok_or_else(|| Error::not_found("missing tombstone"))?
        .state = StorageState::Removed;
    let directory = tempfile::tempdir()?;
    journal.save(directory.path())?;
    let mut recovered = Journal::load(directory.path(), journal.boot)?;
    recovered.allocate(workspace, MIN_STORAGE_UID, quota(), 1024 * 1024 * 1024)?;
    assert_eq!(
        recovered.workspaces[&workspace].state,
        StorageState::Removed
    );
    assert!(recovered.delete(workspace, 1_000_001, quota()).is_err());
    assert!(
        recovered
            .allocate(
                WorkspaceId::new(),
                MIN_STORAGE_UID,
                quota(),
                1024 * 1024 * 1024
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_journal_that_does_not_parse_is_damaged() -> Result<()> {
    let directory = tempfile::tempdir()?;
    fs::write(directory.path().join(JOURNAL_FILE), b"{")?;
    assert!(matches!(
        Journal::load(directory.path(), id()),
        Err(error) if error.category() == Category::Internal
    ));
    Ok(())
}
