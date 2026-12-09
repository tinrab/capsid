use std::{
    fs, io,
    process::{self, Child, Command},
};

use capsid_attempt::{DiskClaimState, ProcessState, Snapshot};
use capsid_core::{Category, files, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, ObservedState, ProcessIdentity, StartupStage, VolumeId, versions,
    volume::Ownership,
};

use crate::{
    DiskClaims, DiskLease, collect_attempt, preparation_terminated,
    record::{Disk, GroupPhase, GroupRecord, Owner, Record, State, group_path, record_path},
};

fn departed_owner() -> io::Result<Owner> {
    Ok(Owner {
        attempt: AttemptId::new(),
        host_boot_id: capsid_host::boot_id()?,
        supervisor: ProcessIdentity {
            pid: process::id(),
            start_ticks: 0,
        },
    })
}

#[test]
fn test_stale_reserved_group_cannot_hide_a_formatter_published_before_parent_death() -> Result {
    let root = tempfile::tempdir()?;
    let owner = departed_owner()?;
    let disks = vec![Disk::Instance(InstanceId::new())];
    let stale = GroupRecord {
        schema_version: versions::STATE_RECORD,
        owner: owner.clone(),
        disks: disks.clone(),
        phase: GroupPhase::Reserved,
    };
    let path = group_path(&StateRoot::new(root.path()), &owner);
    files::private_directory(
        path.parent()
            .ok_or_else(|| io::Error::other("missing parent"))?,
    )?;
    capsid_host::atomic_json(
        &path,
        &GroupRecord {
            schema_version: versions::STATE_RECORD,
            owner,
            disks,
            phase: GroupPhase::Formatting {
                process: capsid_host::process_identity(process::id())?,
            },
        },
    )?;
    assert!(!stale.available(&StateRoot::new(root.path()))?);
    Ok(())
}

#[test]
fn test_stale_single_disk_reservation_cannot_hide_its_live_child() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Volume(VolumeId::new());
    let owner = departed_owner()?;
    let stale = State::Reserved {
        owner: owner.clone(),
    };
    files::private_directory(&StateRoot::new(root.path()).disk_leases())?;
    capsid_host::atomic_json(
        &record_path(&StateRoot::new(root.path()), disk),
        &Record::new(
            disk,
            State::Running {
                owner,
                process: capsid_host::process_identity(process::id())?,
            },
        ),
    )?;
    assert!(!stale.available(&StateRoot::new(root.path()), &capsid_host::boot_id()?, disk)?);
    Ok(())
}

#[test]
fn test_missing_claimed_receipt_is_not_equivalent_to_never_authorizing_preparation() -> Result {
    let root = tempfile::tempdir()?;
    let owner = departed_owner()?;
    let instance = InstanceId::new();
    let mut snapshot = Snapshot {
        schema_version: versions::STATE_RECORD,
        attempt: owner.attempt,
        host_boot_id: owner.host_boot_id,
        supervisor: owner.supervisor,
        runtime: ProcessState::NotStarted,
        disk_claims: DiskClaimState::Claimed,
        observed: ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: None,
        },
    };
    assert!(!preparation_terminated(
        &StateRoot::new(root.path()),
        instance,
        &snapshot
    )?);
    snapshot.disk_claims = DiskClaimState::Unclaimed;
    assert!(preparation_terminated(
        &StateRoot::new(root.path()),
        instance,
        &snapshot
    )?);
    Ok(())
}

#[test]
fn test_historical_receipts_are_retired_without_erasing_a_new_live_owner() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Instance(InstanceId::new());
    let attempt = AttemptId::new();
    let mut old = DiskClaims::acquire(&StateRoot::new(root.path()), vec![disk], attempt)?;
    old.release()?;
    // A live supervisor still pins the receipt even after child exit.
    assert!(collect_attempt(&StateRoot::new(root.path()), attempt).is_err());
    let old_path = old.path.clone();
    let old_owner = old.record.owner.clone();
    old.record.owner.supervisor.start_ticks = 0;
    let dead_owner = old.record.owner.clone();
    let dead_path = group_path(&StateRoot::new(root.path()), &dead_owner);
    capsid_host::atomic_json(&dead_path, &old.record)?;
    old.leases[0].save(State::Grouped {
        owner: dead_owner.clone(),
    })?;
    fs::remove_file(&old_path)?;
    drop(old);
    let next_attempt = AttemptId::new();
    let mut next = DiskClaims::acquire(&StateRoot::new(root.path()), vec![disk], next_attempt)?;
    collect_attempt(&StateRoot::new(root.path()), attempt)?;
    assert!(!dead_path.exists());
    assert!(next.path.exists());
    assert_ne!(next.record.owner, old_owner);
    assert!(
        matches!(DiskLease::ownership(&StateRoot::new(root.path()), disk)?, Ownership::Reserved { attempt: id } if id == next_attempt)
    );
    next.release()?;
    Ok(())
}

#[test]
fn test_historical_receipt_collection_clears_old_disk_references_before_unlinking() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Volume(VolumeId::new());
    let attempt = AttemptId::new();
    let mut old = DiskClaims::acquire(&StateRoot::new(root.path()), vec![disk], attempt)?;
    old.release()?;
    let old_path = old.path.clone();
    old.record.owner.supervisor.start_ticks = 0;
    let path = group_path(&StateRoot::new(root.path()), &old.record.owner);
    capsid_host::atomic_json(&path, &old.record)?;
    old.leases[0].save(State::Grouped {
        owner: old.record.owner.clone(),
    })?;
    fs::remove_file(old_path)?;
    drop(old);
    collect_attempt(&StateRoot::new(root.path()), attempt)?;
    collect_attempt(&StateRoot::new(root.path()), attempt)?;
    assert!(!path.exists());
    let mut next = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    next.release()?;
    Ok(())
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn sleeping() -> Command {
    let mut command = Command::new("sleep");
    command.arg("60");
    command
}

#[test]
fn test_one_process_receipt_fences_every_disk_after_group_handles_are_lost() -> Result {
    let root = tempfile::tempdir()?;
    let disks = vec![
        Disk::Instance(InstanceId::new()),
        Disk::Volume(VolumeId::new()),
        Disk::Volume(VolumeId::new()),
    ];
    let attempt = AttemptId::new();
    let mut group = DiskClaims::acquire(&StateRoot::new(root.path()), disks.clone(), attempt)?;
    let mut child = ChildGuard(group.spawn(&mut sleeping())?);
    assert!(group.release().is_err());
    let record: GroupRecord = capsid_host::read_json(&group.path)?;
    assert!(
        matches!(&record.phase, GroupPhase::Running { process } if process.pid == child.0.id())
    );
    assert_eq!(record.disks.len(), disks.len());
    drop(group);
    for disk in &disks {
        assert_eq!(
            DiskLease::ownership(&StateRoot::new(root.path()), *disk)?,
            Ownership::Running { attempt }
        );
        assert!(DiskLease::acquire(&StateRoot::new(root.path()), *disk, AttemptId::new()).is_err());
        assert!(DiskLease::begin_removal(&StateRoot::new(root.path()), *disk).is_err());
        assert!(!DiskLease::owner_terminated(
            &StateRoot::new(root.path()),
            *disk,
            attempt
        )?);
    }
    child.0.kill()?;
    child.0.wait()?;
    for disk in &disks {
        assert!(DiskLease::owner_terminated(
            &StateRoot::new(root.path()),
            *disk,
            attempt
        )?);
        assert_eq!(
            DiskLease::ownership(&StateRoot::new(root.path()), *disk)?,
            Ownership::Available
        );
    }
    let mut next = DiskClaims::acquire(&StateRoot::new(root.path()), disks, AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_a_failed_partial_group_claim_leaves_no_reservation_and_duplicate_disks_are_rejected()
-> Result {
    let root = tempfile::tempdir()?;
    let private = Disk::Instance(InstanceId::new());
    let volume = Disk::Volume(VolumeId::new());
    let mut held = DiskLease::acquire(&StateRoot::new(root.path()), volume, AttemptId::new())?;
    assert!(
        DiskClaims::acquire(
            &StateRoot::new(root.path()),
            vec![private, volume],
            AttemptId::new()
        )
        .is_err()
    );
    let mut other = DiskLease::acquire(&StateRoot::new(root.path()), private, AttemptId::new())?;
    other.release()?;
    drop(other);
    held.release()?;
    drop(held);
    assert!(
        DiskClaims::acquire(
            &StateRoot::new(root.path()),
            vec![volume, volume],
            AttemptId::new()
        )
        .is_err()
    );
    let mut complete = DiskClaims::acquire(
        &StateRoot::new(root.path()),
        vec![volume, private],
        AttemptId::new(),
    )?;
    complete.release()?;
    Ok(())
}

#[test]
fn test_missing_or_inconsistent_shared_receipts_never_authorize_attachment() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Volume(VolumeId::new());
    let attempt = AttemptId::new();
    let mut group = DiskClaims::acquire(&StateRoot::new(root.path()), vec![disk], attempt)?;
    group.release()?;
    let path = group.path.clone();
    drop(group);
    let mut record: GroupRecord = capsid_host::read_json(&path)?;
    record.disks.clear();
    capsid_host::atomic_json(&path, &record)?;
    assert!(DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new()).is_err());
    fs::remove_file(path)?;
    assert!(DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new()).is_err());
    Ok(())
}

#[test]
fn test_replacement_parent_does_not_overwrite_old_receipts_before_rebinding_disks() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Volume(VolumeId::new());
    let attempt = AttemptId::new();
    let mut parent = ChildGuard(sleeping().spawn()?);
    let owner = Owner {
        attempt,
        host_boot_id: capsid_host::boot_id()?,
        supervisor: capsid_host::process_identity(parent.0.id())?,
    };
    let old_path = group_path(&StateRoot::new(root.path()), &owner);
    files::private_directory(
        old_path
            .parent()
            .ok_or_else(|| io::Error::other("no parent"))?,
    )?;
    let old = GroupRecord {
        schema_version: versions::STATE_RECORD,
        owner: owner.clone(),
        disks: vec![disk],
        phase: GroupPhase::Reserved,
    };
    capsid_host::atomic_json(&old_path, &old)?;
    let mut lease = DiskLease::locked(&StateRoot::new(root.path()), disk)?;
    lease.save(State::Grouped { owner })?;
    drop(lease);
    parent.0.kill()?;
    parent.0.wait()?;
    // Simulate a replacement dying after publishing its new receipt but
    // before changing the member disk's reference to the preceding parent.
    let next = GroupRecord {
        schema_version: versions::STATE_RECORD,
        owner: Owner {
            attempt,
            host_boot_id: capsid_host::boot_id()?,
            supervisor: capsid_host::process_identity(process::id())?,
        },
        disks: vec![disk],
        phase: GroupPhase::Reserved,
    };
    let next_path = group_path(&StateRoot::new(root.path()), &next.owner);
    assert_ne!(old_path, next_path);
    capsid_host::atomic_json(&next_path, &next)?;
    assert_eq!(
        DiskLease::ownership(&StateRoot::new(root.path()), disk)?,
        Ownership::Available
    );
    let mut recovered = DiskClaims::acquire(&StateRoot::new(root.path()), vec![disk], attempt)?;
    recovered.release()?;
    assert_eq!(
        capsid_host::read_json::<GroupRecord>(&old_path)?.owner,
        old.owner
    );
    Ok(())
}

#[test]
fn test_failed_group_spawn_can_release_but_unknown_spawn_fences_every_member() -> Result {
    let root = tempfile::tempdir()?;
    let disks = vec![
        Disk::Volume(VolumeId::new()),
        Disk::Instance(InstanceId::new()),
    ];
    let mut group = DiskClaims::acquire(
        &StateRoot::new(root.path()),
        disks.clone(),
        AttemptId::new(),
    )?;
    assert!(
        group
            .spawn(&mut Command::new("/capsid-missing-executable"))
            .is_err()
    );
    group.release()?;
    drop(group);
    let mut group = DiskClaims::acquire(
        &StateRoot::new(root.path()),
        disks.clone(),
        AttemptId::new(),
    )?;
    group.save(GroupPhase::Starting)?;
    assert!(group.creation_uncertain());
    assert!(group.release().is_err());
    drop(group);
    for disk in disks {
        assert!(DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new()).is_err());
        assert!(DiskLease::begin_removal(&StateRoot::new(root.path()), disk).is_err());
    }
    Ok(())
}

#[test]
fn test_live_child_blocks_new_writers_and_removal_after_the_lease_handle_is_lost() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Instance(InstanceId::new());
    let mut lease = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    let mut child = ChildGuard(lease.spawn(&mut sleeping())?);
    assert!(lease.release().is_err());
    drop(lease);
    assert!(DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new()).is_err());
    assert!(DiskLease::begin_removal(&StateRoot::new(root.path()), disk).is_err());
    child.0.kill()?;
    child.0.wait()?;
    let mut next = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_removal_is_repeatable_and_prevents_delayed_launches() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Instance(InstanceId::new());
    let mut first = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    assert!(DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new()).is_err());
    assert!(DiskLease::begin_removal(&StateRoot::new(root.path()), disk).is_err());
    first.release()?;
    drop(first);
    drop(DiskLease::begin_removal(
        &StateRoot::new(root.path()),
        disk,
    )?);
    let error = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())
        .err()
        .ok_or_else(|| io::Error::other("removed disk was acquired"))?;
    assert_eq!(error.category(), Category::NotFound);
    drop(DiskLease::begin_removal(
        &StateRoot::new(root.path()),
        disk,
    )?);
    Ok(())
}

#[test]
fn test_uncertain_spawn_keeps_ownership_until_a_different_host_boot() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Instance(InstanceId::new());
    let mut lease = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    let State::Reserved { mut owner } = lease.record.state.clone() else {
        return Err("missing reservation".into());
    };
    lease.save(State::Starting {
        owner: owner.clone(),
    })?;
    assert!(lease.release().is_err());
    drop(lease);
    assert!(DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new()).is_err());
    assert!(DiskLease::begin_removal(&StateRoot::new(root.path()), disk).is_err());
    // Only a changed kernel boot identity proves that an unobserved child
    // cannot still execute. A dead supervisor alone provides no such proof.
    owner.host_boot_id = "previous-kernel-boot".into();
    let mut record = DiskLease::locked(&StateRoot::new(root.path()), disk)?;
    record.save(State::Starting { owner })?;
    drop(record);
    let mut next = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_dead_reservation_owner_can_be_reclaimed_without_spawning_a_vm() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Instance(InstanceId::new());
    let mut owner_process = ChildGuard(sleeping().spawn()?);
    let mut lease = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    let State::Reserved { mut owner } = lease.record.state.clone() else {
        return Err("missing reservation".into());
    };
    owner.supervisor = capsid_host::process_identity(owner_process.0.id())?;
    let attempt = owner.attempt;
    lease.save(State::Starting {
        owner: owner.clone(),
    })?;
    assert_eq!(
        DiskLease::ownership(&StateRoot::new(root.path()), disk)?,
        Ownership::Starting { attempt }
    );
    owner_process.0.kill()?;
    owner_process.0.wait()?;
    assert_eq!(
        DiskLease::ownership(&StateRoot::new(root.path()), disk)?,
        Ownership::Uncertain { attempt }
    );
    // The uncertain observation itself cannot release the claim.
    assert!(DiskLease::begin_removal(&StateRoot::new(root.path()), disk).is_err());
    lease.save(State::Reserved { owner })?;
    drop(lease);
    let mut next = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_failed_spawn_releases_without_claiming_an_unknown_vm() -> Result {
    let root = tempfile::tempdir()?;
    let disk = Disk::Instance(InstanceId::new());
    let mut lease = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    assert!(
        lease
            .spawn(&mut Command::new(root.path().join("no-vmm")))
            .is_err()
    );
    lease.release()?;
    drop(lease);
    let mut next = DiskLease::acquire(&StateRoot::new(root.path()), disk, AttemptId::new())?;
    next.release()?;
    Ok(())
}
