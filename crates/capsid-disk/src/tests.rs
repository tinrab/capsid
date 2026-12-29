use std::{
    fs, io,
    process::{self, Child, Command},
};

use capsid_core::{files, testing::Result};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{
    AttemptId, InstanceId, ProcessIdentity, VolumeId, time::BootId, versions, volume::Ownership,
};

use crate::{
    DiskClaims, DiskLease, collect_attempt,
    record::{Disk, GroupPhase, GroupRecord, Owner, State, group_path},
};

fn departed_owner() -> io::Result<Owner> {
    Ok(Owner {
        attempt: AttemptId::new(),
        supervisor: ProcessOnBoot {
            process: ProcessIdentity {
                pid: process::id(),
                start_ticks: 0,
            },
            boot: capsid_host::boot_id()?,
        },
    })
}

#[test]
fn test_stale_reserved_group_cannot_hide_a_formatter_published_before_parent_death() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let owner = departed_owner()?;
    let disks = vec![Disk::Instance(InstanceId::new())];
    let stale = GroupRecord {
        schema_version: versions::STATE_RECORD,
        owner: owner.clone(),
        disks: disks.clone(),
        phase: GroupPhase::Reserved,
    };
    let path = group_path(&state, &owner);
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
    assert!(!stale.available(&state)?);
    Ok(())
}

#[test]
fn test_historical_receipts_are_retired_without_erasing_a_new_live_owner() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let disk = Disk::Instance(InstanceId::new());
    let attempt = AttemptId::new();
    let mut old = DiskClaims::acquire(&state, vec![disk], attempt)?;
    old.release()?;
    // A live supervisor still pins the receipt even after child exit.
    assert!(collect_attempt(&state, attempt).is_err());
    let old_path = old.path.clone();
    let old_owner = old.record.owner.clone();
    old.record.owner.supervisor.process.start_ticks = 0;
    let dead_owner = old.record.owner.clone();
    let dead_path = group_path(&state, &dead_owner);
    capsid_host::atomic_json(&dead_path, &old.record)?;
    old.leases[0].save(State::Grouped {
        owner: dead_owner.clone(),
    })?;
    fs::remove_file(&old_path)?;
    drop(old);
    let next_attempt = AttemptId::new();
    let mut next = DiskClaims::acquire(&state, vec![disk], next_attempt)?;
    collect_attempt(&state, attempt)?;
    assert!(!dead_path.exists());
    assert!(next.path.exists());
    assert_ne!(next.record.owner, old_owner);
    assert!(
        matches!(DiskLease::ownership(&state, disk)?, Ownership::Reserved { attempt: id } if id == next_attempt)
    );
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

fn running(child: &ChildGuard) -> Result<ProcessOnBoot> {
    Ok(ProcessOnBoot {
        process: capsid_host::process_identity(child.0.id())?,
        boot: capsid_host::boot_id()?,
    })
}

fn sleeping() -> Command {
    let mut command = Command::new("sleep");
    command.arg("60");
    command
}

#[test]
fn test_one_process_receipt_fences_every_disk_after_group_handles_are_lost() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let disks = vec![
        Disk::Instance(InstanceId::new()),
        Disk::Volume(VolumeId::new()),
        Disk::Volume(VolumeId::new()),
    ];
    let attempt = AttemptId::new();
    let mut group = DiskClaims::acquire(&state, disks.clone(), attempt)?;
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
            DiskLease::ownership(&state, *disk)?,
            Ownership::Running { attempt }
        );
        assert!(DiskClaims::acquire(&state, vec![*disk], AttemptId::new()).is_err());
        assert!(DiskLease::begin_removal(&state, *disk).is_err());
        assert!(!DiskLease::owner_terminated(&state, *disk, attempt)?);
    }
    child.0.kill()?;
    child.0.wait()?;
    for disk in &disks {
        assert!(DiskLease::owner_terminated(&state, *disk, attempt)?);
        assert_eq!(DiskLease::ownership(&state, *disk)?, Ownership::Available);
    }
    let mut next = DiskClaims::acquire(&state, disks, AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_missing_or_inconsistent_shared_receipts_never_authorize_attachment() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let disk = Disk::Volume(VolumeId::new());
    let attempt = AttemptId::new();
    let mut group = DiskClaims::acquire(&state, vec![disk], attempt)?;
    group.release()?;
    let path = group.path.clone();
    drop(group);
    let mut record: GroupRecord = capsid_host::read_json(&path)?;
    record.disks.clear();
    capsid_host::atomic_json(&path, &record)?;
    assert!(DiskClaims::acquire(&state, vec![disk], AttemptId::new()).is_err());
    fs::remove_file(path)?;
    assert!(DiskClaims::acquire(&state, vec![disk], AttemptId::new()).is_err());
    Ok(())
}

#[test]
fn test_uncertain_spawn_keeps_ownership_until_a_different_host_boot() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let disk = Disk::Instance(InstanceId::new());
    let mut claims = DiskClaims::acquire(&state, vec![disk], AttemptId::new())?;
    claims.save(GroupPhase::Starting)?;
    assert!(claims.release().is_err());
    let mut owner = claims.record.owner.clone();
    drop(claims);
    assert!(DiskClaims::acquire(&state, vec![disk], AttemptId::new()).is_err());
    assert!(DiskLease::begin_removal(&state, disk).is_err());
    // Only a changed kernel boot identity proves that an unobserved child
    // cannot still execute. A dead supervisor alone provides no such proof.
    owner.supervisor.boot = BootId::new();
    let mut lease = DiskLease::locked(&state, disk)?;
    lease.save(State::Grouped { owner })?;
    drop(lease);
    let mut next = DiskClaims::acquire(&state, vec![disk], AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_dead_reservation_owner_can_be_reclaimed_without_spawning_a_vm() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let disk = Disk::Instance(InstanceId::new());
    let attempt = AttemptId::new();
    let mut parent = ChildGuard(sleeping().spawn()?);
    let mut claims = DiskClaims::acquire(&state, vec![disk], attempt)?;
    let owner = Owner {
        attempt,
        supervisor: running(&parent)?,
    };
    claims.path = group_path(&state, &owner);
    claims.record.owner = owner.clone();
    claims.save(GroupPhase::Starting)?;
    claims.leases[0].save(State::Grouped { owner })?;
    assert_eq!(
        DiskLease::ownership(&state, disk)?,
        Ownership::Starting { attempt }
    );
    parent.0.kill()?;
    parent.0.wait()?;
    assert_eq!(
        DiskLease::ownership(&state, disk)?,
        Ownership::Uncertain { attempt }
    );
    // The uncertain observation itself cannot release the claim.
    claims.leases.clear();
    assert!(DiskLease::begin_removal(&state, disk).is_err());
    claims.save(GroupPhase::Reserved)?;
    let mut next = DiskClaims::acquire(&state, vec![disk], AttemptId::new())?;
    next.release()?;
    Ok(())
}

#[test]
fn test_a_volume_stays_claimed_while_an_adopted_process_lives() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let disk = Disk::Volume(VolumeId::new());
    let mut container = Command::new("sleep").arg("60").spawn()?;
    let mut first = DiskClaims::acquire(&state, vec![disk], AttemptId::new())?;
    first.adopt(container.id())?;
    assert!(first.release().is_err());
    let second = DiskClaims::acquire(&state, vec![disk], AttemptId::new());
    assert!(second.is_err_and(|error| error.is_busy()));
    container.kill()?;
    container.wait()?;
    first.release()?;
    drop(first);
    DiskClaims::acquire(&state, vec![disk], AttemptId::new())?.release()?;
    Ok(())
}
