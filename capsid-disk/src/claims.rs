use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{self, Child, Command, Stdio},
    time::{Duration, Instant},
};

use capsid_core::{IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateLayout;
use capsid_model::{AttemptId, versions, volume::Ownership};

use crate::{
    lease::{DiskLease, Launch, busy, spawn_recorded},
    record::{
        Disk, GroupPhase, GroupRecord, Owner, Record, State, group_path, read_record, record_path,
    },
};

const FORMAT_TIMEOUT: Duration = Duration::from_secs(60);

const FORMAT_POLL_INTERVAL: Duration = Duration::from_millis(20);

pub struct DiskClaims {
    pub(crate) leases: Vec<DiskLease>,
    pub(crate) path: PathBuf,
    pub(crate) record: GroupRecord,
}

impl DiskClaims {
    pub fn format(&mut self, root: &Path, command: &mut Command) -> Result<()> {
        if !matches!(self.record.phase, GroupPhase::Reserved) {
            return Err(Error::internal("disk group is not reserved for formatting"));
        }

        let deadline = Instant::now() + FORMAT_TIMEOUT;
        self.save(GroupPhase::FormattingStarting)?;
        let mut child = match command.stdin(Stdio::piped()).spawn() {
            Ok(child) => child,
            Err(error) => {
                self.save(GroupPhase::Reserved)?;
                return Err(error.into());
            }
        };
        let execution = (|| -> Result<()> {
            let process = match capsid_host::process_identity(child.id()) {
                Ok(process) => process,
                Err(_) if child.try_wait()?.is_some() => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            self.save(GroupPhase::Formatting { process })?;
            if Instant::now() >= deadline {
                return Err(Error::timed_out("private disk formatting deadline expired"));
            }

            child
                .stdin
                .take()
                .ok_or_else(|| Error::internal("missing formatter authorization pipe"))?
                .write_all(b"G")?;
            let stop = root.attempt(self.record.owner.attempt).stop();
            capsid_core::poll_until(
                deadline.saturating_duration_since(Instant::now()),
                FORMAT_POLL_INTERVAL,
                || {
                    if child.try_wait()?.is_some() {
                        return Ok(Some(()));
                    }

                    if stop.try_exists()? {
                        return Err(Error::conflict(
                            "private disk formatting cancelled by stop request",
                        ));
                    }
                    Ok(None)
                },
            )?
            .ok_or_else(|| Error::timed_out("private disk formatting timed out"))
        })();
        if child.try_wait()?.is_none() {
            child.kill()?;
        }

        let status = child.wait()?;
        self.save(GroupPhase::Reserved)?;
        execution?;
        if !status.success() {
            return Err(Error::internal(format!(
                "private disk formatter exited with {status}"
            )));
        }
        Ok(())
    }

    pub fn acquire(root: &Path, mut disks: Vec<Disk>, attempt: AttemptId) -> Result<Self> {
        if disks.is_empty() {
            return Err(Error::internal("a disk claim requires at least one disk"));
        }

        disks.sort_by_key(|disk| disk.stem());
        if disks.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::internal("a disk cannot be attached twice"));
        }

        let boot = capsid_host::boot_id()?;
        let mut leases = Vec::with_capacity(disks.len());
        for disk in &disks {
            let lease = DiskLease::locked(root, *disk)?;
            if matches!(lease.record.state, State::Removed) {
                return Err(Error::not_found(
                    "disk was removed and cannot be attached again",
                ));
            }

            if !lease.record.state.available(root, &boot, *disk)? {
                return Err(busy(*disk));
            }

            leases.push(lease);
        }

        let owner = Owner {
            attempt,
            host_boot_id: boot,
            supervisor: capsid_host::process_identity(process::id())?,
        };
        let path = group_path(root, &owner);
        files::private_directory(&root.disk_lease_owners())?;
        if let Some(previous) = capsid_host::read_json_optional::<GroupRecord>(&path)?
            && (previous.version != versions::STATE_RECORD
                || previous.owner != owner
                || previous.disks != disks)
        {
            return Err(Error::internal("attempt cannot change its owned disk set"));
        }

        let record = GroupRecord {
            version: versions::STATE_RECORD,
            owner,
            disks,
            phase: GroupPhase::Reserved,
        };
        capsid_host::atomic_json(&path, &record)?;
        fault::point(root, "disk_group_reserved", attempt)?;
        let mut claims = Self {
            leases,
            path,
            record,
        };
        for lease in &mut claims.leases {
            if let Err(error) = lease.save(State::Grouped {
                owner: claims.record.owner.clone(),
            }) {
                // No spawn was authorized. One owner transition rolls back all
                // published reservations, even if only some disk records exist.
                // The save error is the one reported.
                let _ = claims.save(GroupPhase::Exited);
                return Err(error);
            }
        }
        Ok(claims)
    }

    pub(crate) fn save(&mut self, phase: GroupPhase) -> Result<()> {
        let record = GroupRecord {
            version: versions::STATE_RECORD,
            owner: self.record.owner.clone(),
            disks: self.record.disks.clone(),
            phase,
        };
        capsid_host::atomic_json(&self.path, &record)?;
        self.record = record;
        Ok(())
    }

    pub fn creation_uncertain(&self) -> bool {
        matches!(
            self.record.phase,
            GroupPhase::Starting
                | GroupPhase::Running { .. }
                | GroupPhase::FormattingStarting
                | GroupPhase::Formatting { .. }
        )
    }

    pub fn spawn(&mut self, command: &mut Command) -> Result<Child> {
        if !matches!(self.record.phase, GroupPhase::Reserved) {
            return Err(Error::internal("disk group is not reserved for launch"));
        }

        spawn_recorded(command, |launch| {
            self.save(match launch {
                Launch::Starting => GroupPhase::Starting,
                Launch::NotStarted => GroupPhase::Reserved,
                Launch::Running(process) => GroupPhase::Running { process },
                Launch::Ended => GroupPhase::Exited,
            })
        })
    }

    pub fn release(&mut self) -> Result<()> {
        match &self.record.phase {
            GroupPhase::Reserved | GroupPhase::Exited => {}
            GroupPhase::Running { process } if !capsid_host::process_is_live(process)? => {}
            _ => {
                return Err(Error::busy(
                    "disk group child termination remains unconfirmed",
                ));
            }
        }
        self.save(GroupPhase::Exited)
    }
}

pub fn collect_attempt(root: &Path, attempt: AttemptId) -> Result<()> {
    let directory = root.disk_lease_owners();
    let Some(entries) = fs::read_dir(&directory).ignore_not_found()? else {
        return Ok(());
    };
    let prefix = attempt.to_string();
    let boot = capsid_host::boot_id()?;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        if !name.to_string_lossy().starts_with(&prefix) {
            continue;
        }

        let path = entry.path();
        let group: GroupRecord = capsid_host::read_json(&path)?;
        if group.version != versions::STATE_RECORD
            || group.owner.attempt != attempt
            || path != group_path(root, &group.owner)
        {
            return Err(Error::internal("historical disk owner identity mismatch"));
        }

        if group.owner.host_boot_id == boot
            && (capsid_host::process_is_live(&group.owner.supervisor)? || !group.available(root)?)
        {
            return Err(Error::busy("historical disk owner is not terminated"));
        }

        for disk in &group.disks {
            let Some(record) = read_record(root, *disk)? else {
                continue;
            };
            if matches!(&record.state, State::Grouped { owner } if owner == &group.owner) {
                let mut lease = DiskLease::locked(root, *disk)?;
                if matches!(&lease.record.state, State::Grouped { owner } if owner == &group.owner)
                {
                    // Retirement is synced before deleting the shared proof.
                    lease.save(State::Available)?;
                }
            }
        }

        fs::remove_file(path)?;
        capsid_host::sync_directory(&directory)?;
    }

    capsid_host::sync_directory(&directory)?;
    Ok(())
}

pub struct RecoveryInventory {
    pub disks: Vec<(Disk, Ownership)>,

    pub unresolved_groups: Vec<AttemptId>,
}

pub fn recovery_inventory(root: &Path) -> Result<RecoveryInventory> {
    let mut disks = Vec::new();
    let mut groups = Vec::new();
    for path in capsid_host::sorted_entries(&root.disk_leases())? {
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }

        capsid_host::require_regular_file(&path)?;
        let record: Record = capsid_host::read_json(&path)?;
        if path != record_path(root, record.disk) {
            return Err(Error::internal("disk receipt path and identity disagree"));
        }

        disks.push((record.disk, DiskLease::ownership(root, record.disk)?));
    }

    let boot = capsid_host::boot_id()?;
    for path in capsid_host::sorted_entries(&root.disk_lease_owners())? {
        capsid_host::require_regular_file(&path)?;
        let group: GroupRecord = capsid_host::read_json(&path)?;
        if group.version != versions::STATE_RECORD || path != group_path(root, &group.owner) {
            return Err(Error::internal("disk group identity or version mismatch"));
        }

        if group.owner.host_boot_id == boot && !group.available(root)? {
            groups.push(group.owner.attempt);
        }
    }
    Ok(RecoveryInventory {
        disks,
        unresolved_groups: groups,
    })
}
