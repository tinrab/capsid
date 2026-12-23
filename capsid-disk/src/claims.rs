use std::{
    fs,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};

use capsid_attempt::{ProcessState, run_recorded, spawn_recorded};
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{AttemptId, versions, volume::Ownership};

use crate::{
    lease::{DiskLease, busy},
    record::{
        Disk, GroupPhase, GroupRecord, Owner, Record, State, group_path, read_record, record_path,
    },
};

const FORMAT_TIMEOUT: Duration = Duration::from_mins(1);

pub struct DiskClaims {
    pub(crate) leases: Vec<DiskLease>,

    pub(crate) path: PathBuf,

    pub(crate) record: GroupRecord,
}

impl DiskClaims {
    pub fn format(&mut self, root: &StateRoot, command: &mut Command) -> Result<()> {
        let stop = root.attempt(self.record.owner.attempt).stop();
        self.run_formatter(
            command.stdin(Stdio::piped()),
            "private disk formatting",
            FORMAT_TIMEOUT,
            |child| {
                // The formatter waits for this token, sent only once its
                // identity is recorded.
                if let Some(mut stdin) = child.stdin.take() {
                    capsid_host::send_start_token(&mut stdin)?;
                }

                if stop.try_exists()? {
                    return Err(Error::conflict(
                        "private disk formatting cancelled by stop request",
                    ));
                }
                Ok(())
            },
        )
    }

    // Runs a formatter of the claimed disks to its end, recorded so that a
    // successor doesn't take them while it writes.
    pub fn run_formatter(
        &mut self,
        command: &mut Command,
        what: &str,
        timeout: Duration,
        watch: impl FnMut(&mut Child) -> Result<()>,
    ) -> Result<()> {
        if !matches!(self.record.phase, GroupPhase::Reserved) {
            return Err(Error::internal("disk group is not reserved for formatting"));
        }

        run_recorded(
            command,
            what,
            timeout,
            |state| {
                self.save(match state {
                    ProcessState::Starting => GroupPhase::FormattingStarting,
                    ProcessState::Running { process } => GroupPhase::Formatting { process },
                    ProcessState::NotStarted | ProcessState::Exited { .. } => GroupPhase::Reserved,
                })
            },
            watch,
        )
    }

    pub fn acquire(root: &StateRoot, mut disks: Vec<Disk>, attempt: AttemptId) -> Result<Self> {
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
            supervisor: ProcessOnBoot::current()?,
        };
        let path = group_path(root, &owner);
        files::private_directory(&root.disk_lease_owners())?;
        if let Some(previous) = capsid_host::read_record_optional::<GroupRecord>(&path)?
            && (previous.owner != owner || previous.disks != disks)
        {
            return Err(Error::internal("attempt cannot change its owned disk set"));
        }

        let record = GroupRecord {
            schema_version: versions::STATE_RECORD,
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
            schema_version: versions::STATE_RECORD,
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

        spawn_recorded(command, |state| {
            self.save(match state {
                ProcessState::Starting => GroupPhase::Starting,
                ProcessState::NotStarted => GroupPhase::Reserved,
                ProcessState::Running { process } => GroupPhase::Running { process },
                ProcessState::Exited { .. } => GroupPhase::Exited,
            })
        })
    }

    // Names a process that another program started as the disks' user, so that
    // they stay claimed while it lives. One that already ended claims nothing.
    pub fn adopt(&mut self, pid: u32) -> Result<()> {
        if let Some(process) = capsid_host::inspect_process(pid)? {
            self.save(GroupPhase::Running { process })?;
        }
        Ok(())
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

pub fn collect_attempt(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    let directory = root.disk_lease_owners();
    let prefix = attempt.to_string();
    let boot = capsid_host::boot_id()?;
    for path in capsid_host::sorted_entries(&directory)? {
        if !path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
        {
            continue;
        }

        let group: GroupRecord = capsid_host::read_record(&path)?;
        if group.owner.attempt != attempt || path != group_path(root, &group.owner) {
            return Err(Error::corrupt(
                "historical disk owner is stored under another name",
            ));
        }

        if group.owner.supervisor.is_live(&boot)?
            || (group.owner.supervisor.boot == boot && !group.available(root)?)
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
    }

    // A removal before this one may have crashed ahead of its sync.
    if directory.try_exists()? {
        capsid_host::sync_directory(&directory)?;
    }
    Ok(())
}

pub struct RecoveryInventory {
    pub disks: Vec<(Disk, Ownership)>,

    pub unresolved_groups: Vec<AttemptId>,
}

pub fn recovery_inventory(root: &StateRoot) -> Result<RecoveryInventory> {
    let mut disks = Vec::new();
    let mut groups = Vec::new();
    for path in capsid_host::sorted_entries(&root.disk_leases())? {
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }

        capsid_host::require_regular_file(&path)?;
        let record: Record = capsid_host::read_record(&path)?;
        if path != record_path(root, record.disk) {
            return Err(Error::corrupt("disk receipt is stored under another name"));
        }

        disks.push((record.disk, DiskLease::ownership(root, record.disk)?));
    }

    let boot = capsid_host::boot_id()?;
    for path in capsid_host::sorted_entries(&root.disk_lease_owners())? {
        capsid_host::require_regular_file(&path)?;
        let group: GroupRecord = capsid_host::read_record(&path)?;
        if path != group_path(root, &group.owner) {
            return Err(Error::corrupt("disk group is stored under another name"));
        }

        if group.owner.supervisor.boot == boot && !group.available(root)? {
            groups.push(group.owner.attempt);
        }
    }
    Ok(RecoveryInventory {
        disks,
        unresolved_groups: groups,
    })
}
