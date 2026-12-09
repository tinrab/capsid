use std::{
    path::{Path, PathBuf},
    process::{self, Child, Command},
};

use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateLayout};
use capsid_model::{AttemptId, ProcessIdentity, volume::Ownership};

use crate::record::{
    Disk, GroupPhase, Holder, Owner, Record, State, lock_path, read_group, read_record, record_path,
};

pub struct DiskLease {
    // The durable record still fences a runtime process that outlives the lock.
    _lock: FileLock,
    path: PathBuf,
    pub(crate) record: Record,
}

impl DiskLease {
    pub fn ownership(root: &Path, disk: Disk) -> Result<Ownership> {
        let Some(record) = read_record(root, disk)? else {
            return Ok(Ownership::Available);
        };
        let boot = capsid_host::boot_id()?;
        let available = record.state.available(root, &boot, disk)?;
        let (owner, phase) = match record.state {
            State::Available => return Ok(Ownership::Available),
            State::Removed => return Ok(Ownership::Removed),
            State::Reserved { owner } => (owner, GroupPhase::Reserved),
            State::Starting { owner } => (owner, GroupPhase::Starting),
            State::Running { owner, process } => (owner, GroupPhase::Running { process }),
            State::Grouped { owner } => {
                if owner.host_boot_id != boot {
                    return Ok(Ownership::Available);
                }

                let group = read_group(root, &owner)?;
                group.check(&owner, disk)?;
                (group.owner, group.phase)
            }
        };
        if owner.host_boot_id != boot {
            return Ok(Ownership::Available);
        }

        let attempt = owner.attempt;
        if available {
            return Ok(Ownership::Available);
        }
        Ok(match phase {
            GroupPhase::Reserved if capsid_host::process_is_live(&owner.supervisor)? => {
                Ownership::Reserved { attempt }
            }
            GroupPhase::Starting => {
                if capsid_host::process_is_live(&owner.supervisor)? {
                    Ownership::Starting { attempt }
                } else {
                    Ownership::Uncertain { attempt }
                }
            }
            GroupPhase::FormattingStarting if capsid_host::process_is_live(&owner.supervisor)? => {
                Ownership::Starting { attempt }
            }
            GroupPhase::Formatting { .. } if capsid_host::process_is_live(&owner.supervisor)? => {
                Ownership::Reserved { attempt }
            }
            GroupPhase::Reserved
            | GroupPhase::FormattingStarting
            | GroupPhase::Formatting { .. } => Ownership::Uncertain { attempt },
            GroupPhase::Running { process } if capsid_host::process_is_live(&process)? => {
                Ownership::Running { attempt }
            }
            _ => Ownership::Available,
        })
    }

    pub fn owner_terminated(root: &Path, disk: Disk, attempt: AttemptId) -> Result<bool> {
        let Some(record) = read_record(root, disk)? else {
            return Ok(false);
        };
        match &record.state {
            State::Available | State::Removed => Ok(true),
            State::Reserved { owner }
            | State::Starting { owner }
            | State::Running { owner, .. }
            | State::Grouped { owner }
                if owner.attempt == attempt =>
            {
                record.state.available(root, &capsid_host::boot_id()?, disk)
            }
            _ => Ok(false),
        }
    }

    // Who holds the disk while this lease's lock is held.
    pub fn holder(&self, root: &Path) -> Result<Holder> {
        self.record.holder(root)
    }

    // The holder of a disk whose lock another process has, such as the
    // supervisor of a running VM, read from its record.
    pub fn observe(root: &Path, disk: Disk) -> Result<Holder> {
        let Some(record) = read_record(root, disk)? else {
            return Ok(Holder::Changing);
        };
        Ok(match record.holder(root)? {
            // A free disk whose lock is held is being claimed or released.
            Holder::Free => Holder::Changing,
            holder => holder,
        })
    }

    pub fn locked(root: &Path, disk: Disk) -> Result<Self> {
        files::private_directory(&root.disk_leases())?;
        let lock = capsid_host::try_lock_file(&lock_path(root, disk))?.ok_or_else(|| {
            Error::busy(format!(
                "writable disk {} has an active ownership lock",
                disk.stem()
            ))
        })?;
        let record =
            read_record(root, disk)?.unwrap_or_else(|| Record::new(disk, State::Available));
        Ok(Self {
            _lock: lock,
            path: record_path(root, disk),
            record,
        })
    }

    pub fn acquire(root: &Path, disk: Disk, attempt: AttemptId) -> Result<Self> {
        let mut lease = Self::locked(root, disk)?;
        if matches!(lease.record.state, State::Removed) {
            return Err(Error::not_found(
                "disk was removed and cannot be attached again",
            ));
        }

        let boot = capsid_host::boot_id()?;
        if !lease.record.state.available(root, &boot, disk)? {
            return Err(busy(disk));
        }

        lease.save(State::Reserved {
            owner: Owner {
                attempt,
                host_boot_id: boot,
                supervisor: capsid_host::process_identity(process::id())?,
            },
        })?;
        Ok(lease)
    }

    pub(crate) fn save(&mut self, state: State) -> Result<()> {
        // Retain the stricter in-memory state if syncing its replacement fails.
        // Callers must stop on an error rather than starting external work.
        let record = Record::new(self.record.disk, state);
        capsid_host::atomic_json(&self.path, &record)?;
        self.record = record;
        Ok(())
    }

    pub fn spawn(&mut self, command: &mut Command) -> Result<Child> {
        let State::Reserved { owner } = &self.record.state else {
            return Err(Error::internal("disk lease is not reserved for launch"));
        };
        let owner = owner.clone();
        spawn_recorded(command, |launch| {
            self.save(match launch {
                Launch::Starting => State::Starting {
                    owner: owner.clone(),
                },
                Launch::NotStarted => State::Reserved {
                    owner: owner.clone(),
                },
                Launch::Running(process) => State::Running {
                    owner: owner.clone(),
                    process,
                },
                Launch::Ended => State::Available,
            })
        })
    }

    pub fn release(&mut self) -> Result<()> {
        match &self.record.state {
            State::Available | State::Reserved { .. } => {}
            State::Running { owner, process }
                if owner.host_boot_id != capsid_host::boot_id()?
                    || !capsid_host::process_is_live(process)? => {}
            _ => return Err(busy(self.record.disk)),
        }
        self.save(State::Available)
    }

    pub fn begin_removal(root: &Path, disk: Disk) -> Result<Self> {
        let mut lease = Self::locked(root, disk)?;
        if !matches!(lease.record.state, State::Removed) {
            if !lease
                .record
                .state
                .available(root, &capsid_host::boot_id()?, disk)?
            {
                return Err(busy(disk));
            }

            lease.save(State::Removed)?;
        }
        Ok(lease)
    }
}

pub(crate) fn busy(disk: Disk) -> Error {
    Error::busy(format!(
        "writable disk {} is owned by another VM or an uncertain launch",
        disk.stem()
    ))
}

// The phases a recorded launch passes through; a lease and a disk group each
// record them in their own form.
pub(crate) enum Launch {
    Starting,
    NotStarted,
    Running(ProcessIdentity),
    Ended,
}

// Records `Starting` before the spawn and the child's identity after it, so a
// crash at any point leaves a record that still fences the disks.
pub(crate) fn spawn_recorded(
    command: &mut Command,
    mut save: impl FnMut(Launch) -> Result<()>,
) -> Result<Child> {
    save(Launch::Starting)?;
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            save(Launch::NotStarted)?;
            return Err(error.into());
        }
    };
    let result = capsid_host::process_identity(child.id())
        .map_err(Error::from)
        .and_then(|process| save(Launch::Running(process)));
    if let Err(error) = result {
        // A dead short-lived child can disappear before /proc inspection.
        // Waiting, rather than an inspection failure, proves termination.
        if child.try_wait()?.is_some() {
            save(Launch::Ended)?;
            return Ok(child);
        }

        child.kill()?;
        child.wait()?;
        save(Launch::Ended)?;
        return Err(error);
    }
    Ok(child)
}
