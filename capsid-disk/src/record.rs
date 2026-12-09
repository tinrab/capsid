use std::path::PathBuf;

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, InstanceId, ProcessIdentity, VolumeId, time::BootId, versions};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Disk {
    Instance(InstanceId),

    Volume(VolumeId),
}

impl Disk {
    pub(crate) fn stem(self) -> String {
        match self {
            Self::Instance(id) => format!("instance-{id}"),
            Self::Volume(id) => format!("volume-{id}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Holder {
    Free,

    Attempt(AttemptId),

    Changing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Owner {
    pub(crate) attempt: AttemptId,
    pub(crate) host_boot_id: BootId,
    pub(crate) supervisor: ProcessIdentity,
}

impl Owner {
    // Whether the supervisor that owns the disks still runs on this boot.
    pub(crate) fn live(&self, boot: &BootId) -> Result<bool> {
        Ok(self.host_boot_id == *boot && capsid_host::process_is_live(&self.supervisor)?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum State {
    Available,
    Reserved {
        owner: Owner,
    },
    Starting {
        owner: Owner,
    },
    Running {
        owner: Owner,
        process: ProcessIdentity,
    },
    Grouped {
        owner: Owner,
    },
    Removed,
}

impl State {
    pub(crate) fn available(&self, root: &StateRoot, boot: &BootId, disk: Disk) -> Result<bool> {
        match self {
            Self::Available => Ok(true),
            Self::Removed => Ok(false),
            Self::Reserved { owner } => {
                if owner.host_boot_id != *boot {
                    return Ok(true);
                }

                if owner.live(boot)? {
                    return Ok(false);
                }

                let final_record = read_record(root, disk)?.ok_or_else(|| {
                    Error::internal("disk lease disappeared during termination inspection")
                })?;
                match &final_record.state {
                    State::Reserved { owner: final_owner } if final_owner == owner => Ok(true),
                    State::Starting { owner: final_owner }
                    | State::Running {
                        owner: final_owner, ..
                    }
                    | State::Grouped { owner: final_owner }
                        if final_owner == owner =>
                    {
                        final_record.state.available(root, boot, disk)
                    }
                    State::Available | State::Removed => Ok(true),
                    _ => Ok(false),
                }
            }
            // A dead parent does not prove that spawn failed. Keep the disk
            // fenced through this window, even after its OS lock is released.
            Self::Starting { owner } => Ok(owner.host_boot_id != *boot),
            Self::Running { owner, process } => {
                Ok(owner.host_boot_id != *boot || !capsid_host::process_is_live(process)?)
            }
            Self::Grouped { owner } => {
                if owner.host_boot_id != *boot {
                    return Ok(true);
                }

                let group = read_group(root, owner)?;
                group.check(owner, disk)?;
                group.available(root)
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub(crate) schema_version: u32,
    pub(crate) disk: Disk,
    pub(crate) state: State,
}

impl Record {
    pub(crate) fn new(disk: Disk, state: State) -> Self {
        Self {
            schema_version: versions::DISK_RECORD,
            disk,
            state,
        }
    }

    // Who holds the disk: nobody, a live attempt that runs with it, or
    // something starting or stopping.
    pub(crate) fn holder(&self, root: &StateRoot) -> Result<Holder> {
        let boot = capsid_host::boot_id()?;
        if matches!(self.state, State::Removed) {
            return Err(Error::not_found("the disk was removed"));
        }

        if self.state.available(root, &boot, self.disk)? {
            return Ok(Holder::Free);
        }

        Ok(match &self.state {
            State::Running { owner, .. } | State::Grouped { owner } => {
                Holder::Attempt(owner.attempt)
            }
            _ => Holder::Changing,
        })
    }
}

pub(crate) fn record_path(root: &StateRoot, disk: Disk) -> PathBuf {
    root.disk_leases().join(format!("{}.json", disk.stem()))
}

pub(crate) fn lock_path(root: &StateRoot, disk: Disk) -> PathBuf {
    root.disk_leases().join(format!("{}.lock", disk.stem()))
}

// Reads a disk's record and checks that it is the current version and names
// the disk it is stored under.
pub(crate) fn read_record(root: &StateRoot, disk: Disk) -> Result<Option<Record>> {
    let Some(record) = capsid_host::read_record_optional::<Record>(&record_path(root, disk))?
    else {
        return Ok(None);
    };
    if record.disk != disk {
        return Err(Error::corrupt("disk lease names another disk"));
    }
    Ok(Some(record))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum GroupPhase {
    Reserved,
    FormattingStarting,
    Formatting { process: ProcessIdentity },
    Starting,
    Running { process: ProcessIdentity },
    Exited,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GroupRecord {
    pub(crate) schema_version: u32,
    pub(crate) owner: Owner,
    pub(crate) disks: Vec<Disk>,
    pub(crate) phase: GroupPhase,
}

capsid_host::versioned!(Record => versions::DISK_RECORD, GroupRecord => versions::STATE_RECORD);

impl GroupRecord {
    // Checks that the group belongs to `owner` and holds `disk`.
    pub(crate) fn check(&self, owner: &Owner, disk: Disk) -> Result<()> {
        if self.owner != *owner || !self.disks.contains(&disk) {
            return Err(Error::corrupt("disk group names another owner or disk"));
        }
        Ok(())
    }

    pub(crate) fn available(&self, root: &StateRoot) -> Result<bool> {
        if matches!(self.phase, GroupPhase::Exited) {
            return Ok(true);
        }

        if capsid_host::process_is_live(&self.owner.supervisor)? {
            return match &self.phase {
                GroupPhase::Running { process } => Ok(!capsid_host::process_is_live(process)?),
                _ => Ok(false),
            };
        }

        // The dead sole writer cannot publish another phase. Never decide from
        // a receipt read before proving its death.
        let final_record = read_group(root, &self.owner)?;
        if final_record.owner != self.owner || final_record.disks != self.disks {
            return Err(Error::internal(
                "disk ownership changed during termination inspection",
            ));
        }
        match &final_record.phase {
            GroupPhase::Reserved => Ok(true),
            GroupPhase::Starting | GroupPhase::FormattingStarting => Ok(false),
            GroupPhase::Running { process } | GroupPhase::Formatting { process } => {
                Ok(!capsid_host::process_is_live(process)?)
            }
            GroupPhase::Exited => Ok(true),
        }
    }
}

pub(crate) fn group_path(root: &StateRoot, owner: &Owner) -> PathBuf {
    // A retry can replace the supervisor while retaining its logical attempt.
    // Never overwrite the receipt referenced by that supervisor's old disks
    // before every disk has durably recorded the replacement owner.
    root.disk_lease_owners().join(format!(
        "{}-{}-{}.json",
        owner.attempt, owner.supervisor.pid, owner.supervisor.start_ticks
    ))
}

pub(crate) fn read_group(root: &StateRoot, owner: &Owner) -> Result<GroupRecord> {
    Ok(capsid_host::read_record(&group_path(root, owner))?)
}
