use std::path::PathBuf;

use capsid_error::{Error, Result};
use capsid_host::{ProcessOnBoot, StateRoot};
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

    pub(crate) supervisor: ProcessOnBoot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum State {
    Available,
    // The owner's group says what runs with the disk.
    Grouped { owner: Owner },
    Removed,
}

impl State {
    pub(crate) fn available(&self, root: &StateRoot, boot: &BootId, disk: Disk) -> Result<bool> {
        match self {
            Self::Available => Ok(true),
            Self::Removed => Ok(false),
            Self::Grouped { owner } => {
                if owner.supervisor.boot != *boot {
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

    // Who holds the disk: nobody, or the attempt whose group it is in.
    pub(crate) fn holder(&self, root: &StateRoot) -> Result<Holder> {
        match &self.state {
            State::Removed => Err(Error::not_found("the disk was removed")),
            State::Grouped { owner }
                if !self
                    .state
                    .available(root, &capsid_host::boot_id()?, self.disk)? =>
            {
                Ok(Holder::Attempt(owner.attempt))
            }
            State::Available | State::Grouped { .. } => Ok(Holder::Free),
        }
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

        if capsid_host::process_is_live(&self.owner.supervisor.process)? {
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
            GroupPhase::Reserved | GroupPhase::Exited => Ok(true),
            GroupPhase::Starting | GroupPhase::FormattingStarting => Ok(false),
            GroupPhase::Running { process } | GroupPhase::Formatting { process } => {
                Ok(!capsid_host::process_is_live(process)?)
            }
        }
    }
}

pub(crate) fn group_path(root: &StateRoot, owner: &Owner) -> PathBuf {
    // A retry can replace the supervisor while retaining its logical attempt.
    // Never overwrite the receipt referenced by that supervisor's old disks
    // before every disk has durably recorded the replacement owner.
    root.disk_lease_owners().join(format!(
        "{}-{}-{}.json",
        owner.attempt, owner.supervisor.process.pid, owner.supervisor.process.start_ticks
    ))
}

pub(crate) fn read_group(root: &StateRoot, owner: &Owner) -> Result<GroupRecord> {
    Ok(capsid_host::read_record(&group_path(root, owner))?)
}
