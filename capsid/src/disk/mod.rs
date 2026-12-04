mod backing;
mod formatter;

use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

pub(crate) use backing::{Ext4, allocate, mib, reserve};
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::{
    AttemptId, InstanceId, ProcessIdentity, VolumeId, time::BootId, versions, volume::Ownership,
};
pub(crate) use formatter::{preparation_terminated, recover_formatter, run as run_formatter};
use serde::{Deserialize, Serialize};

use capsid_error::{Error, Result};
use capsid_fault as fault;
use crate::recovery;

const FORMAT_TIMEOUT: Duration = Duration::from_secs(60);
const FORMAT_POLL_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Disk {
    Instance(InstanceId),

    Volume(VolumeId),
}

impl Disk {
    fn stem(self) -> String {
        match self {
            Self::Instance(id) => format!("instance-{id}"),
            Self::Volume(id) => format!("volume-{id}"),
        }
    }
}

fn holder(root: &Path, record: &Record) -> Result<Holder> {
    let boot = capsid_host::boot_id()?;
    if matches!(record.state, State::Removed) {
        return Err(Error::not_found("the disk was removed"));
    }

    if record.state.available(root, &boot, record.disk)? {
        return Ok(Holder::Free);
    }

    Ok(match &record.state {
        State::Running { owner, .. } | State::Grouped { owner } => Holder::Attempt(owner.attempt),
        _ => Holder::Changing,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Holder {
    Free,

    Attempt(AttemptId),

    Changing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    attempt: AttemptId,
    host_boot_id: BootId,
    supervisor: ProcessIdentity,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum State {
    Available,
    Reserved { owner: Owner },
    Starting { owner: Owner },
    Running { owner: Owner, vmm: ProcessIdentity },
    Grouped { owner: Owner },
    Removed,
}

impl State {
    fn available(&self, root: &Path, boot: &BootId, disk: Disk) -> Result<bool> {
        match self {
            Self::Available => Ok(true),
            Self::Removed => Ok(false),
            Self::Reserved { owner } => {
                if owner.host_boot_id != *boot {
                    return Ok(true);
                }

                if capsid_host::process_is_live(&owner.supervisor)? {
                    return Ok(false);
                }

                let path = root
                    .join("disk-leases")
                    .join(format!("{}.json", disk.stem()));
                let final_record: Record = capsid_host::read_json(&path)?;
                if final_record.schema_version != versions::DISK_RECORD || final_record.disk != disk
                {
                    return Err(Error::internal(
                        "disk lease changed identity during termination inspection",
                    ));
                }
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
            Self::Running { owner, vmm } => {
                Ok(owner.host_boot_id != *boot || !capsid_host::process_is_live(vmm)?)
            }
            Self::Grouped { owner } => {
                if owner.host_boot_id != *boot {
                    return Ok(true);
                }

                let group = read_group(root, owner)?;
                if group.version != versions::STATE_RECORD
                    || group.owner != *owner
                    || !group.disks.contains(&disk)
                {
                    return Err(Error::internal("disk group ownership identity mismatch"));
                }
                group.available(root)
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    schema_version: u32,
    disk: Disk,
    state: State,
}

pub struct DiskLease {
    _lock: DiskLock,
    path: PathBuf,
    record: Record,
}

struct DiskLock(File);

impl Drop for DiskLock {
    fn drop(&mut self) {
        // Concurrent fork/exec briefly inherits descriptors despite CLOEXEC.
        // Explicit unlock prevents those copies from extending this guard's
        // lock lifetime. The durable record still fences any surviving VMM.
        let _ = self.0.unlock();
    }
}

impl DiskLease {
    pub(crate) fn ownership(root: &Path, disk: Disk) -> Result<Ownership> {
        let path = root
            .join("disk-leases")
            .join(format!("{}.json", disk.stem()));
        let Some(record) = capsid_host::read_json_optional::<Record>(&path)? else {
            return Ok(Ownership::Available);
        };
        if record.schema_version != versions::DISK_RECORD || record.disk != disk {
            return Err(Error::internal(
                "disk ownership identity or version mismatch",
            ));
        }

        let boot = capsid_host::boot_id()?;
        let available = record.state.available(root, &boot, disk)?;
        let (owner, phase) = match record.state {
            State::Available => return Ok(Ownership::Available),
            State::Removed => return Ok(Ownership::Removed),
            State::Reserved { owner } => (owner, GroupPhase::Reserved),
            State::Starting { owner } => (owner, GroupPhase::Starting),
            State::Running { owner, vmm } => (owner, GroupPhase::Running { process: vmm }),
            State::Grouped { owner } => {
                if owner.host_boot_id != boot {
                    return Ok(Ownership::Available);
                }

                let group = read_group(root, &owner)?;
                if group.version != versions::STATE_RECORD
                    || group.owner != owner
                    || !group.disks.contains(&disk)
                {
                    return Err(Error::internal("disk group ownership identity mismatch"));
                }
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

    pub(crate) fn owner_terminated(root: &Path, disk: Disk, attempt: AttemptId) -> Result<bool> {
        let path = root
            .join("disk-leases")
            .join(format!("{}.json", disk.stem()));
        let Some(record): Option<Record> = capsid_host::read_json_optional(&path)? else {
            return Ok(false);
        };
        if record.schema_version != versions::DISK_RECORD || record.disk != disk {
            return Err(Error::internal(
                "disk ownership proof identity or version mismatch",
            ));
        }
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

    // Who holds the disk while this lease's lock is held: nobody, a live
    // attempt that runs with it, or something starting or stopping.
    pub(crate) fn holder(&self, root: &Path) -> Result<Holder> {
        holder(root, &self.record)
    }

    // The holder of a disk whose lock another process has, such as the
    // supervisor of a running VM, read from its record.
    pub(crate) fn observe(root: &Path, disk: Disk) -> Result<Holder> {
        let path = root
            .join("disk-leases")
            .join(format!("{}.json", disk.stem()));
        let Some(record) = capsid_host::read_json_optional::<Record>(&path)? else {
            return Ok(Holder::Changing);
        };
        if record.disk != disk {
            return Err(Error::internal("disk lease identity mismatch"));
        }

        Ok(match holder(root, &record)? {
            // A free disk whose lock is held is being claimed or released.
            Holder::Free => Holder::Changing,
            holder => holder,
        })
    }

    pub(crate) fn locked(root: &Path, disk: Disk) -> Result<Self> {
        let directory = root.join("disk-leases");
        capsid_host::private_directory(&directory)?;
        let stem = disk.stem();
        let lock = capsid_host::try_lock_file(&directory.join(format!("{stem}.lock")))?
            .ok_or_else(|| {
                Error::busy(format!("writable disk {stem} has an active ownership lock"))
            })?;
        let lock = DiskLock(lock);
        let path = directory.join(format!("{stem}.json"));
        let record = match capsid_host::read_json_optional::<Record>(&path)? {
            Some(record) if record.schema_version == 1 && record.disk == disk => record,
            Some(_) => return Err(Error::internal("disk lease identity or version mismatch")),
            None => Record {
                schema_version: versions::DISK_RECORD,
                disk,
                state: State::Available,
            },
        };
        Ok(Self {
            _lock: lock,
            path,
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
                supervisor: capsid_host::process_identity(std::process::id())?,
            },
        })?;
        Ok(lease)
    }

    fn save(&mut self, state: State) -> Result<()> {
        // Retain the stricter in-memory state if syncing its replacement fails.
        // Callers must stop on an error rather than starting external work.
        let record = Record {
            schema_version: versions::DISK_RECORD,
            disk: self.record.disk,
            state,
        };
        capsid_host::atomic_json(&self.path, &record)?;
        self.record = record;
        Ok(())
    }

    pub fn spawn(&mut self, command: &mut Command) -> Result<Child> {
        let State::Reserved { owner } = &self.record.state else {
            return Err(Error::internal("disk lease is not reserved for launch"));
        };
        let owner = owner.clone();
        self.save(State::Starting {
            owner: owner.clone(),
        })?;
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                self.save(State::Reserved { owner })?;
                return Err(error.into());
            }
        };
        let result = capsid_host::process_identity(child.id())
            .map_err(Error::from)
            .and_then(|vmm| self.save(State::Running { owner, vmm }));
        if let Err(error) = result {
            // A dead short-lived child can disappear before /proc inspection.
            // Waiting, rather than an inspection failure, proves termination.
            if child.try_wait()?.is_some() {
                self.save(State::Available)?;
                return Ok(child);
            }

            child.kill()?;
            child.wait()?;
            self.save(State::Available)?;
            return Err(error);
        }
        Ok(child)
    }

    pub fn release(&mut self) -> Result<()> {
        match &self.record.state {
            State::Available | State::Reserved { .. } => {}
            State::Running { owner, vmm }
                if owner.host_boot_id != capsid_host::boot_id()?
                    || !capsid_host::process_is_live(vmm)? => {}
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

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum GroupPhase {
    Reserved,
    FormattingStarting,
    Formatting { process: ProcessIdentity },
    Starting,
    Running { process: ProcessIdentity },
    Exited,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupRecord {
    version: u32,
    owner: Owner,
    disks: Vec<Disk>,
    phase: GroupPhase,
}

impl GroupRecord {
    fn available(&self, root: &Path) -> Result<bool> {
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
        if final_record.version != versions::STATE_RECORD
            || final_record.owner != self.owner
            || final_record.disks != self.disks
        {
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

fn group_path(root: &Path, owner: &Owner) -> PathBuf {
    // A retry can replace the supervisor while retaining its logical attempt.
    // Never overwrite the receipt referenced by that supervisor's old disks
    // before every disk has durably recorded the replacement owner.
    root.join("disk-leases/owners").join(format!(
        "{}-{}-{}.json",
        owner.attempt, owner.supervisor.pid, owner.supervisor.start_ticks
    ))
}

fn read_group(root: &Path, owner: &Owner) -> Result<GroupRecord> {
    if let Some(record) = capsid_host::read_json_optional(&group_path(root, owner))? {
        return Ok(record);
    }
    // Receipts written before process-specific publication remain
    // valid until all their disks have acquired a subsequent owner.
    Ok(capsid_host::read_json(
        &root
            .join("disk-leases/owners")
            .join(format!("{}.json", owner.attempt)),
    )?)
}

pub struct DiskClaims {
    leases: Vec<DiskLease>,
    path: PathBuf,
    record: GroupRecord,
}

impl DiskClaims {
    pub(crate) fn format(&mut self, root: &Path, command: &mut Command) -> Result<()> {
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
            capsid_host::poll_until(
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
            supervisor: capsid_host::process_identity(std::process::id())?,
        };
        let path = group_path(root, &owner);
        capsid_host::private_directory(
            path.parent()
                .ok_or_else(|| Error::internal("disk owner has no directory"))?,
        )?;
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
                let _ = claims.save(GroupPhase::Exited);
                return Err(error);
            }
        }
        Ok(claims)
    }

    fn save(&mut self, phase: GroupPhase) -> Result<()> {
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

    pub(crate) fn creation_uncertain(&self) -> bool {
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

        self.save(GroupPhase::Starting)?;
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                self.save(GroupPhase::Reserved)?;
                return Err(error.into());
            }
        };
        let result = capsid_host::process_identity(child.id())
            .map_err(Error::from)
            .and_then(|process| self.save(GroupPhase::Running { process }));
        if let Err(error) = result {
            if child.try_wait()?.is_some() {
                self.save(GroupPhase::Exited)?;
                return Ok(child);
            }

            child.kill()?;
            child.wait()?;
            self.save(GroupPhase::Exited)?;
            return Err(error);
        }
        Ok(child)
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

pub(crate) fn collect_attempt(root: &Path, attempt: AttemptId) -> Result<()> {
    let directory = root.join("disk-leases/owners");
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
            || (path != group_path(root, &group.owner)
                && path != directory.join(format!("{attempt}.json")))
        {
            return Err(Error::internal("historical disk owner identity mismatch"));
        }

        if group.owner.host_boot_id == boot
            && (capsid_host::process_is_live(&group.owner.supervisor)? || !group.available(root)?)
        {
            return Err(Error::busy("historical disk owner is not terminated"));
        }

        for disk in &group.disks {
            let Some(record): Option<Record> = capsid_host::read_json_optional(
                &root
                    .join("disk-leases")
                    .join(format!("{}.json", disk.stem())),
            )?
            else {
                continue;
            };
            if record.schema_version != versions::DISK_RECORD || record.disk != *disk {
                return Err(Error::internal(
                    "historical disk reference identity mismatch",
                ));
            }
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

fn busy(disk: Disk) -> Error {
    Error::busy(format!(
        "writable disk {} is owned by another VM or an uncertain launch",
        disk.stem()
    ))
}

pub(crate) struct RecoveryInventory {
    pub disks: Vec<(Disk, Ownership)>,
    pub unresolved_groups: Vec<AttemptId>,
}

pub(crate) fn recovery_inventory(root: &Path) -> Result<RecoveryInventory> {
    let mut disks = Vec::new();
    let mut groups = Vec::new();
    for path in recovery::entries(&root.join("disk-leases"))? {
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }

        recovery::regular(&path)?;
        let record: Record = capsid_host::read_json(&path)?;
        if path
            != root
                .join("disk-leases")
                .join(format!("{}.json", record.disk.stem()))
        {
            return Err(Error::internal("disk receipt path and identity disagree"));
        }

        disks.push((record.disk, DiskLease::ownership(root, record.disk)?));
    }

    let boot = capsid_host::boot_id()?;
    for path in recovery::entries(&root.join("disk-leases/owners"))? {
        recovery::regular(&path)?;
        let group: GroupRecord = capsid_host::read_json(&path)?;
        if group.version != versions::STATE_RECORD
            || (path != group_path(root, &group.owner)
                && path
                    != root
                        .join("disk-leases/owners")
                        .join(format!("{}.json", group.owner.attempt)))
        {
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

#[cfg(test)]
mod tests;
