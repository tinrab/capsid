//! Exclusive writable-disk ownership across supervisor and controller loss.

use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Child, Command},
};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, InstanceId, ProcessIdentity, VolumeId},
    host, supervisor,
};

mod formatter;
pub(crate) use formatter::{authorize_formatter, preparation_terminated, recover_formatter};

/// Version 2 records formatter creation before VMM launch.
pub(crate) const GROUP_VERSION: u32 = 1;

/// A managed writable disk. Immutable application and runtime images are not leased.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Disk {
    /// The writable filesystem retained by one instance.
    Instance(InstanceId),
    /// A named local volume, including an exclusive read-only attachment.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    attempt: AttemptId,
    host_boot_id: String,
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
    fn available(&self, root: &Path, boot: &str, disk: Disk) -> io::Result<bool> {
        match self {
            Self::Available => Ok(true),
            Self::Removed => Ok(false),
            Self::Reserved { owner } => {
                if owner.host_boot_id != boot {
                    return Ok(true);
                }
                if host::process_is_live(&owner.supervisor)? {
                    return Ok(false);
                }
                let path = root
                    .join("disk-leases")
                    .join(format!("{}.json", disk.stem()));
                let final_record: Record = host::read_json(&path)?;
                if final_record.schema_version != 1 || final_record.disk != disk {
                    return Err(io::Error::other(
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
            Self::Starting { owner } => Ok(owner.host_boot_id != boot),
            Self::Running { owner, vmm } => {
                Ok(owner.host_boot_id != boot || !host::process_is_live(vmm)?)
            }
            Self::Grouped { owner } => {
                if owner.host_boot_id != boot {
                    return Ok(true);
                }
                let group = read_group(root, owner)?;
                if group.version != GROUP_VERSION
                    || group.owner != *owner
                    || !group.disks.contains(&disk)
                {
                    return Err(io::Error::other("disk group ownership identity mismatch"));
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

/// An exclusive claim held before formatting or attaching a writable disk.
/// Dropping the OS lock never erases a possibly surviving VMM's durable claim.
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
    /// Observe ownership without acquiring, releasing, or changing any claim.
    /// This snapshot is diagnostic; callers still acquire locks before disk I/O.
    pub(crate) fn ownership(root: &Path, disk: Disk) -> io::Result<crate::volume::Ownership> {
        use crate::volume::Ownership;

        let path = root
            .join("disk-leases")
            .join(format!("{}.json", disk.stem()));
        let record: Record = match host::read_json(&path) {
            Ok(record) => record,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Ownership::Available);
            }
            Err(error) => return Err(error),
        };
        if record.schema_version != 1 || record.disk != disk {
            return Err(io::Error::other(
                "disk ownership identity or version mismatch",
            ));
        }
        let boot = host::boot_id()?;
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
                if group.version != GROUP_VERSION
                    || group.owner != owner
                    || !group.disks.contains(&disk)
                {
                    return Err(io::Error::other("disk group ownership identity mismatch"));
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
            GroupPhase::Reserved if host::process_is_live(&owner.supervisor)? => {
                Ownership::Reserved { attempt }
            }
            GroupPhase::Starting => {
                if host::process_is_live(&owner.supervisor)? {
                    Ownership::Starting { attempt }
                } else {
                    Ownership::Uncertain { attempt }
                }
            }
            GroupPhase::FormattingStarting if host::process_is_live(&owner.supervisor)? => {
                Ownership::Starting { attempt }
            }
            GroupPhase::Formatting { .. } if host::process_is_live(&owner.supervisor)? => {
                Ownership::Reserved { attempt }
            }
            GroupPhase::Reserved
            | GroupPhase::FormattingStarting
            | GroupPhase::Formatting { .. } => Ownership::Uncertain { attempt },
            GroupPhase::Running { process } if host::process_is_live(&process)? => {
                Ownership::Running { attempt }
            }
            _ => Ownership::Available,
        })
    }

    /// Read termination proof for a management supervisor lost around spawn.
    /// The caller separately proves that this attempt's supervisor is dead.
    pub(crate) fn owner_terminated(
        root: &Path,
        disk: Disk,
        attempt: AttemptId,
    ) -> io::Result<bool> {
        let path = root
            .join("disk-leases")
            .join(format!("{}.json", disk.stem()));
        let record: Record = match host::read_json(&path) {
            Ok(record) => record,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if record.schema_version != 1 || record.disk != disk {
            return Err(io::Error::other(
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
                record.state.available(root, &host::boot_id()?, disk)
            }
            _ => Ok(false),
        }
    }
    fn locked(root: &Path, disk: Disk) -> io::Result<Self> {
        let directory = root.join("disk-leases");
        supervisor::private_directory(&directory)?;
        let stem = disk.stem();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(directory.join(format!("{stem}.lock")))?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("writable disk {} has an active ownership lock", disk.stem()),
            ),
            TryLockError::Error(error) => error,
        })?;
        let lock = DiskLock(lock);
        let path = directory.join(format!("{stem}.json"));
        let record = match host::read_json::<Record>(&path) {
            Ok(record) if record.schema_version == 1 && record.disk == disk => record,
            Ok(_) => return Err(io::Error::other("disk lease identity or version mismatch")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Record {
                schema_version: 1,
                disk,
                state: State::Available,
            },
            Err(error) => return Err(error),
        };
        Ok(Self {
            _lock: lock,
            path,
            record,
        })
    }

    /// Claim a disk for one VM attempt, before any writable-disk side effect.
    /// A lost launch result cannot be reclaimed until its host boot has ended.
    pub fn acquire(root: &Path, disk: Disk, attempt: AttemptId) -> io::Result<Self> {
        let mut lease = Self::locked(root, disk)?;
        if matches!(lease.record.state, State::Removed) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "disk was removed and cannot be attached again",
            ));
        }
        let boot = host::boot_id()?;
        if !lease.record.state.available(root, &boot, disk)? {
            return Err(busy(disk));
        }
        lease.save(State::Reserved {
            owner: Owner {
                attempt,
                host_boot_id: boot,
                supervisor: host::process_identity(std::process::id())?,
            },
        })?;
        Ok(lease)
    }

    fn save(&mut self, state: State) -> io::Result<()> {
        // Retain the stricter in-memory state if syncing its replacement fails.
        // Callers must stop on an error rather than starting external work.
        let record = Record {
            schema_version: 1,
            disk: self.record.disk,
            state,
        };
        host::atomic_json(&self.path, &record)?;
        self.record = record;
        Ok(())
    }

    /// Persist spawn intent, create the VMM, and bind ownership to its identity.
    /// If identity publication fails, kill and reap the child before returning.
    pub fn spawn(&mut self, command: &mut Command) -> io::Result<Child> {
        let State::Reserved { owner } = &self.record.state else {
            return Err(io::Error::other("disk lease is not reserved for launch"));
        };
        let owner = owner.clone();
        self.save(State::Starting {
            owner: owner.clone(),
        })?;
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                self.save(State::Reserved { owner })?;
                return Err(error);
            }
        };
        let result = host::process_identity(child.id())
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

    /// Release a reservation or a confirmed dead VMM. Inspection failures and
    /// the spawn window preserve ownership rather than authorizing a new writer.
    pub fn release(&mut self) -> io::Result<()> {
        match &self.record.state {
            State::Available | State::Reserved { .. } => {}
            State::Running { owner, vmm }
                if owner.host_boot_id != host::boot_id()? || !host::process_is_live(vmm)? => {}
            _ => return Err(busy(self.record.disk)),
        }
        self.save(State::Available)
    }

    /// Fence a disk permanently before deleting its files. The returned guard
    /// holds the same lock until deletion finishes. Repeated removal is allowed.
    /// Lock files and tombstones stay outside the removable instance directory.
    pub fn begin_removal(root: &Path, disk: Disk) -> io::Result<Self> {
        let mut lease = Self::locked(root, disk)?;
        if !matches!(lease.record.state, State::Removed) {
            if !lease
                .record
                .state
                .available(root, &host::boot_id()?, disk)?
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
    fn available(&self, root: &Path) -> io::Result<bool> {
        if matches!(self.phase, GroupPhase::Exited) {
            return Ok(true);
        }
        if host::process_is_live(&self.owner.supervisor)? {
            return match &self.phase {
                GroupPhase::Running { process } => Ok(!host::process_is_live(process)?),
                _ => Ok(false),
            };
        }
        // The dead sole writer cannot publish another phase. Never decide from
        // a receipt read before proving its death.
        let final_record = read_group(root, &self.owner)?;
        if final_record.version != GROUP_VERSION
            || final_record.owner != self.owner
            || final_record.disks != self.disks
        {
            return Err(io::Error::other(
                "disk ownership changed during termination inspection",
            ));
        }
        match &final_record.phase {
            GroupPhase::Reserved => Ok(true),
            GroupPhase::Starting | GroupPhase::FormattingStarting => Ok(false),
            GroupPhase::Running { process } | GroupPhase::Formatting { process } => {
                Ok(!host::process_is_live(process)?)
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

fn read_group(root: &Path, owner: &Owner) -> io::Result<GroupRecord> {
    match host::read_json(&group_path(root, owner)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // Receipts written before process-specific publication remain
            // valid until all their disks have acquired a subsequent owner.
            host::read_json(
                &root
                    .join("disk-leases/owners")
                    .join(format!("{}.json", owner.attempt)),
            )
        }
        result => result,
    }
}

/// Exclusive disk locks referring to one atomic process-creation receipt.
/// Every disk remains fenced if its supervisor dies while the child survives.
pub struct DiskClaims {
    leases: Vec<DiskLease>,
    path: PathBuf,
    record: GroupRecord,
}

impl DiskClaims {
    /// Format before VMM launch without dropping the shared ownership claim.
    /// The child waits for durable PID authorization before executing mkfs.
    pub(crate) fn format(&mut self, root: &Path, command: &mut Command) -> io::Result<()> {
        if !matches!(self.record.phase, GroupPhase::Reserved) {
            return Err(io::Error::other(
                "disk group is not reserved for formatting",
            ));
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        self.save(GroupPhase::FormattingStarting)?;
        crate::fault::checkpoint(
            root,
            "application_formatter_authorized",
            self.record.owner.attempt,
        )?;
        let mut child = match command.stdin(std::process::Stdio::piped()).spawn() {
            Ok(child) => child,
            Err(error) => {
                self.save(GroupPhase::Reserved)?;
                return Err(error);
            }
        };
        let execution = (|| -> io::Result<()> {
            crate::fault::checkpoint(
                root,
                "application_formatter_spawned",
                self.record.owner.attempt,
            )?;
            let process = match host::process_identity(child.id()) {
                Ok(process) => process,
                Err(_) if child.try_wait()?.is_some() => return Ok(()),
                Err(error) => return Err(error),
            };
            self.save(GroupPhase::Formatting { process })?;
            crate::fault::checkpoint(
                root,
                "application_formatter_recorded",
                self.record.owner.attempt,
            )?;
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "private disk formatting deadline expired",
                ));
            }
            use std::io::Write;
            child
                .stdin
                .take()
                .ok_or_else(|| io::Error::other("missing formatter authorization pipe"))?
                .write_all(b"G")?;
            let stop = root
                .join("attempts")
                .join(self.record.owner.attempt.to_string())
                .join("stop.json");
            loop {
                if std::time::Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "private disk formatting deadline expired",
                    ));
                }
                if child.try_wait()?.is_some() {
                    return Ok(());
                }
                if stop.try_exists()? {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "private disk formatting cancelled by stop request",
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        })();
        if child.try_wait()?.is_none() {
            child.kill()?;
        }
        let status = child.wait()?;
        self.save(GroupPhase::Reserved)?;
        execution?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "private disk formatter exited with {status}"
            )));
        }
        Ok(())
    }

    /// Claim the complete disk set before preparation. No child can be created
    /// while a partial set is held. Duplicate disks are rejected.
    pub fn acquire(root: &Path, mut disks: Vec<Disk>, attempt: AttemptId) -> io::Result<Self> {
        if disks.is_empty() {
            return Err(io::Error::other("a disk claim requires at least one disk"));
        }
        disks.sort_by_key(|disk| disk.stem());
        if disks.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(io::Error::other("a disk cannot be attached twice"));
        }
        let boot = host::boot_id()?;
        let mut leases = Vec::with_capacity(disks.len());
        for disk in &disks {
            let lease = DiskLease::locked(root, *disk)?;
            if matches!(lease.record.state, State::Removed) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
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
            supervisor: host::process_identity(std::process::id())?,
        };
        let path = group_path(root, &owner);
        supervisor::private_directory(
            path.parent()
                .ok_or_else(|| io::Error::other("disk owner has no directory"))?,
        )?;
        match host::read_json::<GroupRecord>(&path) {
            Ok(previous)
                if previous.version == GROUP_VERSION
                    && previous.owner == owner
                    && previous.disks == disks => {}
            Ok(_) => return Err(io::Error::other("attempt cannot change its owned disk set")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let record = GroupRecord {
            version: GROUP_VERSION,
            owner,
            disks,
            phase: GroupPhase::Reserved,
        };
        host::atomic_json(&path, &record)?;
        crate::fault::checkpoint(root, "disk_group_reserved", attempt)?;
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

    fn save(&mut self, phase: GroupPhase) -> io::Result<()> {
        let record = GroupRecord {
            version: GROUP_VERSION,
            owner: self.record.owner.clone(),
            disks: self.record.disks.clone(),
            phase,
        };
        host::atomic_json(&self.path, &record)?;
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

    /// Spawn exactly one child and atomically bind every disk to its identity.
    pub fn spawn(&mut self, command: &mut Command) -> io::Result<Child> {
        if !matches!(self.record.phase, GroupPhase::Reserved) {
            return Err(io::Error::other("disk group is not reserved for launch"));
        }
        self.save(GroupPhase::Starting)?;
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                self.save(GroupPhase::Reserved)?;
                return Err(error);
            }
        };
        let result = host::process_identity(child.id())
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

    /// Release all claims only after reservation cancellation or confirmed child
    /// termination. An unobserved spawn cannot be cancelled by parent death.
    pub fn release(&mut self) -> io::Result<()> {
        match &self.record.phase {
            GroupPhase::Reserved | GroupPhase::Exited => {}
            GroupPhase::Running { process } if !host::process_is_live(process)? => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "disk group child termination remains unconfirmed",
                ));
            }
        }
        self.save(GroupPhase::Exited)
    }
}

/// Remove a dead historical owner's receipts only after retiring every reference.
/// New owners never refer back to an old receipt after publishing their own.
pub(crate) fn collect_attempt(root: &Path, attempt: AttemptId) -> io::Result<()> {
    let directory = root.join("disk-leases/owners");
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let prefix = attempt.to_string();
    let boot = host::boot_id()?;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        if !name.to_string_lossy().starts_with(&prefix) {
            continue;
        }
        let path = entry.path();
        let group: GroupRecord = host::read_json(&path)?;
        if group.version != GROUP_VERSION
            || group.owner.attempt != attempt
            || (path != group_path(root, &group.owner)
                && path != directory.join(format!("{attempt}.json")))
        {
            return Err(io::Error::other("historical disk owner identity mismatch"));
        }
        if group.owner.host_boot_id == boot
            && (host::process_is_live(&group.owner.supervisor)? || !group.available(root)?)
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "historical disk owner is not terminated",
            ));
        }
        for disk in &group.disks {
            let record: Record = match host::read_json(
                &root
                    .join("disk-leases")
                    .join(format!("{}.json", disk.stem())),
            ) {
                Ok(record) => record,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if record.schema_version != 1 || record.disk != *disk {
                return Err(io::Error::other(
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
        File::open(&directory)?.sync_all()?;
    }
    File::open(&directory)?.sync_all()?;
    Ok(())
}

fn busy(disk: Disk) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        format!(
            "writable disk {} is owned by another VM or an uncertain launch",
            disk.stem()
        ),
    )
}

/// Persisted disk observations and independent orphan-group ownership.
pub(crate) struct RecoveryInventory {
    pub disks: Vec<(Disk, crate::volume::Ownership)>,
    pub unresolved_groups: Vec<AttemptId>,
}

/// Read every persisted disk and detect unresolved orphan group receipts.
pub(crate) fn recovery_inventory(root: &Path) -> io::Result<RecoveryInventory> {
    let mut disks = Vec::new();
    let mut groups = Vec::new();
    for path in crate::recovery::entries(&root.join("disk-leases"))? {
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        crate::recovery::regular(&path)?;
        let record: Record = host::read_json(&path)?;
        if path
            != root
                .join("disk-leases")
                .join(format!("{}.json", record.disk.stem()))
        {
            return Err(io::Error::other("disk receipt path and identity disagree"));
        }
        disks.push((record.disk, DiskLease::ownership(root, record.disk)?));
    }
    let boot = host::boot_id()?;
    for path in crate::recovery::entries(&root.join("disk-leases/owners"))? {
        crate::recovery::regular(&path)?;
        let group: GroupRecord = host::read_json(&path)?;
        if group.version != GROUP_VERSION
            || (path != group_path(root, &group.owner)
                && path
                    != root
                        .join("disk-leases/owners")
                        .join(format!("{}.json", group.owner.attempt)))
        {
            return Err(io::Error::other("disk group identity or version mismatch"));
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
