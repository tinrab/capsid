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

/// Version 2 records formatter creation before VMM launch.
pub(crate) const GROUP_VERSION: u32 = 2;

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
                if !matches!(group.version, 1 | 2)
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
                if !matches!(group.version, 1 | 2)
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
    fn locked(root: &Path, disk: Disk, claim: Option<AttemptId>) -> io::Result<Self> {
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
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                check_legacy(root, disk, claim)?;
                Record {
                    schema_version: 1,
                    disk,
                    state: State::Available,
                }
            }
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
        let mut lease = Self::locked(root, disk, Some(attempt))?;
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
        let mut lease = Self::locked(root, disk, None)?;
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
        if !matches!(final_record.version, 1 | 2)
            || final_record.owner != self.owner
            || final_record.disks != self.disks
        {
            return Err(io::Error::other(
                "disk ownership changed during termination inspection",
            ));
        }
        match &final_record.phase {
            GroupPhase::Reserved if final_record.version == 2 => Ok(true),
            GroupPhase::Reserved => legacy_formatter_finished(root, &self.owner),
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
            let lease = DiskLease::locked(root, *disk, Some(attempt))?;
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
                if matches!(previous.version, 1 | 2)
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
        if !matches!(group.version, 1 | 2)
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
                let mut lease = DiskLease::locked(root, *disk, None)?;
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

fn legacy_formatter_finished(root: &Path, owner: &Owner) -> io::Result<bool> {
    let path = root
        .join("attempts")
        .join(owner.attempt.to_string())
        .join("status.json");
    let snapshot = match host::read_json::<supervisor::Snapshot>(&path) {
        Ok(snapshot) => snapshot,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if snapshot.attempt != owner.attempt
        || snapshot.supervisor != owner.supervisor
        || snapshot.host_boot_id != owner.host_boot_id
    {
        return Err(io::Error::other(
            "legacy formatter ownership does not match its supervisor",
        ));
    }
    Ok(legacy_formatter_complete(&snapshot))
}

fn legacy_formatter_complete(snapshot: &supervisor::Snapshot) -> bool {
    matches!(
        snapshot.vmm,
        supervisor::VmmState::Starting | supervisor::VmmState::Running { .. }
    ) || matches!(
        snapshot.observed,
        crate::domain::ObservedState::Stopped { .. }
            | crate::domain::ObservedState::Failed {
                stage: crate::domain::StartupStage::Boot | crate::domain::StartupStage::Application,
                ..
            }
            | crate::domain::ObservedState::Pending {
                stage: crate::domain::StartupStage::Boot | crate::domain::StartupStage::Application,
                ..
            }
            | crate::domain::ObservedState::Running { .. }
    )
}

/// Refuse migration while an older supervisor may have an untracked formatter.
/// Check before updating either controller or worker database versions.
pub(crate) fn check_application_upgrade(root: &Path) -> io::Result<()> {
    let boot = host::boot_id()?;
    let refusal = || {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "an older application preparation has untracked formatter ownership; complete it with its original supervisor or restart the host before upgrading",
        )
    };
    let owners = root.join("disk-leases/owners");
    if owners.try_exists()? {
        for entry in fs::read_dir(owners)? {
            let path = entry?.path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let group: GroupRecord = host::read_json(&path)?;
            if group.version == 1
                && group.owner.host_boot_id == boot
                && matches!(group.phase, GroupPhase::Reserved)
                && !legacy_formatter_finished(root, &group.owner)?
            {
                return Err(refusal());
            }
        }
    }
    let attempts = match fs::read_dir(root.join("attempts")) {
        Ok(attempts) => attempts,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in attempts {
        let snapshot =
            match host::read_json::<supervisor::Snapshot>(&entry?.path().join("status.json")) {
                Ok(snapshot) => snapshot,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
        if snapshot.schema_version < 3
            && snapshot.host_boot_id == boot
            && !legacy_formatter_complete(&snapshot)
        {
            return Err(refusal());
        }
    }
    Ok(())
}

fn preparation_group(
    root: &Path,
    instance: InstanceId,
    snapshot: &supervisor::Snapshot,
) -> io::Result<Option<GroupRecord>> {
    let owner = Owner {
        attempt: snapshot.attempt,
        host_boot_id: snapshot.host_boot_id.clone(),
        supervisor: snapshot.supervisor.clone(),
    };
    let group = match read_group(root, &owner) {
        Ok(group) => group,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !matches!(group.version, 1 | 2)
        || group.owner != owner
        || !group.disks.contains(&Disk::Instance(instance))
    {
        return Err(io::Error::other(
            "application disk ownership identity mismatch",
        ));
    }
    Ok(Some(group))
}

/// Inspect the final sole-writer receipt after supervisor death and terminate
/// its recorded formatter. An unobserved spawn remains uncertain.
pub(crate) fn recover_formatter(
    root: &Path,
    instance: InstanceId,
    snapshot: &supervisor::Snapshot,
) -> io::Result<()> {
    if snapshot.host_boot_id != host::boot_id()? || host::process_is_live(&snapshot.supervisor)? {
        return Ok(());
    }
    if let Some(group) = preparation_group(root, instance, snapshot)?
        && let GroupPhase::Formatting { process } = &group.phase
    {
        host::terminate_process(process)?;
    }
    Ok(())
}

pub(crate) fn preparation_terminated(
    root: &Path,
    instance: InstanceId,
    snapshot: &supervisor::Snapshot,
) -> io::Result<bool> {
    if snapshot.host_boot_id != host::boot_id()? {
        return Ok(true);
    }
    if host::process_is_live(&snapshot.supervisor)? {
        return Ok(false);
    }
    if let Some(group) = preparation_group(root, instance, snapshot)? {
        return group.available(root);
    }
    if snapshot.schema_version < 3 {
        return Ok(legacy_formatter_complete(snapshot));
    }
    Ok(match snapshot.disk_claims {
        supervisor::DiskClaimState::Unclaimed => true,
        supervisor::DiskClaimState::Legacy => legacy_formatter_complete(snapshot),
        supervisor::DiskClaimState::Claimed => false,
    })
}

pub(crate) fn authorize_formatter(
    root: &Path,
    instance: InstanceId,
    attempt: AttemptId,
    supervisor: &ProcessIdentity,
) -> io::Result<()> {
    let owner = Owner {
        attempt,
        host_boot_id: host::boot_id()?,
        supervisor: supervisor.clone(),
    };
    let group = read_group(root, &owner)?;
    if group.version != 2
        || group.owner != owner
        || !group.disks.contains(&Disk::Instance(instance))
        || !matches!(&group.phase, GroupPhase::Formatting { process } if *process == host::process_identity(std::process::id())?)
    {
        return Err(io::Error::other(
            "formatter is not authorized by its disk ownership receipt",
        ));
    }
    Ok(())
}

fn check_legacy(root: &Path, disk: Disk, claim: Option<AttemptId>) -> io::Result<()> {
    let Disk::Instance(instance) = disk else {
        return Ok(());
    };
    let attempts = match fs::read_dir(root.join("attempts")) {
        Ok(attempts) => attempts,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let boot = host::boot_id()?;
    let current = host::process_identity(std::process::id())?;
    for attempt in attempts {
        let directory = attempt?.path();
        let config = match host::read_json::<supervisor::SupervisorConfig>(
            &directory.join("supervisor.json"),
        ) {
            Ok(config) => config,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if config.instance != instance {
            continue;
        }
        let snapshot: supervisor::Snapshot = host::read_json(&directory.join("status.json"))
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("cannot establish legacy disk ownership: {error}"),
                )
            })?;
        if snapshot.attempt != config.attempt
            || !matches!(
                snapshot.schema_version,
                1 | 2 | 4 | 5 | supervisor::SNAPSHOT_VERSION
            )
        {
            return Err(io::Error::other(
                "legacy disk ownership identity or version mismatch",
            ));
        }
        if snapshot.host_boot_id != boot {
            continue;
        }
        let own_claim = claim == Some(config.attempt)
            && snapshot.supervisor == current
            && snapshot.schema_version >= 3
            && matches!(snapshot.disk_claims, supervisor::DiskClaimState::Unclaimed);
        let available = own_claim
            || (!host::process_is_live(&snapshot.supervisor)?
                && match &snapshot.vmm {
                    supervisor::VmmState::Exited { .. } => {
                        preparation_terminated(root, instance, &snapshot)?
                    }
                    supervisor::VmmState::Running { process } => {
                        !host::process_is_live(process)?
                            && preparation_terminated(root, instance, &snapshot)?
                    }
                    supervisor::VmmState::NotStarted if snapshot.schema_version >= 2 => {
                        preparation_terminated(root, instance, &snapshot)?
                    }
                    _ => false,
                });
        if !available {
            return Err(busy(disk));
        }
    }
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
        if !matches!(group.version, 1 | 2)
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
mod tests {
    use super::*;

    fn departed_owner() -> io::Result<Owner> {
        Ok(Owner {
            attempt: AttemptId::new(),
            host_boot_id: host::boot_id()?,
            supervisor: ProcessIdentity {
                pid: std::process::id(),
                start_ticks: 0,
            },
        })
    }

    #[test]
    fn stale_reserved_group_cannot_hide_a_formatter_published_before_parent_death() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let owner = departed_owner()?;
        let disks = vec![Disk::Instance(InstanceId::new())];
        let stale = GroupRecord {
            version: 2,
            owner: owner.clone(),
            disks: disks.clone(),
            phase: GroupPhase::Reserved,
        };
        let path = group_path(root.path(), &owner);
        supervisor::private_directory(
            path.parent()
                .ok_or_else(|| io::Error::other("missing parent"))?,
        )?;
        host::atomic_json(
            &path,
            &GroupRecord {
                version: 2,
                owner,
                disks,
                phase: GroupPhase::Formatting {
                    process: host::process_identity(std::process::id())?,
                },
            },
        )?;
        assert!(!stale.available(root.path())?);
        Ok(())
    }

    #[test]
    fn stale_single_disk_reservation_cannot_hide_its_live_child() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Volume(VolumeId::new());
        let owner = departed_owner()?;
        let stale = State::Reserved {
            owner: owner.clone(),
        };
        supervisor::private_directory(&root.path().join("disk-leases"))?;
        host::atomic_json(
            &root
                .path()
                .join("disk-leases")
                .join(format!("{}.json", disk.stem())),
            &Record {
                schema_version: 1,
                disk,
                state: State::Running {
                    owner,
                    vmm: host::process_identity(std::process::id())?,
                },
            },
        )?;
        assert!(!stale.available(root.path(), &host::boot_id()?, disk)?);
        Ok(())
    }

    #[test]
    fn legacy_reserved_owner_blocks_upgrade_before_journal_mutation() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let node = root.path().join("node");
        supervisor::private_directory(&node)?;
        let owner = departed_owner()?;
        let path = group_path(node.as_path(), &owner);
        supervisor::private_directory(
            path.parent()
                .ok_or_else(|| io::Error::other("missing parent"))?,
        )?;
        let group = GroupRecord {
            version: 1,
            owner,
            disks: vec![Disk::Instance(InstanceId::new())],
            phase: GroupPhase::Reserved,
        };
        host::atomic_json(&path, &group)?;
        assert!(!group.available(node.as_path())?);
        let result = crate::worker::Worker::open(
            node.clone(),
            supervisor::RuntimeMode::DiagnosticUnjailed,
            crate::worker::DriverPaths {
                cell: "unused".into(),
                firecracker: "unused".into(),
                jailer: "unused".into(),
            },
        );
        assert!(
            matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "{:?}",
            result.as_ref().err()
        );
        assert!(!node.join("worker.db").exists());
        assert!(!node.join("controller.db").exists());
        Ok(())
    }

    #[test]
    fn missing_claimed_receipt_is_not_equivalent_to_never_authorizing_preparation() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let owner = departed_owner()?;
        let instance = InstanceId::new();
        let mut snapshot = supervisor::Snapshot {
            schema_version: supervisor::SNAPSHOT_VERSION,
            attempt: owner.attempt,
            host_boot_id: owner.host_boot_id,
            supervisor: owner.supervisor,
            vmm: supervisor::VmmState::NotStarted,
            disk_claims: supervisor::DiskClaimState::Claimed,
            observed: crate::domain::ObservedState::Pending {
                stage: crate::domain::StartupStage::Preparation,
                reason: None,
            },
        };
        assert!(!preparation_terminated(root.path(), instance, &snapshot)?);
        snapshot.disk_claims = supervisor::DiskClaimState::Unclaimed;
        assert!(preparation_terminated(root.path(), instance, &snapshot)?);
        Ok(())
    }

    #[test]
    fn historical_receipts_are_retired_without_erasing_a_new_live_owner() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Instance(InstanceId::new());
        let attempt = AttemptId::new();
        let mut old = DiskClaims::acquire(root.path(), vec![disk], attempt)?;
        old.release()?;
        // A live supervisor still pins the receipt even after child exit.
        assert!(collect_attempt(root.path(), attempt).is_err());
        let old_path = old.path.clone();
        let old_owner = old.record.owner.clone();
        old.record.owner.supervisor.start_ticks = 0;
        let dead_owner = old.record.owner.clone();
        let dead_path = group_path(root.path(), &dead_owner);
        host::atomic_json(&dead_path, &old.record)?;
        old.leases[0].save(State::Grouped {
            owner: dead_owner.clone(),
        })?;
        fs::remove_file(&old_path)?;
        drop(old);
        let next_attempt = AttemptId::new();
        let mut next = DiskClaims::acquire(root.path(), vec![disk], next_attempt)?;
        collect_attempt(root.path(), attempt)?;
        assert!(!dead_path.exists());
        assert!(next.path.exists());
        assert_ne!(next.record.owner, old_owner);
        assert!(
            matches!(DiskLease::ownership(root.path(), disk)?, crate::volume::Ownership::Reserved { attempt: id } if id == next_attempt)
        );
        next.release()?;
        Ok(())
    }

    #[test]
    fn historical_receipt_collection_clears_old_disk_references_before_unlinking() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let disk = Disk::Volume(VolumeId::new());
        let attempt = AttemptId::new();
        let mut old = DiskClaims::acquire(root.path(), vec![disk], attempt)?;
        old.release()?;
        let old_path = old.path.clone();
        old.record.owner.supervisor.start_ticks = 0;
        let path = group_path(root.path(), &old.record.owner);
        host::atomic_json(&path, &old.record)?;
        old.leases[0].save(State::Grouped {
            owner: old.record.owner.clone(),
        })?;
        fs::remove_file(old_path)?;
        drop(old);
        collect_attempt(root.path(), attempt)?;
        collect_attempt(root.path(), attempt)?;
        assert!(!path.exists());
        let mut next = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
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
    fn one_process_receipt_fences_every_disk_after_group_handles_are_lost() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disks = vec![
            Disk::Instance(InstanceId::new()),
            Disk::Volume(VolumeId::new()),
            Disk::Volume(VolumeId::new()),
        ];
        let attempt = AttemptId::new();
        let mut group = DiskClaims::acquire(root.path(), disks.clone(), attempt)?;
        let mut child = ChildGuard(group.spawn(&mut sleeping())?);
        assert!(group.release().is_err());
        let record: GroupRecord = host::read_json(&group.path)?;
        assert!(
            matches!(&record.phase, GroupPhase::Running { process } if process.pid == child.0.id())
        );
        assert_eq!(record.disks.len(), disks.len());
        drop(group);
        for disk in &disks {
            assert_eq!(
                DiskLease::ownership(root.path(), *disk)?,
                crate::volume::Ownership::Running { attempt }
            );
            assert!(DiskLease::acquire(root.path(), *disk, AttemptId::new()).is_err());
            assert!(DiskLease::begin_removal(root.path(), *disk).is_err());
            assert!(!DiskLease::owner_terminated(root.path(), *disk, attempt)?);
        }
        child.0.kill()?;
        child.0.wait()?;
        for disk in &disks {
            assert!(DiskLease::owner_terminated(root.path(), *disk, attempt)?);
            assert_eq!(
                DiskLease::ownership(root.path(), *disk)?,
                crate::volume::Ownership::Available
            );
        }
        let mut next = DiskClaims::acquire(root.path(), disks, AttemptId::new())?;
        next.release()?;
        Ok(())
    }

    #[test]
    fn a_failed_partial_group_claim_leaves_no_reservation_and_duplicate_disks_are_rejected()
    -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let private = Disk::Instance(InstanceId::new());
        let volume = Disk::Volume(VolumeId::new());
        let mut held = DiskLease::acquire(root.path(), volume, AttemptId::new())?;
        assert!(DiskClaims::acquire(root.path(), vec![private, volume], AttemptId::new()).is_err());
        let mut other = DiskLease::acquire(root.path(), private, AttemptId::new())?;
        other.release()?;
        drop(other);
        held.release()?;
        drop(held);
        assert!(DiskClaims::acquire(root.path(), vec![volume, volume], AttemptId::new()).is_err());
        let mut complete =
            DiskClaims::acquire(root.path(), vec![volume, private], AttemptId::new())?;
        complete.release()?;
        Ok(())
    }

    #[test]
    fn missing_or_inconsistent_shared_receipts_never_authorize_attachment() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Volume(VolumeId::new());
        let attempt = AttemptId::new();
        let mut group = DiskClaims::acquire(root.path(), vec![disk], attempt)?;
        group.release()?;
        let path = group.path.clone();
        drop(group);
        let mut record: GroupRecord = host::read_json(&path)?;
        record.disks.clear();
        host::atomic_json(&path, &record)?;
        assert!(DiskLease::acquire(root.path(), disk, AttemptId::new()).is_err());
        fs::remove_file(path)?;
        assert!(DiskLease::acquire(root.path(), disk, AttemptId::new()).is_err());
        Ok(())
    }

    #[test]
    fn replacement_parent_does_not_overwrite_old_receipts_before_rebinding_disks() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let disk = Disk::Volume(VolumeId::new());
        let attempt = AttemptId::new();
        let mut parent = ChildGuard(sleeping().spawn()?);
        let owner = Owner {
            attempt,
            host_boot_id: host::boot_id()?,
            supervisor: host::process_identity(parent.0.id())?,
        };
        let old_path = group_path(root.path(), &owner);
        supervisor::private_directory(
            old_path
                .parent()
                .ok_or_else(|| io::Error::other("no parent"))?,
        )?;
        let old = GroupRecord {
            version: 2,
            owner: owner.clone(),
            disks: vec![disk],
            phase: GroupPhase::Reserved,
        };
        host::atomic_json(&old_path, &old)?;
        let mut lease = DiskLease::locked(root.path(), disk, None)?;
        lease.save(State::Grouped { owner })?;
        drop(lease);
        parent.0.kill()?;
        parent.0.wait()?;
        // Simulate a replacement dying after publishing its new receipt but
        // before changing the member disk's reference to the preceding parent.
        let next = GroupRecord {
            version: 2,
            owner: Owner {
                attempt,
                host_boot_id: host::boot_id()?,
                supervisor: host::process_identity(std::process::id())?,
            },
            disks: vec![disk],
            phase: GroupPhase::Reserved,
        };
        let next_path = group_path(root.path(), &next.owner);
        assert_ne!(old_path, next_path);
        host::atomic_json(&next_path, &next)?;
        assert_eq!(
            DiskLease::ownership(root.path(), disk)?,
            crate::volume::Ownership::Available
        );
        let mut recovered = DiskClaims::acquire(root.path(), vec![disk], attempt)?;
        recovered.release()?;
        assert_eq!(host::read_json::<GroupRecord>(&old_path)?.owner, old.owner);
        Ok(())
    }

    #[test]
    fn legacy_shared_owner_receipts_remain_readable() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Volume(VolumeId::new());
        let attempt = AttemptId::new();
        let mut group = DiskClaims::acquire(root.path(), vec![disk], attempt)?;
        group.release()?;
        let path = group.path.clone();
        drop(group);
        fs::rename(
            path,
            root.path()
                .join("disk-leases/owners")
                .join(format!("{attempt}.json")),
        )?;
        let mut recovered = DiskClaims::acquire(root.path(), vec![disk], AttemptId::new())?;
        recovered.release()?;
        Ok(())
    }

    #[test]
    fn failed_group_spawn_can_release_but_unknown_spawn_fences_every_member() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disks = vec![
            Disk::Volume(VolumeId::new()),
            Disk::Instance(InstanceId::new()),
        ];
        let mut group = DiskClaims::acquire(root.path(), disks.clone(), AttemptId::new())?;
        assert!(
            group
                .spawn(&mut Command::new("/cell-missing-executable"))
                .is_err()
        );
        group.release()?;
        drop(group);
        let mut group = DiskClaims::acquire(root.path(), disks.clone(), AttemptId::new())?;
        group.save(GroupPhase::Starting)?;
        assert!(group.creation_uncertain());
        assert!(group.release().is_err());
        drop(group);
        for disk in disks {
            assert!(DiskLease::acquire(root.path(), disk, AttemptId::new()).is_err());
            assert!(DiskLease::begin_removal(root.path(), disk).is_err());
        }
        Ok(())
    }

    #[test]
    fn live_child_blocks_new_writers_and_removal_after_the_lease_handle_is_lost() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let disk = Disk::Instance(InstanceId::new());
        let mut lease = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        let mut child = ChildGuard(lease.spawn(&mut sleeping())?);
        assert!(lease.release().is_err());
        drop(lease);
        assert!(DiskLease::acquire(root.path(), disk, AttemptId::new()).is_err());
        assert!(DiskLease::begin_removal(root.path(), disk).is_err());
        child.0.kill()?;
        child.0.wait()?;
        let mut next = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        next.release()?;
        Ok(())
    }

    #[test]
    fn removal_is_repeatable_and_prevents_delayed_launches() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Instance(InstanceId::new());
        let mut first = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        assert!(DiskLease::acquire(root.path(), disk, AttemptId::new()).is_err());
        assert!(DiskLease::begin_removal(root.path(), disk).is_err());
        first.release()?;
        drop(first);
        drop(DiskLease::begin_removal(root.path(), disk)?);
        let error = DiskLease::acquire(root.path(), disk, AttemptId::new())
            .err()
            .ok_or_else(|| io::Error::other("removed disk was acquired"))?;
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        drop(DiskLease::begin_removal(root.path(), disk)?);
        Ok(())
    }

    #[test]
    fn uncertain_spawn_keeps_ownership_until_a_different_host_boot() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Instance(InstanceId::new());
        let mut lease = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        let State::Reserved { mut owner } = lease.record.state.clone() else {
            return Err(io::Error::other("missing reservation"));
        };
        lease.save(State::Starting {
            owner: owner.clone(),
        })?;
        assert!(lease.release().is_err());
        drop(lease);
        assert!(DiskLease::acquire(root.path(), disk, AttemptId::new()).is_err());
        assert!(DiskLease::begin_removal(root.path(), disk).is_err());
        // Only a changed kernel boot identity proves that an unobserved child
        // cannot still execute. A dead supervisor alone provides no such proof.
        owner.host_boot_id = "previous-kernel-boot".to_owned();
        let mut record = DiskLease::locked(root.path(), disk, None)?;
        record.save(State::Starting { owner })?;
        drop(record);
        let mut next = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        next.release()?;
        Ok(())
    }

    #[test]
    fn dead_reservation_owner_can_be_reclaimed_without_spawning_a_vm() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Instance(InstanceId::new());
        let mut owner_process = ChildGuard(sleeping().spawn()?);
        let mut lease = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        let State::Reserved { mut owner } = lease.record.state.clone() else {
            return Err(io::Error::other("missing reservation"));
        };
        owner.supervisor = host::process_identity(owner_process.0.id())?;
        let attempt = owner.attempt;
        lease.save(State::Starting {
            owner: owner.clone(),
        })?;
        assert_eq!(
            DiskLease::ownership(root.path(), disk)?,
            crate::volume::Ownership::Starting { attempt }
        );
        owner_process.0.kill()?;
        owner_process.0.wait()?;
        assert_eq!(
            DiskLease::ownership(root.path(), disk)?,
            crate::volume::Ownership::Uncertain { attempt }
        );
        // The uncertain observation itself cannot release the claim.
        assert!(DiskLease::begin_removal(root.path(), disk).is_err());
        lease.save(State::Reserved { owner })?;
        drop(lease);
        let mut next = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        next.release()?;
        Ok(())
    }

    #[test]
    fn failed_spawn_releases_without_claiming_an_unknown_vm() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::Instance(InstanceId::new());
        let mut lease = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        assert!(
            lease
                .spawn(&mut Command::new(root.path().join("no-vmm")))
                .is_err()
        );
        lease.release()?;
        drop(lease);
        let mut next = DiskLease::acquire(root.path(), disk, AttemptId::new())?;
        next.release()?;
        Ok(())
    }
}
