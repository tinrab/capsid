//! Durable startup fence for offline state restoration.

use std::{fs, io, path::Path};

/// Refuse normal startup while an operator's whole-node restore is incomplete.
///
/// Presence is sufficient, including an empty file, directory, or dangling
/// symlink. The restore procedure removes the fence only after checking copied
/// content and surviving worker ownership. This check must precede opening any
/// state database or launching reconciliation.
pub(crate) fn check(root: &Path) -> io::Result<()> {
    match fs::symlink_metadata(root.join("recovery.json")) {
        Ok(_) => Err(io::Error::other(
            "state recovery is incomplete: verify restored content and worker ownership before removing recovery.json",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::Read,
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    },
    path::PathBuf,
};

use rusqlite::{Connection, OpenFlags};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    domain::{
        Attempt, AttemptId, CleanupState, Instance, InstanceId, PreparationId, ProcessIdentity,
        VolumeId, WorkerRecord, WorkloadId,
    },
    host,
    preparation::Preparation,
    volume::{Ownership, Volume},
};

mod remote;
pub use remote::{RemoteInstance, RemoteVolume};

/// Offline inventory response format, including enrolled-worker dependencies.
pub const INVENTORY_VERSION: u32 = 3;

fn controller_attempts(
    root: &Path,
) -> io::Result<(u32, HashMap<AttemptId, crate::domain::InstanceId>)> {
    let (schema, history): (_, Vec<Attempt>) = records(
        &root.join("controller.db"),
        crate::store::CONTROLLER_SCHEMA_VERSION,
        "SELECT id,record FROM attempt_history",
    )?;
    let (_, instances): (_, Vec<Instance>) = records(
        &root.join("controller.db"),
        crate::store::CONTROLLER_SCHEMA_VERSION,
        "SELECT id,record FROM instances",
    )?;
    let mut attempts: HashMap<_, _> = history
        .into_iter()
        .map(|attempt| (attempt.id, attempt.instance))
        .collect();
    for instance in instances {
        if let Some(previous) = attempts.insert(instance.attempt, instance.id)
            && previous != instance.id
        {
            return Err(io::Error::other(
                "attempt history and current instance ownership disagree",
            ));
        }
    }
    Ok((schema, attempts))
}

/// Run under the daemon lock after journal initialization, before reconciliation.
/// An unrecognized execution record cannot become permission to schedule work.
pub(crate) fn check_worker_history(root: &Path) -> io::Result<()> {
    match fs::symlink_metadata(root.join("worker.db")) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    let (_, attempts) = controller_attempts(root)?;
    let (_, workers): (_, Vec<WorkerRecord>) = records(
        &root.join("worker.db"),
        crate::store::WORKER_SCHEMA_VERSION,
        "SELECT id,record FROM attempts",
    )?;
    for worker in workers {
        if worker.cleanup != CleanupState::ResourcesRemoved
            && attempts.get(&worker.attempt) != Some(&worker.instance)
        {
            return Err(io::Error::other(format!(
                "unrecognized worker attempt {} for instance {}; inspect recovery ownership before starting the node",
                worker.attempt, worker.instance
            )));
        }
    }
    Ok(())
}

/// A reason the stopped node's execution inventory is not yet quiescent.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Blocker {
    /// Remote provisioning, failure cleanup, or deletion lacks completion proof.
    RemoteVolume {
        /// Enrolled worker owning the allocation.
        node: crate::domain::NodeId,
        /// Named storage identity.
        volume: VolumeId,
        /// Immutable provisioning attempt.
        attempt: AttemptId,
    },
    /// An enrolled worker has not proved the requested execution is quiescent.
    RemoteExecution {
        /// Worker retaining execution ownership.
        node: crate::domain::NodeId,
        /// Application instance.
        instance: InstanceId,
        /// Current execution attempt.
        attempt: AttemptId,
    },
    /// A remote helper or its retained transfer resources remain unreleased.
    RemoteManagement {
        /// Worker owning the helper.
        node: crate::domain::NodeId,
        /// Application whose files are being managed.
        instance: InstanceId,
        /// Independent helper attempt.
        attempt: AttemptId,
    },
    /// A historical collection grant has not been acknowledged by the worker.
    RemoteHistory {
        /// Worker retaining historical resources.
        node: crate::domain::NodeId,
        /// Parent application.
        instance: InstanceId,
        /// Historical attempt being collected.
        attempt: AttemptId,
    },
    /// A process still references this node's canonical state path.
    Process {
        /// PID protected against reuse by its start time.
        identity: ProcessIdentity,
    },
    /// A block disk remains claimed or has unresolved spawn ownership.
    Disk {
        /// Disk identity.
        disk: crate::disk::Disk,
        /// Existing authoritative ownership observation.
        ownership: Ownership,
    },
    /// A group receipt protects execution independently of individual disk records.
    DiskGroup {
        /// Owning attempt.
        attempt: AttemptId,
    },
    /// A builder guard cannot establish terminated descendants.
    Preparation {
        /// Builder identity.
        id: PreparationId,
        /// Specific ownership diagnostic.
        reason: String,
    },
    /// The catalog still requires preparation or resource cleanup.
    PendingPreparation {
        /// Catalog identity.
        id: PreparationId,
    },
    /// A worker has not committed termination and cleanup proof.
    PendingAttempt {
        /// Application instance.
        instance: InstanceId,
        /// Worker attempt.
        attempt: AttemptId,
    },
    /// File-management resources have not been released after termination.
    Management {
        /// File-management attempt.
        attempt: AttemptId,
    },
    /// A native publisher still owns its listener or spawn lock.
    Publisher {
        /// Declarative service.
        workload: WorkloadId,
    },
    /// Volume provisioning or cleanup retains owned work.
    Volume {
        /// Named block volume.
        id: VolumeId,
    },
    /// A surviving worker record is absent from the controller's attempt history.
    UnrecognizedAttempt {
        /// Owning instance.
        instance: InstanceId,
        /// Unreconciled worker attempt.
        attempt: AttemptId,
    },
}

/// Read-only execution inventory while normal controller ownership is excluded.
/// Content checksums and application-consistent snapshot verification remain separate.
#[derive(Debug, Serialize)]
pub struct Inventory {
    /// Inventory response format.
    pub schema_version: u32,
    /// Canonical node path inspected on this host.
    pub state_dir: PathBuf,
    /// Kernel boot identity used for persisted process observations.
    pub host_boot_id: String,
    /// Whether a durable recovery entry currently fences normal startup.
    pub fenced: bool,
    /// Controller format read without migrating it.
    pub controller_schema: u32,
    /// Worker format read without migrating it.
    pub worker_schema: u32,
    /// Quiescent execution and consistent worker history, not permission to discard a fence.
    pub quiescent: bool,
    /// Number of persisted block-disk records inspected.
    pub disks: usize,
    /// Remote dependencies are not included in this node's local disk count.
    pub remote_instances: Vec<RemoteInstance>,
    /// Retained named storage on workers, including unattached ready volumes.
    pub remote_volumes: Vec<RemoteVolume>,
    /// Reasons execution or metadata reconciliation remains incomplete.
    pub blockers: Vec<Blocker>,
}

/// Inspect a local offline node without launching, stopping, or reconciling workers.
/// Holds the existing daemon-lock inode for the complete observation.
pub fn inspect(root: &Path) -> io::Result<Inventory> {
    let root = fs::canonicalize(root)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(root.join("daemon.lock"))?;
    lock.try_lock().map_err(|error| {
        io::Error::other(format!(
            "another daemon or recovery operation owns this node: {error}"
        ))
    })?;
    let (controller_schema, attempts) = controller_attempts(&root)?;
    let (worker_schema, workers): (_, Vec<WorkerRecord>) = records(
        &root.join("worker.db"),
        crate::store::WORKER_SCHEMA_VERSION,
        "SELECT id,record FROM attempts",
    )?;
    let (_, preparations): (_, Vec<Preparation>) = records(
        &root.join("images.db"),
        2,
        "SELECT id,record FROM preparations",
    )?;
    let mut blockers = Vec::new();
    let remote_instances = remote::inspect(&root, controller_schema, &mut blockers)?;
    let boot = host::boot_id()?;
    for worker in workers {
        if worker.cleanup != CleanupState::ResourcesRemoved
            && attempts.get(&worker.attempt) != Some(&worker.instance)
        {
            blockers.push(Blocker::UnrecognizedAttempt {
                instance: worker.instance,
                attempt: worker.attempt,
            });
        }
        if worker.cleanup == CleanupState::Pending {
            blockers.push(Blocker::PendingAttempt {
                instance: worker.instance,
                attempt: worker.attempt,
            });
            if let Some(identity) = worker.supervisor
                && worker.host_boot_id == boot
                && host::process_is_live(&identity)?
            {
                blockers.push(Blocker::Process { identity });
            }
        }
    }
    let crate::disk::RecoveryInventory {
        disks,
        unresolved_groups: groups,
    } = crate::disk::recovery_inventory(&root)?;
    let disk_count = disks.len();
    for (disk, ownership) in disks {
        if !matches!(ownership, Ownership::Available | Ownership::Removed) {
            blockers.push(Blocker::Disk { disk, ownership });
        }
    }
    blockers.extend(
        groups
            .into_iter()
            .map(|attempt| Blocker::DiskGroup { attempt }),
    );
    blockers.extend(
        crate::preparation::recovery_blockers(&root)?
            .into_iter()
            .map(|(id, reason)| Blocker::Preparation { id, reason }),
    );
    blockers.extend(
        preparations
            .into_iter()
            .filter(|job| job.cleanup != CleanupState::ResourcesRemoved)
            .map(|job| Blocker::PendingPreparation { id: job.id }),
    );
    blockers.extend(
        crate::management::recovery_blockers(&root)?
            .into_iter()
            .map(|attempt| Blocker::Management { attempt }),
    );
    for directory in entries(&root.join("publishers"))? {
        let workload = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("invalid publisher directory"))?
            .parse::<WorkloadId>()
            .map_err(io::Error::other)?;
        if !crate::publication::stopped(&root, workload)? {
            blockers.push(Blocker::Publisher { workload });
        }
    }
    let (_, volumes): (_, Vec<Volume>) = records(
        &root.join("controller.db"),
        crate::store::CONTROLLER_SCHEMA_VERSION,
        "SELECT id,record FROM volumes",
    )?;
    let volume_ids: std::collections::HashSet<_> = volumes
        .iter()
        .filter(|volume| volume.worker.is_none())
        .map(|volume| volume.id)
        .collect();
    let mut remote_volumes = Vec::new();
    for volume in volumes {
        if let Some(node) = volume.worker {
            if controller_schema < 33 {
                return Err(io::Error::other(
                    "remote volume ownership requires controller schema 33 or newer",
                ));
            }
            if volume.state != crate::volume::VolumeState::Removed {
                if volume.state != crate::volume::VolumeState::Ready {
                    blockers.push(Blocker::RemoteVolume {
                        node,
                        volume: volume.id,
                        attempt: volume.attempt,
                    });
                }
                remote_volumes.push(RemoteVolume {
                    node,
                    volume: volume.id,
                    attempt: volume.attempt,
                    state: volume.state,
                });
            }
        } else if crate::volume_jobs::reserves_resources(&root, &volume)? {
            blockers.push(Blocker::Volume { id: volume.id });
        }
    }
    for directory in entries(&root.join("volumes"))? {
        let id = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("invalid volume directory"))?
            .parse::<VolumeId>()
            .map_err(io::Error::other)?;
        if !volume_ids.contains(&id) {
            blockers.push(Blocker::Volume { id });
        }
    }
    blockers.extend(
        processes(&root)?
            .into_iter()
            .map(|identity| Blocker::Process { identity }),
    );
    let fenced = match fs::symlink_metadata(root.join("recovery.json")) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error),
    };
    Ok(Inventory {
        schema_version: INVENTORY_VERSION,
        state_dir: root,
        host_boot_id: host::boot_id()?,
        fenced,
        controller_schema,
        worker_schema,
        quiescent: blockers.is_empty(),
        disks: disk_count,
        remote_instances,
        remote_volumes,
        blockers,
    })
}

pub(crate) fn regular(path: &Path) -> io::Result<()> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::other(format!(
            "recovery metadata is not a regular file: {}",
            path.display()
        )));
    }
    Ok(())
}

pub(crate) fn entries(path: &Path) -> io::Result<Vec<PathBuf>> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
        Ok(metadata) if !metadata.is_dir() => {
            return Err(io::Error::other(
                "recovery metadata directory is not a directory",
            ));
        }
        Ok(_) => {}
    }
    let mut paths = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<Vec<_>>>()?;
    paths.sort();
    Ok(paths)
}

trait RecordKey {
    fn key(&self) -> String;
}
impl RecordKey for Instance {
    fn key(&self) -> String {
        self.id.to_string()
    }
}
impl RecordKey for Attempt {
    fn key(&self) -> String {
        self.id.to_string()
    }
}
impl RecordKey for WorkerRecord {
    fn key(&self) -> String {
        self.attempt.to_string()
    }
}
impl RecordKey for Volume {
    fn key(&self) -> String {
        self.id.to_string()
    }
}
impl RecordKey for Preparation {
    fn key(&self) -> String {
        self.id.to_string()
    }
}

fn records<T: DeserializeOwned + RecordKey>(
    path: &Path,
    maximum: u32,
    sql: &str,
) -> io::Result<(u32, Vec<T>)> {
    regular(path)?;
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    let version: u32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(io::Error::other)?;
    if version == 0 || version > maximum {
        return Err(io::Error::other(format!(
            "unsupported recovery database schema {version}: {}",
            path.display()
        )));
    }
    let mut query = connection.prepare(sql).map_err(io::Error::other)?;
    let values = query
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(io::Error::other)?;
    let mut records = Vec::new();
    for value in values {
        let (id, bytes) = value.map_err(io::Error::other)?;
        let record: T = serde_json::from_str(&bytes).map_err(io::Error::other)?;
        if record.key() != id {
            return Err(io::Error::other(
                "recovery row identity does not match its primary key",
            ));
        }
        records.push(record);
    }
    Ok((version, records))
}

fn processes(root: &Path) -> io::Result<Vec<ProcessIdentity>> {
    let mut processes = Vec::new();
    let uid = rustix::process::getuid().as_raw();
    for entry in fs::read_dir("/proc")? {
        let entry = entry?;
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == std::process::id() {
            continue;
        }
        let Some(identity) = (match host::inspect_process(pid) {
            Ok(identity) => identity,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }) else {
            continue;
        };
        let mut bytes = Vec::new();
        match File::open(entry.path().join("cmdline"))
            .and_then(|file| file.take(8 * 1024 * 1024 + 1).read_to_end(&mut bytes))
        {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error)
                if error.kind() == io::ErrorKind::PermissionDenied
                    && entry.metadata()?.uid() != uid =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
        if bytes.len() > 8 * 1024 * 1024 {
            return Err(io::Error::other(
                "process arguments exceed recovery inspection limit",
            ));
        }
        if bytes.split(|byte| *byte == 0).any(|arg| {
            let path = Path::new(std::ffi::OsStr::from_bytes(arg));
            path.is_absolute() && path.starts_with(root)
        }) {
            match host::inspect_process(pid) {
                Ok(Some(current)) if current == identity => processes.push(identity),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    processes.sort_by_key(|identity| identity.pid);
    Ok(processes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absence_allows_startup_without_creating_state() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        check(root.path())?;
        assert_eq!(fs::read_dir(root.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn every_existing_fence_blocks_without_parsing_it() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("recovery.json");
        for bytes in [b"".as_slice(), b"partial", b"{\"schema_version\":999}"] {
            fs::write(&path, bytes)?;
            assert!(check(root.path()).is_err());
            assert_eq!(fs::read(&path)?, bytes);
        }
        fs::remove_file(&path)?;
        fs::create_dir(&path)?;
        assert!(check(root.path()).is_err());
        Ok(())
    }

    #[test]
    fn dangling_fence_cannot_bypass_recovery() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        std::os::unix::fs::symlink("missing", root.path().join("recovery.json"))?;
        assert!(check(root.path()).is_err());
        Ok(())
    }
    pub(super) fn node() -> io::Result<tempfile::TempDir> {
        let root = tempfile::tempdir()?;
        fs::write(root.path().join("daemon.lock"), b"")?;
        crate::store::ControllerStore::open(&root.path().join("controller.db"))
            .map_err(io::Error::other)?;
        crate::store::WorkerJournal::open(&root.path().join("worker.db"))
            .map_err(io::Error::other)?;
        let images = Connection::open(root.path().join("images.db")).map_err(io::Error::other)?;
        images.execute_batch("CREATE TABLE preparations(id TEXT PRIMARY KEY,record TEXT NOT NULL); PRAGMA user_version=2;").map_err(io::Error::other)?;
        Ok(root)
    }

    #[test]
    fn inventory_preserves_the_fence_and_rejects_an_active_daemon_lock() -> io::Result<()> {
        let root = node()?;
        fs::write(root.path().join("recovery.json"), b"partial")?;
        let report = inspect(root.path())?;
        assert!(report.quiescent && report.fenced);
        assert_eq!(fs::read(root.path().join("recovery.json"))?, b"partial");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.path().join("daemon.lock"))?;
        lock.try_lock().map_err(io::Error::other)?;
        assert!(inspect(root.path()).is_err());
        Ok(())
    }

    #[test]
    fn controller_rollback_cannot_hide_a_completed_worker_attempt() -> io::Result<()> {
        let root = node()?;
        let record = WorkerRecord {
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
            host_boot_id: host::boot_id()?,
            supervisor: None,
            observed: crate::domain::ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        };
        let mut worker = crate::store::WorkerJournal::open(&root.path().join("worker.db"))
            .map_err(io::Error::other)?;
        worker.save(&record).map_err(io::Error::other)?;
        let database_before = fs::read(root.path().join("worker.db"))?;
        let wal_before = fs::read(root.path().join("worker.db-wal"))?;
        assert!(check_worker_history(root.path()).is_err());
        let report = inspect(root.path())?;
        assert!(!report.quiescent);
        assert!(report.blockers.iter().any(|blocker| matches!(blocker, Blocker::UnrecognizedAttempt { attempt, .. } if *attempt == record.attempt)));
        assert_eq!(fs::read(root.path().join("worker.db"))?, database_before);
        assert_eq!(fs::read(root.path().join("worker.db-wal"))?, wal_before);
        Ok(())
    }

    #[test]
    fn inventory_never_terminates_a_worker_after_its_guard_dies() -> io::Result<()> {
        let root = node()?;
        let mut worker = std::process::Command::new("sleep").arg("60").spawn()?;
        let result = (|| {
            let id = PreparationId::new();
            let directory = root.path().join("preparations").join(id.to_string());
            fs::create_dir_all(&directory)?;
            let mut dead_owner = host::process_identity(std::process::id())?;
            dead_owner.start_ticks += 1;
            host::atomic_json(
                &directory.join("guard.json"),
                &serde_json::json!({
                    "schema_version":1,"id":id,"attempt":AttemptId::new(),"host_boot_id":host::boot_id()?,
                    "owner":dead_owner,"worker":host::process_identity(worker.id())?,
                    "deadline_uptime_ms":1,"outcome":null
                }),
            )?;
            inspect(root.path())
        })();
        let alive = worker.try_wait();
        let _ = worker.kill();
        worker.wait()?;
        assert!(
            alive?.is_none(),
            "read-only inventory killed the builder worker"
        );
        let report = result?;
        assert!(!report.quiescent);
        assert!(
            report
                .blockers
                .iter()
                .any(|blocker| matches!(blocker, Blocker::Preparation { .. }))
        );
        Ok(())
    }

    #[test]
    fn unknown_database_versions_and_symlink_receipts_fail_closed() -> io::Result<()> {
        let root = node()?;
        let images = Connection::open(root.path().join("images.db")).map_err(io::Error::other)?;
        images
            .pragma_update(None, "user_version", 999)
            .map_err(io::Error::other)?;
        assert!(inspect(root.path()).is_err());
        images
            .pragma_update(None, "user_version", 2)
            .map_err(io::Error::other)?;
        fs::create_dir(root.path().join("disk-leases"))?;
        std::os::unix::fs::symlink("missing", root.path().join("disk-leases/fake.json"))?;
        assert!(inspect(root.path()).is_err());
        Ok(())
    }
    #[test]
    fn the_current_attempt_need_not_already_be_in_history() -> io::Result<()> {
        let root = node()?;
        let mut controller =
            crate::store::ControllerStore::open(&root.path().join("controller.db"))
                .map_err(io::Error::other)?;
        let spec: crate::domain::InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"example","image":"image","argv":["/app"],"env":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))
        .map_err(io::Error::other)?;
        let instance = controller
            .create(crate::domain::RequestId::new(), spec)
            .map_err(io::Error::other)?
            .instance;
        let mut worker = crate::store::WorkerJournal::open(&root.path().join("worker.db"))
            .map_err(io::Error::other)?;
        worker
            .save(&WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: host::boot_id()?,
                supervisor: None,
                observed: crate::domain::ObservedState::Stopped { outcome: None },
                cleanup: CleanupState::TerminationConfirmed,
            })
            .map_err(io::Error::other)?;
        assert!(inspect(root.path())?.quiescent);
        check_worker_history(root.path())?;
        Ok(())
    }

    #[test]
    fn a_new_node_does_not_require_an_existing_worker_database() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        crate::store::ControllerStore::open(&root.path().join("controller.db"))
            .map_err(io::Error::other)?;
        check_worker_history(root.path())?;
        assert!(!root.path().join("worker.db").exists());
        Ok(())
    }
}
