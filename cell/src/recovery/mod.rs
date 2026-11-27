mod remote;

use std::{
    collections::{HashMap, HashSet},
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    process,
};

use cell_model::{
    Attempt, AttemptId, Instance, InstanceId, NodeId, PreparationId, ProcessIdentity, VolumeId,
    WorkloadId,
    time::BootId,
};
use cell_protocol::ErrorReport;
pub use remote::{RemoteInstance, RemoteVolume};
use rusqlite::{Connection, OpenFlags};
use serde::{Serialize, de::DeserializeOwned};
use cell_model::volume::{Ownership, Volume, VolumeState};

use crate::{
    disk::RecoveryInventory,
    error::{Error, Result},
    host::{self, IgnoreNotFound, StateLayout},
    management,
    preparation::Preparation,
    versions, volume,
    worker::{CleanupState, WorkerRecord},
    workload::publishers,
};

pub(crate) fn check(root: &Path) -> Result<()> {
    match fs::symlink_metadata(root.recovery_marker()) {
        Ok(_) => Err(Error::internal(
            "state recovery is incomplete: verify restored content and worker ownership before removing recovery.json",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn controller_attempts(root: &Path) -> Result<HashMap<AttemptId, InstanceId>> {
    let history: Vec<Attempt> = records(
        &root.controller_db(),
        "SELECT id,record FROM attempt_history",
    )?;
    let instances: Vec<Instance> =
        records(&root.controller_db(), "SELECT id,record FROM instances")?;
    let mut attempts: HashMap<_, _> = history
        .into_iter()
        .map(|attempt| (attempt.id, attempt.instance))
        .collect();
    for instance in instances {
        if let Some(previous) = attempts.insert(instance.attempt, instance.id)
            && previous != instance.id
        {
            return Err(Error::internal(
                "attempt history and current instance ownership disagree",
            ));
        }
    }
    Ok(attempts)
}

pub(crate) fn check_worker_history(root: &Path) -> Result<()> {
    match fs::symlink_metadata(root.worker_db()) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(_) => {}
    }

    let attempts = controller_attempts(root)?;
    let workers: Vec<WorkerRecord> = records(&root.worker_db(), "SELECT id,record FROM attempts")?;
    for worker in workers {
        if worker.cleanup != CleanupState::ResourcesRemoved
            && attempts.get(&worker.attempt) != Some(&worker.instance)
        {
            return Err(Error::internal(format!(
                "unrecognized worker attempt {} for instance {}; inspect recovery ownership before starting the node",
                worker.attempt, worker.instance
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Blocker {
    RemoteVolume {
        node: NodeId,

        volume: VolumeId,

        attempt: AttemptId,
    },

    RemoteExecution {
        node: NodeId,

        instance: InstanceId,

        attempt: AttemptId,
    },

    RemoteManagement {
        node: NodeId,

        instance: InstanceId,

        attempt: AttemptId,
    },

    RemoteHistory {
        node: NodeId,

        instance: InstanceId,

        attempt: AttemptId,
    },

    Process {
        identity: ProcessIdentity,
    },

    Disk {
        disk: crate::disk::Disk,

        ownership: Ownership,
    },

    DiskGroup {
        attempt: AttemptId,
    },

    Preparation {
        id: PreparationId,

        reason: String,
    },

    PendingPreparation {
        id: PreparationId,
    },

    PendingAttempt {
        instance: InstanceId,

        attempt: AttemptId,
    },

    Management {
        attempt: AttemptId,
    },

    Publisher {
        workload: WorkloadId,
    },

    Volume {
        id: VolumeId,
    },

    UnrecognizedAttempt {
        instance: InstanceId,

        attempt: AttemptId,
    },
}

#[derive(Debug, Serialize)]
pub struct Inventory {
    pub schema_version: u32,

    pub state_dir: PathBuf,

    pub host_boot_id: BootId,

    pub fenced: bool,

    pub quiescent: bool,

    pub disks: usize,

    pub remote_instances: Vec<RemoteInstance>,

    pub remote_volumes: Vec<RemoteVolume>,

    pub blockers: Vec<Blocker>,
}

pub fn inspect(root: &Path) -> Result<Inventory> {
    let root = fs::canonicalize(root)?;
    let _lock = lock_node(&root)?;
    let mut blockers = Vec::new();
    let remote_instances = remote::inspect(&root, &mut blockers)?;
    attempt_blockers(&root, &mut blockers)?;
    let disks = disk_blockers(&root, &mut blockers)?;
    preparation_blockers(&root, &mut blockers)?;
    blockers.extend(
        management::recovery_blockers(&root)?
            .into_iter()
            .map(|attempt| Blocker::Management { attempt }),
    );
    publisher_blockers(&root, &mut blockers)?;
    let remote_volumes = volume_blockers(&root, &mut blockers)?;
    blockers.extend(
        processes(&root)?
            .into_iter()
            .map(|identity| Blocker::Process { identity }),
    );
    let fenced = fs::symlink_metadata(root.recovery_marker())
        .ignore_not_found()?
        .is_some();
    Ok(Inventory {
        schema_version: versions::STORE_SCHEMA,
        state_dir: root,
        host_boot_id: host::boot_id()?,
        fenced,
        quiescent: blockers.is_empty(),
        disks,
        remote_instances,
        remote_volumes,
        blockers,
    })
}

fn lock_node(root: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(root.join("daemon.lock"))?;
    lock.try_lock().map_err(|error| {
        Error::internal(format!(
            "another daemon or recovery operation owns this node: {}",
            error.report()
        ))
    })?;
    Ok(lock)
}

fn attempt_blockers(root: &Path, blockers: &mut Vec<Blocker>) -> Result<()> {
    let attempts = controller_attempts(root)?;
    let workers: Vec<WorkerRecord> = records(&root.worker_db(), "SELECT id,record FROM attempts")?;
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
    Ok(())
}

fn disk_blockers(root: &Path, blockers: &mut Vec<Blocker>) -> Result<usize> {
    let RecoveryInventory {
        disks,
        unresolved_groups,
    } = crate::disk::recovery_inventory(root)?;
    let count = disks.len();
    for (disk, ownership) in disks {
        if !matches!(ownership, Ownership::Available | Ownership::Removed) {
            blockers.push(Blocker::Disk { disk, ownership });
        }
    }

    blockers.extend(
        unresolved_groups
            .into_iter()
            .map(|attempt| Blocker::DiskGroup { attempt }),
    );
    Ok(count)
}

fn preparation_blockers(root: &Path, blockers: &mut Vec<Blocker>) -> Result<()> {
    blockers.extend(
        crate::preparation::recovery_blockers(root)?
            .into_iter()
            .map(|(id, reason)| Blocker::Preparation { id, reason }),
    );
    let preparations: Vec<Preparation> = records(
        &root.join("images.db"),
        "SELECT id,record FROM preparations",
    )?;
    blockers.extend(
        preparations
            .into_iter()
            .filter(|job| job.cleanup != CleanupState::ResourcesRemoved)
            .map(|job| Blocker::PendingPreparation { id: job.id }),
    );
    Ok(())
}

fn publisher_blockers(root: &Path, blockers: &mut Vec<Blocker>) -> Result<()> {
    for directory in entries(&root.join("publishers"))? {
        let workload = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::internal("invalid publisher directory"))?
            .parse::<WorkloadId>()?;
        if !publishers::stopped(root, workload)? {
            blockers.push(Blocker::Publisher { workload });
        }
    }
    Ok(())
}

fn volume_blockers(root: &Path, blockers: &mut Vec<Blocker>) -> Result<Vec<RemoteVolume>> {
    let volumes: Vec<Volume> = records(&root.controller_db(), "SELECT id,record FROM volumes")?;
    let local: HashSet<_> = volumes
        .iter()
        .filter(|volume| volume.worker.is_none())
        .map(|volume| volume.id)
        .collect();
    let mut remote_volumes = Vec::new();
    for volume in volumes {
        let Some(node) = volume.worker else {
            if volume::controller::reserves_resources(root, &volume)? {
                blockers.push(Blocker::Volume { id: volume.id });
            }

            continue;
        };
        if volume.state == VolumeState::Removed {
            continue;
        }

        if volume.state != VolumeState::Ready {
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

    for directory in entries(&root.join("volumes"))? {
        let id = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::internal("invalid volume directory"))?
            .parse::<VolumeId>()?;
        if !local.contains(&id) {
            blockers.push(Blocker::Volume { id });
        }
    }
    Ok(remote_volumes)
}

pub(crate) fn regular(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(Error::internal(format!(
            "recovery metadata is not a regular file: {}",
            path.display()
        )));
    }
    Ok(())
}

pub(crate) fn entries(path: &Path) -> Result<Vec<PathBuf>> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
        Ok(metadata) if !metadata.is_dir() => {
            return Err(Error::internal(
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

fn records<T: DeserializeOwned + RecordKey>(path: &Path, sql: &str) -> Result<Vec<T>> {
    regular(path)?;
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != versions::STORE_SCHEMA {
        return Err(Error::internal(format!(
            "unsupported recovery database schema {version}: {}",
            path.display()
        )));
    }

    let mut query = connection.prepare(sql)?;
    let values = query.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut records = Vec::new();
    for value in values {
        let (id, bytes) = value?;
        let record: T = serde_json::from_str(&bytes)?;
        if record.key() != id {
            return Err(Error::internal(
                "recovery row identity does not match its primary key",
            ));
        }

        records.push(record);
    }
    Ok(records)
}

fn processes(root: &Path) -> Result<Vec<ProcessIdentity>> {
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
        if pid == process::id() {
            continue;
        }

        let Some(identity) = (match host::inspect_process(pid) {
            Ok(identity) => identity,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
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
            Err(error) => return Err(error.into()),
        }

        if bytes.len() > 8 * 1024 * 1024 {
            return Err(Error::internal(
                "process arguments exceed recovery inspection limit",
            ));
        }
        if bytes.split(|byte| *byte == 0).any(|arg| {
            let path = Path::new(OsStr::from_bytes(arg));
            path.is_absolute() && path.starts_with(root)
        }) {
            match host::inspect_process(pid) {
                Ok(Some(current)) if current == identity => processes.push(identity),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    processes.sort_by_key(|identity| identity.pid);
    Ok(processes)
}

#[cfg(test)]
mod tests;
