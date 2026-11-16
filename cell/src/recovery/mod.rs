use std::{collections::HashSet, ffi::OsStr, fs, io, path::Path, process};

use crate::versions;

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
    disk::RecoveryInventory,
    domain::{
        Attempt, AttemptId, CleanupState, Instance, InstanceId, NodeId, PreparationId,
        ProcessIdentity, VolumeId, WorkerRecord, WorkloadId,
    },
    host, management,
    preparation::Preparation,
    publication,
    volume::{Ownership, Volume, VolumeState},
    volume_jobs,
};

mod remote;

pub use remote::{RemoteInstance, RemoteVolume};

fn controller_attempts(root: &Path) -> io::Result<(u32, HashMap<AttemptId, InstanceId>)> {
    let (schema, history): (_, Vec<Attempt>) = records(
        &root.join("controller.db"),
        versions::STATE,
        "SELECT id,record FROM attempt_history",
    )?;
    let (_, instances): (_, Vec<Instance>) = records(
        &root.join("controller.db"),
        versions::STATE,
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

pub(crate) fn check_worker_history(root: &Path) -> io::Result<()> {
    match fs::symlink_metadata(root.join("worker.db")) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
        Ok(_) => {}
    }

    let (_, attempts) = controller_attempts(root)?;
    let (_, workers): (_, Vec<WorkerRecord>) = records(
        &root.join("worker.db"),
        versions::STATE,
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

    pub host_boot_id: String,

    pub fenced: bool,

    pub controller_schema: u32,

    pub worker_schema: u32,

    pub quiescent: bool,

    pub disks: usize,

    pub remote_instances: Vec<RemoteInstance>,

    pub remote_volumes: Vec<RemoteVolume>,

    pub blockers: Vec<Blocker>,
}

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
        versions::STATE,
        "SELECT id,record FROM attempts",
    )?;
    let (_, preparations): (_, Vec<Preparation>) = records(
        &root.join("images.db"),
        2,
        "SELECT id,record FROM preparations",
    )?;
    let mut blockers = Vec::new();
    let remote_instances = remote::inspect(&root, &mut blockers)?;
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

    let RecoveryInventory {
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
        management::recovery_blockers(&root)?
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
        if !publication::stopped(&root, workload)? {
            blockers.push(Blocker::Publisher { workload });
        }
    }

    let (_, volumes): (_, Vec<Volume>) = records(
        &root.join("controller.db"),
        versions::STATE,
        "SELECT id,record FROM volumes",
    )?;
    let volume_ids: HashSet<_> = volumes
        .iter()
        .filter(|volume| volume.worker.is_none())
        .map(|volume| volume.id)
        .collect();
    let mut remote_volumes = Vec::new();
    for volume in volumes {
        if let Some(node) = volume.worker {
            if volume.state != VolumeState::Removed {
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
        } else if volume_jobs::reserves_resources(&root, &volume)? {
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
        schema_version: versions::STATE,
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
    expected: u32,
    sql: &str,
) -> io::Result<(u32, Vec<T>)> {
    regular(path)?;
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    let version: u32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(io::Error::other)?;
    if version != expected {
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
        if pid == process::id() {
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
            let path = Path::new(OsStr::from_bytes(arg));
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
mod tests;
