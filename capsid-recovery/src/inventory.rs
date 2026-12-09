use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::{self, File},
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Path, PathBuf},
    process,
    str::FromStr,
};

use capsid_authority::Authority;
use capsid_core::{IgnoreNotFound, units::MIB};
use capsid_disk::{self as disk, Disk, RecoveryInventory};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot};
use capsid_image_catalog::offline_preparations;
use capsid_model::{
    AttemptId, InstanceId, NodeId, PreparationId, ProcessIdentity, VolumeId, WorkloadId,
    image::Preparation,
    time::BootId,
    versions,
    volume::{Ownership, State},
    worker::CleanupState,
};
use capsid_preparation as preparation;
use capsid_protocol::read_bounded;
use capsid_proxy::routes;
use capsid_publication as publication;
use capsid_store::{ControllerStore, OfflineDatabase};
use capsid_volume as volume;
use capsid_worker::management;
use rustix::process::getuid;
use serde::Serialize;

use crate::{
    history::{unrecognized, worker_attempts},
    remote::{self, RemoteInstance, RemoteVolume},
};

const MAX_CMDLINE_BYTES: u64 = 8 * MIB;

// The ID a state directory is named for.
fn entry_id<T>(path: &Path, what: &'static str) -> Result<T>
where
    T: FromStr,
    Error: From<T::Err>,
{
    Ok(path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::internal(what))?
        .parse::<T>()?)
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
        disk: Disk,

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

pub fn inspect(root: &StateRoot) -> Result<Inventory> {
    let root = StateRoot::new(fs::canonicalize(root)?);
    let _lock = lock_existing_state(&root)?;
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
        state_dir: root.into(),
        host_boot_id: capsid_host::boot_id()?,
        fenced,
        quiescent: blockers.is_empty(),
        disks,
        remote_instances,
        remote_volumes,
        blockers,
    })
}

fn lock_existing_state(root: &StateRoot) -> Result<FileLock> {
    // Recovery inspects a node that exists; it never creates the lock.
    if fs::symlink_metadata(root.daemon_lock())
        .ignore_not_found()?
        .is_none()
    {
        return Err(Error::not_found("the node has no daemon lock"));
    }

    capsid_host::lock_state(root)?
        .ok_or_else(|| Error::internal("another daemon or recovery operation owns this node"))
}

fn attempt_blockers(root: &StateRoot, blockers: &mut Vec<Blocker>) -> Result<()> {
    let (workers, attempts) = worker_attempts(root)?;
    let boot = capsid_host::boot_id()?;
    for worker in workers {
        if unrecognized(&worker, &attempts) {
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
                && capsid_host::process_is_live(&identity)?
            {
                blockers.push(Blocker::Process { identity });
            }
        }
    }
    Ok(())
}

fn disk_blockers(root: &StateRoot, blockers: &mut Vec<Blocker>) -> Result<usize> {
    let RecoveryInventory {
        disks,
        unresolved_groups,
    } = disk::recovery_inventory(root)?;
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

fn preparation_blockers(root: &StateRoot, blockers: &mut Vec<Blocker>) -> Result<()> {
    blockers.extend(
        preparation::recovery_blockers(root)?
            .into_iter()
            .map(|(id, blocker)| Blocker::Preparation {
                id,
                reason: blocker.to_string(),
            }),
    );
    let preparations = offline_preparations(root, |preparation: &Preparation| preparation.id)?;
    blockers.extend(
        preparations
            .into_iter()
            .filter(|job| job.cleanup != CleanupState::ResourcesRemoved)
            .map(|job| Blocker::PendingPreparation { id: job.id }),
    );
    Ok(())
}

fn publisher_blockers(root: &StateRoot, blockers: &mut Vec<Blocker>) -> Result<()> {
    let mut store = None;
    for directory in capsid_host::sorted_entries(&root.publishers())? {
        let workload: WorkloadId = entry_id(&directory, "invalid publisher directory")?;
        if !publication::PublisherState::new(root, workload).stopped()? {
            blockers.push(Blocker::Publisher { workload });
            continue;
        }

        // Cluster proxies may still serve the workload; their routes are in the
        // controller registry, which is opened only when one has to be checked.
        if !root.cluster().identity().try_exists()? {
            continue;
        }

        let store = match &store {
            Some(store) => store,
            None => store.insert(ControllerStore::open(&Authority::isolated(
                &root.controller_db(),
            )?)?),
        };
        if !routes::stopped(root, store, workload)? {
            blockers.push(Blocker::Publisher { workload });
        }
    }
    Ok(())
}

fn volume_blockers(root: &StateRoot, blockers: &mut Vec<Blocker>) -> Result<Vec<RemoteVolume>> {
    let volumes = OfflineDatabase::open(&root.controller_db())?.volumes()?;
    let local: HashSet<_> = volumes
        .iter()
        .filter(|volume| volume.worker.is_none())
        .map(|volume| volume.id)
        .collect();
    let mut remote_volumes = Vec::new();
    for volume in volumes {
        let Some(node) = volume.worker else {
            if volume::reserves_resources(root, &volume)? {
                blockers.push(Blocker::Volume { id: volume.id });
            }

            continue;
        };
        if volume.state == State::Removed {
            continue;
        }

        if volume.state != State::Ready {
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

    for directory in capsid_host::sorted_entries(&root.volumes())? {
        let id: VolumeId = entry_id(&directory, "invalid volume directory")?;
        if !local.contains(&id) {
            blockers.push(Blocker::Volume { id });
        }
    }
    Ok(remote_volumes)
}

fn processes(root: &StateRoot) -> Result<Vec<ProcessIdentity>> {
    let mut processes = Vec::new();
    let uid = getuid().as_raw();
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

        let Some(identity) = capsid_host::inspect_process(pid)
            .ignore_not_found()?
            .flatten()
        else {
            continue;
        };
        let bytes = match File::open(entry.path().join("cmdline"))
            .and_then(|file| read_bounded(file, MAX_CMDLINE_BYTES))
        {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error)
                if error.kind() == io::ErrorKind::PermissionDenied
                    && entry.metadata()?.uid() != uid =>
            {
                continue;
            }
            Err(error) if error.kind() == io::ErrorKind::FileTooLarge => {
                return Err(Error::internal(
                    "process arguments exceed recovery inspection limit",
                ));
            }
            Err(error) => return Err(error.into()),
        };
        if bytes.split(|byte| *byte == 0).any(|arg| {
            let path = Path::new(OsStr::from_bytes(arg));
            path.is_absolute() && path.starts_with(root)
        }) && capsid_host::inspect_process(pid)
            .ignore_not_found()?
            .flatten()
            .as_ref()
            == Some(&identity)
        {
            processes.push(identity);
        }
    }

    processes.sort_by_key(|identity| identity.pid);
    Ok(processes)
}
