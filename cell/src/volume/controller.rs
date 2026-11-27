use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Child, Stdio},
    time::{Duration, Instant},
};

use cell_model::{
    Category, ObservedState, Runtime, VolumeId,
    volume::{Volume, VolumeState},
};
use cell_model::RuntimeMode;

use super::{
    check_backend, directory,
    provision::{self, Config, PROCESS_MEMORY_MIB, Publication},
};
use crate::{
    controller::Context,
    disk::{Disk, DiskLease},
    error::{Error, Result},
    fault, host,
    host::internal::{Invocation, Task},
    reason,
    runtime::{Docker, docker::Engine},
    store::{ControllerStore, WorkerJournal},
    worker::admission::Reservations,
};

pub(crate) const RESERVATION_MIB: u64 = 2 * PROCESS_MEMORY_MIB;
const RELAUNCH_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) trait Catalogue {
    fn volumes(&self) -> Result<Vec<Volume>>;

    fn observe(&mut self, id: VolumeId, state: VolumeState) -> Result<bool>;

    fn removable(&self, _id: VolumeId) -> Result<bool> {
        Ok(true)
    }
}

impl Catalogue for ControllerStore {
    fn volumes(&self) -> Result<Vec<Volume>> {
        local_volumes(self)
    }

    fn observe(&mut self, id: VolumeId, state: VolumeState) -> Result<bool> {
        Ok(self.observe_volume(id, state)?)
    }
}

impl Catalogue for WorkerJournal {
    fn volumes(&self) -> Result<Vec<Volume>> {
        Ok(self.list_worker_volumes()?)
    }

    fn observe(&mut self, id: VolumeId, state: VolumeState) -> Result<bool> {
        Ok(self.observe_worker_volume(id, state)?)
    }

    fn removable(&self, id: VolumeId) -> Result<bool> {
        Ok(!self.list_execution_instances()?.iter().any(|instance| {
            instance.observed != ObservedState::Removed
                && instance.spec.mounts.iter().any(|mount| mount.volume == id)
        }))
    }
}

pub(crate) fn reserves_resources(root: &Path, volume: &Volume) -> Result<bool> {
    if volume.spec.runtime == Runtime::Docker {
        return Ok(false);
    }
    match volume.state {
        VolumeState::Creating => Ok(true),
        VolumeState::Ready | VolumeState::Removed => Ok(false),
        VolumeState::Failed { .. } | VolumeState::Deleting => {
            // Failure or deletion intent cannot release a surviving worker's
            // budget. A dead worker can also leave its formatter child alive.
            Ok(!provision::dead(root, volume)?
                || !DiskLease::owner_terminated(root, Disk::Volume(volume.id), volume.attempt)?)
        }
    }
}

fn local_volumes(store: &ControllerStore) -> Result<Vec<Volume>> {
    Ok(store
        .list_volumes()?
        .into_iter()
        .filter(|volume| volume.worker.is_none())
        .collect())
}

pub(crate) fn reservations(root: &Path, store: &impl Catalogue) -> Result<Reservations> {
    store
        .volumes()?
        .iter()
        .try_fold(Reservations::default(), |sum, volume| {
            Ok(sum + reservation(root, volume)?)
        })
}

pub(crate) fn reservation(root: &Path, volume: &Volume) -> Result<Reservations> {
    if !reserves_resources(root, volume)? {
        return Ok(Reservations::default());
    }

    let path = directory(root, volume.id);
    let mut allocated = 0;
    for name in ["data.ext4", "staging.ext4"] {
        match fs::symlink_metadata(path.join(name)) {
            Ok(metadata) if metadata.is_file() => allocated += metadata.blocks() * 512,
            Ok(_) => return Err(Error::internal("volume staging is not a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(Reservations {
        memory_mib: RESERVATION_MIB,
        disk_bytes: (volume.spec.size_mib * 1024 * 1024).saturating_sub(allocated),
    })
}

pub(crate) struct Controller {
    root: PathBuf,
    cell: PathBuf,
    mode: RuntimeMode,
    docker: Option<Engine>,
    children: Vec<Child>,
    launches: HashMap<VolumeId, Instant>,
}

impl Controller {
    pub fn open(
        root: &Path,
        cell: PathBuf,
        mode: RuntimeMode,
        docker: Option<&Docker>,
    ) -> Result<Self> {
        host::private_directory(&root.join("volumes"))?;
        Ok(Self {
            root: root.to_owned(),
            cell,
            mode,
            docker: docker
                .map(|docker| Engine::connect(&docker.socket))
                .transpose()?,
            children: Vec::new(),
            launches: HashMap::new(),
        })
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        self.poll_admitted(context.store, |_, _| Ok(true))
    }

    pub(crate) fn poll_admitted(
        &mut self,
        store: &mut impl Catalogue,
        mut admit: impl FnMut(&Volume, &[Volume]) -> Result<bool>,
    ) -> Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let volumes = store.volumes()?;
        for volume in &volumes {
            match (&volume.state, volume.spec.runtime) {
                (_, Runtime::Docker) => self.poll_docker(store, volume)?,
                (VolumeState::Deleting, _) => self.delete(store, volume)?,
                (VolumeState::Creating, _) => self.create(store, volume, &volumes, &mut admit)?,
                (VolumeState::Ready | VolumeState::Failed { .. } | VolumeState::Removed, _) => {}
            }
        }
        Ok(())
    }

    fn delete(&mut self, store: &mut impl Catalogue, volume: &Volume) -> Result<()> {
        if !store.removable(volume.id)? {
            return Ok(());
        }

        let path = directory(&self.root, volume.id);
        check_backend(if path.try_exists()? {
            &path
        } else {
            &self.root
        })?;
        if !provision::dead(&self.root, volume)? {
            return Ok(());
        }

        let _guard = match DiskLease::begin_removal(&self.root, Disk::Volume(volume.id)) {
            Ok(guard) => guard,
            Err(error) if error.category() == Category::Busy => return Ok(()),
            Err(error) => return Err(error),
        };
        fault::point(&self.root, "volume_removing", volume.attempt)?;
        if path.try_exists()? {
            fs::remove_dir_all(&path)?;
        }

        host::sync_directory(self.root.join("volumes"))?;
        store.observe(volume.id, VolumeState::Removed)?;
        self.launches.remove(&volume.id);
        Ok(())
    }

    fn create(
        &mut self,
        store: &mut impl Catalogue,
        volume: &Volume,
        volumes: &[Volume],
        admit: &mut impl FnMut(&Volume, &[Volume]) -> Result<bool>,
    ) -> Result<()> {
        let path = directory(&self.root, volume.id);
        host::private_directory(&path)?;
        if !path.join("config.json").try_exists()? {
            host::atomic_json(
                &path.join("config.json"),
                &Config {
                    id: volume.id,
                    attempt: volume.attempt,
                    spec: volume.spec.clone(),
                    mode: self.mode,
                },
            )?;
            host::sync_directory(self.root.join("volumes"))?;
        }

        if !provision::dead(&self.root, volume)? {
            return Ok(());
        }

        if let Some(state) = self.outcome(volume)? {
            store.observe(volume.id, state)?;
            self.launches.remove(&volume.id);
            return Ok(());
        }

        if path.join("worker.json").try_exists()?
            && !DiskLease::owner_terminated(&self.root, Disk::Volume(volume.id), volume.attempt)?
        {
            return Ok(());
        }

        if self
            .launches
            .get(&volume.id)
            .is_some_and(|last| last.elapsed() < RELAUNCH_INTERVAL)
            || !admit(volume, volumes)?
        {
            return Ok(());
        }

        self.launches.insert(volume.id, Instant::now());
        let child = Invocation::new(&self.root, Task::PrepareVolume { id: volume.id })
            .command(&self.cell)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        self.children.push(child);
        Ok(())
    }

    fn outcome(&self, volume: &Volume) -> Result<Option<VolumeState>> {
        let path = directory(&self.root, volume.id);
        if let Some(publication) =
            host::read_json_optional::<Publication>(&path.join("ready.json"))?
        {
            let verified = provision::verify_publication(
                &self.root,
                volume.id,
                volume.attempt,
                volume.spec.size_mib,
                &publication,
            );
            return Ok(Some(match verified {
                Ok(()) => VolumeState::Ready,
                Err(error) => VolumeState::Failed {
                    reason: reason::of(&error),
                },
            }));
        }

        let failure: Option<String> = host::read_json_optional(&path.join("failed.json"))?;
        Ok(failure.map(|reason| VolumeState::Failed {
            reason: reason::truncate(&reason),
        }))
    }

    fn poll_docker(&mut self, store: &mut impl Catalogue, volume: &Volume) -> Result<()> {
        let state = match &volume.state {
            VolumeState::Creating => match self.docker()?.create_volume(&self.root, volume.id) {
                Ok(()) => VolumeState::Ready,
                Err(error) => VolumeState::Failed {
                    reason: reason::of(&error),
                },
            },
            VolumeState::Deleting => {
                if !store.removable(volume.id)? || !self.docker()?.remove_volume(volume.id)? {
                    return Ok(());
                }
                VolumeState::Removed
            }
            VolumeState::Ready | VolumeState::Failed { .. } | VolumeState::Removed => {
                return Ok(());
            }
        };
        store.observe(volume.id, state)?;
        Ok(())
    }

    fn docker(&self) -> Result<&Engine> {
        self.docker.as_ref().ok_or_else(|| {
            Error::unsupported("this worker is not configured for the docker runtime")
        })
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use cell_model::{
        AttemptId, NodeId, ProcessIdentity, RequestId,
        volume::{Filesystem, VolumeSpec},
    };

    use super::*;
    use crate::{
        disk::DiskClaims,
        host::StateLayout,
        testing::{Result, valid_name},
        volume::provision::WorkerStatus,
    };

    #[test]
    fn test_remote_storage_does_not_reserve_or_inspect_controller_disk_paths() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().controller_db())?;
        let volume = store.create_volume_on(
            RequestId::new(),
            VolumeSpec {
                runtime: Default::default(),
                filesystem: Filesystem::Ext4,
                name: valid_name("remote"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            },
            Some(NodeId::new()),
        )?;
        // A conflicting local path must be ignored, rather than inspected or removed.
        let path = directory(root.path(), volume.id);
        fs::create_dir_all(&path)?;
        fs::create_dir(path.join("staging.ext4"))?;
        let reserved = reservations(root.path(), &store)?;
        assert_eq!(reserved.memory_mib, 0);
        assert_eq!(reserved.disk_bytes, 0);
        assert!(local_volumes(&store)?.is_empty());
        assert!(path.join("staging.ext4").is_dir());
        Ok(())
    }

    struct ChildGuard(Child);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn test_failed_and_deleting_jobs_reserve_resources_until_the_formatter_terminates() -> Result {
        let root = tempfile::tempdir()?;
        let mut volume = Volume {
            worker: None,
            id: VolumeId::new(),
            attempt: AttemptId::new(),
            request_id: RequestId::new(),
            spec: VolumeSpec {
                runtime: Default::default(),
                filesystem: Filesystem::Ext4,
                name: valid_name("reservation"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            },
            state: VolumeState::Creating,
        };
        let path = directory(root.path(), volume.id);
        host::private_directory(&path)?;
        host::atomic_json(
            &path.join("worker.json"),
            &WorkerStatus {
                id: volume.id,
                attempt: volume.attempt,
                boot: host::boot_id()?,
                // A mismatched start time represents a terminated worker even
                // while its separately tracked formatter still runs.
                process: ProcessIdentity {
                    pid: std::process::id(),
                    start_ticks: 0,
                },
            },
        )?;
        let mut claims =
            DiskClaims::acquire(root.path(), vec![Disk::Volume(volume.id)], volume.attempt)?;
        let mut command = Command::new("sleep");
        command.arg("60");
        let mut formatter = ChildGuard(claims.spawn(&mut command)?);
        assert!(provision::dead(root.path(), &volume)?);
        for state in [
            VolumeState::Deleting,
            VolumeState::Failed {
                reason: "worker lost".into(),
            },
        ] {
            volume.state = state;
            assert!(reserves_resources(root.path(), &volume)?);
        }
        formatter.0.kill()?;
        formatter.0.wait()?;
        claims.release()?;
        assert!(!reserves_resources(root.path(), &volume)?);
        volume.state = VolumeState::Deleting;
        assert!(!reserves_resources(root.path(), &volume)?);
        Ok(())
    }

    #[test]
    fn test_volatile_storage_is_rejected_without_modifying_it() {
        let error = check_backend(Path::new("/dev/shm")).err();
        assert!(error.is_some_and(|error| error.category() == Category::Unsupported));
    }
}
