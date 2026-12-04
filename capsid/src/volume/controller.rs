use std::{
    collections::HashMap,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Child, Stdio},
    time::{Duration, Instant},
};

use capsid_host::IgnoreNotFound;
use capsid_model::{
    Category, ObservedState, Runtime, RuntimeMode, VolumeId,
    volume::{Source, State, Volume},
};
use capsid_protocol::reason;
use capsid_store::{
    ControllerStore, WorkerJournal,
    reservation::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB},
};
use capsid_vmm::Drivers;

use super::{
    check_backend, directory,
    provision::{self, Config, Publication},
};
use crate::{controller::Context, transfer::volume as volumes};
use capsid_disk::{Disk, DiskLease};
use capsid_task::{Invocation, Task};
use capsid_fault as fault;
use capsid_error::{Error, Result};

const RELAUNCH_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) trait Catalogue {
    fn volumes(&self) -> Result<Vec<Volume>>;

    fn observe(&mut self, id: VolumeId, state: State) -> Result<bool>;

    fn removable(&self, _id: VolumeId) -> Result<bool> {
        Ok(true)
    }
}

impl Catalogue for ControllerStore {
    fn volumes(&self) -> Result<Vec<Volume>> {
        local_volumes(self)
    }

    fn observe(&mut self, id: VolumeId, state: State) -> Result<bool> {
        Ok(self.observe_volume(id, state)?)
    }
}

impl Catalogue for WorkerJournal {
    fn volumes(&self) -> Result<Vec<Volume>> {
        Ok(self.list_worker_volumes()?)
    }

    fn observe(&mut self, id: VolumeId, state: State) -> Result<bool> {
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
        State::Creating => Ok(true),
        State::Ready | State::Removed | State::Lost => Ok(false),
        State::Failed { .. } | State::Deleting => {
            // Failure or deletion intent cannot release a surviving worker's
            // budget. A dead worker can also leave its formatter child alive.
            Ok(!provision::dead(root, volume)?
                || !DiskLease::owner_terminated(root, Disk::Volume(volume.id), volume.attempt)?)
        }
    }
}

fn local_volumes(store: &ControllerStore) -> Result<Vec<Volume>> {
    Ok(store.list_local_volumes()?)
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
        match fs::symlink_metadata(path.join(name)).ignore_not_found()? {
            Some(metadata) if metadata.is_file() => allocated += metadata.blocks() * 512,
            Some(_) => return Err(Error::internal("volume staging is not a regular file")),
            None => {}
        }
    }
    Ok(Reservations {
        memory_mib: VOLUME_PROVISIONING_MEMORY_MIB,
        disk_bytes: (volume.spec.size_mib * 1024 * 1024).saturating_sub(allocated),
    })
}

pub(crate) struct Controller {
    root: PathBuf,
    drivers: Drivers,
    mode: RuntimeMode,
    children: Vec<Child>,
    launches: HashMap<VolumeId, Instant>,
}

impl Controller {
    pub(crate) fn open(root: &Path, mode: RuntimeMode, drivers: Drivers) -> Result<Self> {
        capsid_host::private_directory(&root.join("volumes"))?;
        Ok(Self {
            root: root.to_owned(),
            drivers,
            mode,
            children: Vec::new(),
            launches: HashMap::new(),
        })
    }

    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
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
                (State::Deleting, _) => self.delete(store, volume)?,
                (State::Creating, _) => self.create(store, volume, &volumes, &mut admit)?,
                (State::Ready | State::Failed { .. } | State::Removed | State::Lost, _) => {}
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

        capsid_host::sync_directory(self.root.join("volumes"))?;
        store.observe(volume.id, State::Removed)?;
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
        capsid_host::private_directory(&path)?;
        if !path.join("config.json").try_exists()? {
            capsid_host::atomic_json(
                &path.join("config.json"),
                &Config {
                    id: volume.id,
                    attempt: volume.attempt,
                    spec: volume.spec.clone(),
                    mode: self.mode,
                },
            )?;
            capsid_host::sync_directory(self.root.join("volumes"))?;
        }

        if !provision::dead(&self.root, volume)? {
            return Ok(());
        }

        // A volume of the controller's own host is filled from the backup the
        // controller holds; on a worker, the delivery task imports a moved
        // volume's or a backup's data and publishes it.
        if let Some(Source::Backup { id }) = volume.source
            && volume.worker.is_none()
            && volumes::backup_present(&self.root, id)
            && self.outcome(volume)?.is_none()
            && let Err(error) = volumes::restore_local(&self.root, volume, id)
        {
            capsid_host::atomic_json(&path.join("failed.json"), &reason::of(&error))?;
        }

        if volume.source.is_some() {
            if let Some(state) = self.outcome(volume)? {
                store.observe(volume.id, state)?;
            }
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
            .command(&self.drivers.executable)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        self.children.push(child);
        Ok(())
    }

    fn outcome(&self, volume: &Volume) -> Result<Option<State>> {
        let path = directory(&self.root, volume.id);
        if let Some(publication) =
            capsid_host::read_json_optional::<Publication>(&path.join("ready.json"))?
        {
            let verified = provision::verify_publication(
                &self.root,
                volume.id,
                volume.attempt,
                volume.spec.size_mib,
                &publication,
            );
            return Ok(Some(match verified {
                Ok(()) => State::Ready,
                Err(error) => State::Failed {
                    reason: reason::of(&error),
                },
            }));
        }

        let failure: Option<String> = capsid_host::read_json_optional(&path.join("failed.json"))?;
        Ok(failure.map(|reason| State::Failed {
            reason: reason::truncate(&reason),
        }))
    }

    fn poll_docker(&mut self, store: &mut impl Catalogue, volume: &Volume) -> Result<()> {
        let state = match &volume.state {
            State::Creating => match self.drivers.engine()?.create_volume(&self.root, volume.id) {
                Ok(()) => State::Ready,
                Err(error) => State::Failed {
                    reason: reason::of(&error),
                },
            },
            State::Deleting => {
                if !store.removable(volume.id)?
                    || !self.drivers.engine()?.remove_volume(volume.id)?
                {
                    return Ok(());
                }
                State::Removed
            }
            State::Ready | State::Failed { .. } | State::Removed | State::Lost => {
                return Ok(());
            }
        };
        store.observe(volume.id, state)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use capsid_host::StateLayout;
    use capsid_model::{
        AttemptId, NodeId, ProcessIdentity, RequestId, Valid,
        volume::{Filesystem, Spec},
    };
    use capsid_store::testing::valid_name;

    use super::*;
    use capsid_disk::DiskClaims;
    use crate::{testing::Result, volume::provision::WorkerStatus};

    #[test]
    fn test_remote_storage_does_not_reserve_or_inspect_controller_disk_paths() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&capsid_store::Authority::isolated(
            &root.path().controller_db(),
        )?)?;
        let volume = store.create_volume_on(
            RequestId::new(),
            Valid::create(Spec {
                runtime: Default::default(),
                filesystem: Filesystem::Ext4,
                name: valid_name("remote"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            })?,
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
            created_by: None,
            project: capsid_model::ProjectId::DEFAULT,
            source: None,
            moving: None,
            move_error: None,
            backup: None,
            backups: None,
            worker: None,
            id: VolumeId::new(),
            attempt: AttemptId::new(),
            request_id: RequestId::new(),
            spec: Spec {
                runtime: Default::default(),
                filesystem: Filesystem::Ext4,
                name: valid_name("reservation"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            },
            state: State::Creating,
        };
        let path = directory(root.path(), volume.id);
        capsid_host::private_directory(&path)?;
        capsid_host::atomic_json(
            &path.join("worker.json"),
            &WorkerStatus {
                id: volume.id,
                attempt: volume.attempt,
                boot: capsid_host::boot_id()?,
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
            State::Deleting,
            State::Failed {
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
        volume.state = State::Deleting;
        assert!(!reserves_resources(root.path(), &volume)?);
        Ok(())
    }

    #[test]
    fn test_volatile_storage_is_rejected_without_modifying_it() {
        let error = check_backend(Path::new("/dev/shm")).err();
        assert!(error.is_some_and(|error| error.category() == Category::Unsupported));
    }
}
