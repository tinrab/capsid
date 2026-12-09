use std::{
    collections::HashMap,
    fs,
    process::{Child, Stdio},
    time::{Duration, Instant},
};

use capsid_core::{files, units::mib};
use capsid_disk::{Disk, DiskLease, allocated_bytes};
use capsid_error::Result;
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    ObservedState, Runtime, RuntimeMode, VolumeId,
    volume::{Source, State, Volume},
};
use capsid_placement::reservation::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB};
use capsid_protocol::reason;
use capsid_runtime::Drivers;
use capsid_store::ControllerStore;
use capsid_task::{Invocation, Task};
use capsid_worker_journal::WorkerJournal;

use crate::{
    backup, check_backend,
    provision::{self, Config, Publication},
};

const RELAUNCH_INTERVAL: Duration = Duration::from_secs(1);

pub trait Catalog {
    fn volumes(&self) -> Result<Vec<Volume>>;

    fn observe(&mut self, id: VolumeId, state: State) -> Result<bool>;

    fn removable(&self, _id: VolumeId) -> Result<bool> {
        Ok(true)
    }
}

impl Catalog for ControllerStore {
    fn volumes(&self) -> Result<Vec<Volume>> {
        Ok(self.list_local_volumes()?)
    }

    fn observe(&mut self, id: VolumeId, state: State) -> Result<bool> {
        Ok(self.observe_volume(id, state)?)
    }
}

impl Catalog for WorkerJournal {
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

pub fn reserves_resources(root: &StateRoot, volume: &Volume) -> Result<bool> {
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

pub fn reservations(root: &StateRoot, store: &impl Catalog) -> Result<Reservations> {
    store
        .volumes()?
        .iter()
        .try_fold(Reservations::default(), |sum, volume| {
            Ok(sum + reservation(root, volume)?)
        })
}

pub fn reservation(root: &StateRoot, volume: &Volume) -> Result<Reservations> {
    if !reserves_resources(root, volume)? {
        return Ok(Reservations::default());
    }

    let path = root.volume(volume.id);
    let allocated = allocated_bytes(&[path.data(), path.staging()])?;
    Ok(Reservations {
        memory_mib: VOLUME_PROVISIONING_MEMORY_MIB,
        disk_bytes: mib(volume.spec.size_mib).saturating_sub(allocated),
    })
}

pub struct Controller {
    root: StateRoot,
    drivers: Drivers,
    mode: RuntimeMode,
    children: Vec<Child>,
    launches: HashMap<VolumeId, Instant>,
}

impl Controller {
    pub fn open(root: &StateRoot, mode: RuntimeMode, drivers: Drivers) -> Result<Self> {
        files::private_directory(&root.volumes())?;
        Ok(Self {
            root: root.to_owned(),
            drivers,
            mode,
            children: Vec::new(),
            launches: HashMap::new(),
        })
    }

    pub fn poll_admitted(
        &mut self,
        store: &mut impl Catalog,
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

    fn delete(&mut self, store: &mut impl Catalog, volume: &Volume) -> Result<()> {
        if !store.removable(volume.id)? {
            return Ok(());
        }

        let path = self.root.volume(volume.id);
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
            Err(error) if error.is_busy() => return Ok(()),
            Err(error) => return Err(error),
        };
        fault::point(&self.root, "volume_removing", volume.attempt)?;
        if path.try_exists()? {
            fs::remove_dir_all(&path)?;
        }

        capsid_host::sync_directory(self.root.volumes())?;
        store.observe(volume.id, State::Removed)?;
        self.launches.remove(&volume.id);
        Ok(())
    }

    fn create(
        &mut self,
        store: &mut impl Catalog,
        volume: &Volume,
        volumes: &[Volume],
        admit: &mut impl FnMut(&Volume, &[Volume]) -> Result<bool>,
    ) -> Result<()> {
        let path = self.root.volume(volume.id);
        files::private_directory(&path)?;
        if !path.config().try_exists()? {
            capsid_host::atomic_json(
                &path.config(),
                &Config {
                    id: volume.id,
                    attempt: volume.attempt,
                    spec: volume.spec.clone(),
                    mode: self.mode,
                },
            )?;
            capsid_host::sync_directory(self.root.volumes())?;
        }

        if !provision::dead(&self.root, volume)? {
            return Ok(());
        }

        // A volume of the controller's own host is filled from the backup the
        // controller holds; on a worker, the delivery task imports a moved
        // volume's or a backup's data and publishes it.
        if let Some(Source::Backup { id }) = volume.source
            && volume.worker.is_none()
            && backup::present(&self.root, id)
            && self.outcome(volume)?.is_none()
            && let Err(error) = backup::restore_local(&self.root, volume, id)
        {
            capsid_host::atomic_json(&path.failed(), &reason::of(&error))?;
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

        if path.worker().try_exists()?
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
        let path = self.root.volume(volume.id);
        if let Some(publication) = capsid_host::read_json_optional::<Publication>(&path.ready())? {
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

        let failure: Option<String> = capsid_host::read_json_optional(&path.failed())?;
        Ok(failure.map(|reason| State::Failed {
            reason: reason::truncate(&reason),
        }))
    }

    fn poll_docker(&mut self, store: &mut impl Catalog, volume: &Volume) -> Result<()> {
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
    use std::{
        fs,
        path::Path,
        process::{self, Child, Command},
    };

    use capsid_authority::Authority;
    use capsid_core::{Category, files, testing::Result};
    use capsid_disk::{Disk, DiskClaims};
    use capsid_host::StateRoot;
    use capsid_model::{
        AttemptId, NodeId, ProcessIdentity, ProjectId, RequestId, Valid, VolumeId,
        volume::{Filesystem, Spec, State, Volume},
    };
    use capsid_store::{ControllerStore, testing::valid_name};

    use crate::{
        check_backend,
        controller::{Catalog, reservations, reserves_resources},
        provision::{self, WorkerStatus},
    };

    #[test]
    fn test_remote_storage_does_not_reserve_or_inspect_controller_disk_paths() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&Authority::isolated(
            &StateRoot::new(root.path()).controller_db(),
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
        let path = StateRoot::new(root.path()).volume(volume.id);
        fs::create_dir_all(&path)?;
        fs::create_dir(path.staging())?;
        let reserved = reservations(&StateRoot::new(root.path()), &store)?;
        assert_eq!(reserved.memory_mib, 0);
        assert_eq!(reserved.disk_bytes, 0);
        assert!(store.volumes()?.is_empty());
        assert!(path.staging().is_dir());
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
            project: ProjectId::DEFAULT,
            source: None,
            moving: None,
            move_error: None,
            owner: None,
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
        let path = StateRoot::new(root.path()).volume(volume.id);
        files::private_directory(&path)?;
        capsid_host::atomic_json(
            &path.worker(),
            &WorkerStatus {
                id: volume.id,
                attempt: volume.attempt,
                host_boot_id: capsid_host::boot_id()?,
                // A mismatched start time represents a terminated worker even
                // while its separately tracked formatter still runs.
                process: ProcessIdentity {
                    pid: process::id(),
                    start_ticks: 0,
                },
            },
        )?;
        let mut claims = DiskClaims::acquire(
            &StateRoot::new(root.path()),
            vec![Disk::Volume(volume.id)],
            volume.attempt,
        )?;
        let mut command = Command::new("sleep");
        command.arg("60");
        let mut formatter = ChildGuard(claims.spawn(&mut command)?);
        assert!(provision::dead(&StateRoot::new(root.path()), &volume)?);
        for state in [
            State::Deleting,
            State::Failed {
                reason: "worker lost".into(),
            },
        ] {
            volume.state = state;
            assert!(reserves_resources(&StateRoot::new(root.path()), &volume)?);
        }
        formatter.0.kill()?;
        formatter.0.wait()?;
        claims.release()?;
        assert!(!reserves_resources(&StateRoot::new(root.path()), &volume)?);
        volume.state = State::Deleting;
        assert!(!reserves_resources(&StateRoot::new(root.path()), &volume)?);
        Ok(())
    }

    #[test]
    fn test_volatile_storage_is_rejected_without_modifying_it() {
        let error = check_backend(Path::new("/dev/shm")).err();
        assert!(error.is_some_and(|error| error.category() == Category::Unsupported));
    }
}
