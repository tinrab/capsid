//! Independent, bounded provisioning of initially empty local disks.

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread::{self, Builder},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use crate::{
    admission::Reservations,
    disk::{Disk, DiskClaims, DiskLease},
    domain::{AttemptId, ObservedState, ProcessIdentity, Runtime, VolumeId},
    fault, host,
    runtime::{Docker, docker},
    store::{ControllerStore, WorkerJournal},
    supervisor::{self, RuntimeMode},
    volume::{Filesystem, Volume, VolumeSpec, VolumeState},
};

pub(crate) trait Catalogue {
    fn volumes(&self) -> io::Result<Vec<Volume>>;
    fn observe(&mut self, id: VolumeId, state: VolumeState) -> io::Result<bool>;
    fn removable(&self, _id: VolumeId) -> io::Result<bool> {
        Ok(true)
    }
}

impl Catalogue for ControllerStore {
    fn volumes(&self) -> io::Result<Vec<Volume>> {
        local_volumes(self)
    }
    fn observe(&mut self, id: VolumeId, state: VolumeState) -> io::Result<bool> {
        self.observe_volume(id, state).map_err(io::Error::other)
    }
}

impl Catalogue for WorkerJournal {
    fn volumes(&self) -> io::Result<Vec<Volume>> {
        self.worker_volumes()
    }
    fn observe(&mut self, id: VolumeId, state: VolumeState) -> io::Result<bool> {
        self.observe_worker_volume(id, state)
    }
    fn removable(&self, id: VolumeId) -> io::Result<bool> {
        Ok(!self.execution_instances()?.iter().any(|instance| {
            instance.observed != ObservedState::Removed
                && instance.spec.mounts.iter().any(|mount| mount.volume == id)
        }))
    }
}

// A provisioning worker and its formatter can coexist. Bound both processes
// and reserve their combined address-space budget alongside applications.
const PROCESS_MEMORY_MIB: u64 = 256;
pub(crate) const RESERVATION_MIB: u64 = 2 * PROCESS_MEMORY_MIB;

#[derive(Serialize, Deserialize)]
struct Config {
    id: VolumeId,
    attempt: AttemptId,
    spec: VolumeSpec,
    mode: RuntimeMode,
}

#[derive(Serialize, Deserialize)]
struct WorkerStatus {
    id: VolumeId,
    attempt: AttemptId,
    boot: String,
    process: ProcessIdentity,
}

#[derive(Serialize, Deserialize)]
struct Publication {
    id: VolumeId,
    attempt: AttemptId,
    device: u64,
    inode: u64,
    bytes: u64,
}

pub(crate) fn directory(root: &Path, id: VolumeId) -> PathBuf {
    root.join("volumes").join(id.to_string())
}

/// The initial backend requires local persistent Linux filesystems. Shared and
/// volatile filesystems cannot supply the same ownership and retention contract.
pub(crate) fn check_backend(path: &Path) -> io::Result<()> {
    match rustix::fs::statfs(path)?.f_type as u64 {
        0xef53 | 0x58465342 | 0x9123683e => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "named local volumes require ext4, XFS, or Btrfs storage; shared, volatile, and unqualified filesystem backends are unsupported",
        )),
    }
}

pub(crate) fn reserves_resources(root: &Path, volume: &Volume) -> io::Result<bool> {
    if volume.spec.runtime == Runtime::Docker {
        return Ok(false);
    }
    match volume.state {
        VolumeState::Creating => Ok(true),
        VolumeState::Ready | VolumeState::Removed => Ok(false),
        VolumeState::Failed { .. } | VolumeState::Deleting => {
            // Failure or deletion intent cannot release a surviving worker's
            // budget. A dead worker can also leave its formatter child alive.
            Ok(!dead(root, volume)?
                || !DiskLease::owner_terminated(root, Disk::Volume(volume.id), volume.attempt)?)
        }
    }
}

fn local_volumes(store: &ControllerStore) -> io::Result<Vec<Volume>> {
    Ok(store
        .volumes()
        .map_err(io::Error::other)?
        .into_iter()
        .filter(|volume| volume.worker.is_none())
        .collect())
}

pub(crate) fn reservations(root: &Path, store: &impl Catalogue) -> io::Result<Reservations> {
    store
        .volumes()?
        .iter()
        .try_fold(Reservations::default(), |sum, volume| {
            Ok(sum + reservation(root, volume)?)
        })
}

pub(crate) fn reservation(root: &Path, volume: &Volume) -> io::Result<Reservations> {
    if !reserves_resources(root, volume)? {
        return Ok(Reservations::default());
    }
    let path = directory(root, volume.id);
    let mut allocated = 0;
    for name in ["data.ext4", "staging.ext4"] {
        match fs::symlink_metadata(path.join(name)) {
            Ok(metadata) if metadata.is_file() => allocated += metadata.blocks() * 512,
            Ok(_) => return Err(io::Error::other("volume staging is not a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(Reservations {
        memory_mib: RESERVATION_MIB,
        disk_bytes: (volume.spec.size_mib * 1024 * 1024).saturating_sub(allocated),
    })
}

fn dead(root: &Path, volume: &Volume) -> io::Result<bool> {
    let status: WorkerStatus =
        match host::read_json(&directory(root, volume.id).join("worker.json")) {
            Ok(status) => status,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error),
        };
    if status.id != volume.id || status.attempt != volume.attempt {
        return Err(io::Error::other("volume worker identity mismatch"));
    }
    Ok(status.boot != host::boot_id()? || !host::process_is_live(&status.process)?)
}

fn verify_publication(
    root: &Path,
    id: VolumeId,
    attempt: AttemptId,
    size_mib: u64,
    publication: &Publication,
) -> io::Result<()> {
    let metadata = fs::symlink_metadata(directory(root, id).join("data.ext4"))?;
    if publication.id != id
        || publication.attempt != attempt
        || !metadata.is_file()
        || metadata.len() != size_mib * 1024 * 1024
        || publication.bytes != metadata.len()
        || metadata.blocks().saturating_mul(512) < metadata.len()
        || publication.device != metadata.dev()
        || publication.inode != metadata.ino()
    {
        return Err(io::Error::other(
            "published volume identity or backing file changed",
        ));
    }
    Ok(())
}

/// Actor-owned bootstrap and result collection. Formatting never runs here.
pub(crate) struct Jobs {
    root: PathBuf,
    cell: PathBuf,
    mode: RuntimeMode,
    docker: Option<Docker>,
    children: Vec<Child>,
    launches: HashMap<VolumeId, Instant>,
}

impl Jobs {
    pub fn open(
        root: &Path,
        cell: PathBuf,
        mode: RuntimeMode,
        docker: Option<Docker>,
    ) -> io::Result<Self> {
        supervisor::private_directory(&root.join("volumes"))?;
        Ok(Self {
            root: root.to_owned(),
            cell,
            mode,
            docker,
            children: Vec::new(),
            launches: HashMap::new(),
        })
    }

    pub fn poll(&mut self, store: &mut ControllerStore) -> io::Result<()> {
        self.poll_admitted(store, |_, _| Ok(true))
    }

    pub(crate) fn poll_admitted(
        &mut self,
        store: &mut impl Catalogue,
        mut admit: impl FnMut(&Volume, &[Volume]) -> io::Result<bool>,
    ) -> io::Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let volumes = store.volumes()?;
        for volume in &volumes {
            if volume.spec.runtime == Runtime::Docker {
                self.poll_docker(store, volume)?;
                continue;
            }
            let path = directory(&self.root, volume.id);
            match &volume.state {
                VolumeState::Deleting => {
                    if !store.removable(volume.id)? {
                        continue;
                    }
                    check_backend(if path.try_exists()? {
                        &path
                    } else {
                        &self.root
                    })?;
                    if !dead(&self.root, volume)? {
                        continue;
                    }
                    let _guard = match DiskLease::begin_removal(&self.root, Disk::Volume(volume.id))
                    {
                        Ok(guard) => guard,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                        Err(error) => return Err(error),
                    };
                    fault::checkpoint(&self.root, "volume_removing", volume.attempt)?;
                    if path.try_exists()? {
                        fs::remove_dir_all(&path)?;
                    }
                    File::open(self.root.join("volumes"))?.sync_all()?;
                    store
                        .observe(volume.id, VolumeState::Removed)
                        .map_err(io::Error::other)?;
                    self.launches.remove(&volume.id);
                }
                VolumeState::Creating => {
                    supervisor::private_directory(&path)?;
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
                        File::open(self.root.join("volumes"))?.sync_all()?;
                    }
                    if !dead(&self.root, volume)? {
                        continue;
                    }
                    if path.join("ready.json").try_exists()? {
                        let publication: Publication = host::read_json(&path.join("ready.json"))?;
                        let state = match verify_publication(
                            &self.root,
                            volume.id,
                            volume.attempt,
                            volume.spec.size_mib,
                            &publication,
                        ) {
                            Ok(()) => VolumeState::Ready,
                            Err(error) => VolumeState::Failed {
                                reason: error.to_string().chars().take(256).collect(),
                            },
                        };
                        store.observe(volume.id, state).map_err(io::Error::other)?;
                        self.launches.remove(&volume.id);
                        continue;
                    }
                    if path.join("failed.json").try_exists()? {
                        let reason: String = host::read_json(&path.join("failed.json"))?;
                        let reason = reason.chars().take(256).collect();
                        store
                            .observe(volume.id, VolumeState::Failed { reason })
                            .map_err(io::Error::other)?;
                        self.launches.remove(&volume.id);
                        continue;
                    }
                    if path.join("worker.json").try_exists()?
                        && !DiskLease::owner_terminated(
                            &self.root,
                            Disk::Volume(volume.id),
                            volume.attempt,
                        )?
                    {
                        continue;
                    }
                    if self
                        .launches
                        .get(&volume.id)
                        .is_none_or(|last| last.elapsed() >= Duration::from_secs(1))
                    {
                        if !admit(volume, &volumes)? {
                            continue;
                        }
                        self.launches.insert(volume.id, Instant::now());
                        let child = Command::new(&self.cell)
                            .args(["internal", "prepare-volume"])
                            .arg("--state-dir")
                            .arg(&self.root)
                            .arg("--id")
                            .arg(volume.id.to_string())
                            .stdin(Stdio::null())
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .spawn()?;
                        self.children.push(child);
                    }
                }
                VolumeState::Ready | VolumeState::Failed { .. } | VolumeState::Removed => {}
            }
        }
        Ok(())
    }
}

impl Jobs {
    /// Docker volumes are created and removed through the Engine API, with no
    /// formatter process or host backing file.
    fn poll_docker(&mut self, store: &mut impl Catalogue, volume: &Volume) -> io::Result<()> {
        let state = match &volume.state {
            VolumeState::Creating => {
                let socket = &self.docker()?.socket;
                match docker::create_volume(socket, &self.root, volume.id) {
                    Ok(()) => VolumeState::Ready,
                    Err(error) => VolumeState::Failed {
                        reason: error.to_string().chars().take(256).collect(),
                    },
                }
            }
            VolumeState::Deleting => {
                if !store.removable(volume.id)?
                    || !docker::remove_volume(&self.docker()?.socket, volume.id)?
                {
                    return Ok(());
                }
                VolumeState::Removed
            }
            VolumeState::Ready | VolumeState::Failed { .. } | VolumeState::Removed => {
                return Ok(());
            }
        };
        store.observe(volume.id, state).map_err(io::Error::other)?;
        Ok(())
    }

    fn docker(&self) -> io::Result<&Docker> {
        self.docker.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "this worker is not configured for the docker runtime",
            )
        })
    }
}

/// Bootstrap or resume one unpublished volume. Existing published disks are
/// never interpreted or reformatted by host tools.
pub fn run_worker(root: &Path, id: VolumeId) -> io::Result<()> {
    for (resource, value) in [
        (
            rustix::process::Resource::As,
            PROCESS_MEMORY_MIB * 1024 * 1024,
        ),
        (rustix::process::Resource::Nofile, 128),
    ] {
        let inherited = rustix::process::getrlimit(resource);
        rustix::process::setrlimit(
            resource,
            rustix::process::Rlimit {
                current: Some(inherited.current.map_or(value, |limit| limit.min(value))),
                maximum: Some(inherited.maximum.map_or(value, |limit| limit.min(value))),
            },
        )?;
    }
    let path = directory(root, id);
    check_backend(&path)?;
    let config: Config = host::read_json(&path.join("config.json"))?;
    if config.id != id {
        return Err(io::Error::other("volume configuration identity mismatch"));
    }
    config.spec.validate()?;
    if path.join("ready.json").try_exists()? || path.join("failed.json").try_exists()? {
        return Ok(());
    }
    let mut claims = DiskClaims::acquire(root, vec![Disk::Volume(id)], config.attempt)?;
    if path.join("ready.json").try_exists()? || path.join("failed.json").try_exists()? {
        claims.release()?;
        return Ok(());
    }
    host::detach_supervisor_session()?;
    host::atomic_json(
        &path.join("worker.json"),
        &WorkerStatus {
            id,
            attempt: config.attempt,
            boot: host::boot_id()?,
            process: host::process_identity(std::process::id())?,
        },
    )?;
    let result = (|| {
        let stage = path.join("staging.ext4");
        let data = path.join("data.ext4");
        let proof = path.join("prepared.json");
        if !proof.try_exists()? {
            if data.try_exists()? {
                return Err(io::Error::other(
                    "unpublished volume has no formatting proof; replacement refused",
                ));
            }
            if stage.try_exists()? {
                fs::remove_file(&stage)?;
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&stage)?;
            fs::set_permissions(&stage, fs::Permissions::from_mode(0o600))?;
            let capacity = config.spec.size_mib * 1024 * 1024;
            rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, capacity)?;
            file.sync_all()?;
            fault::checkpoint(root, "volume_allocated", config.attempt)?;
            let mut command = Command::new("mkfs.ext4");
            let quota = match config.spec.filesystem {
                Filesystem::Ext4 => "",
                Filesystem::Ext4Quota => ",quotatype=usrquota",
            };
            command
                .args(["-q", "-F", "-U"])
                .arg(id.to_string())
                .arg("-E")
                .arg(format!(
                    "root_owner={}:{},lazy_itable_init=0,lazy_journal_init=0,nodiscard{quota}",
                    config.spec.uid, config.spec.gid
                ))
                .args(config.spec.filesystem.mkfs_options())
                .arg(&stage)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped());
            let mut formatter = claims.spawn(&mut command)?;
            let mut stderr = formatter
                .stderr
                .take()
                .ok_or_else(|| io::Error::other("formatter diagnostic pipe missing"))?;
            let reader = Builder::new()
                .name("volume-diagnostic".into())
                .stack_size(256 * 1024)
                .spawn(move || -> io::Result<Vec<u8>> {
                    let mut tail = Vec::new();
                    let mut buffer = [0; 1024];
                    loop {
                        let count = stderr.read(&mut buffer)?;
                        if count == 0 {
                            break;
                        }
                        tail.extend_from_slice(&buffer[..count]);
                        if tail.len() > 4096 {
                            tail.drain(..tail.len() - 4096);
                        }
                    }
                    Ok(tail)
                })?;
            let deadline = Instant::now() + Duration::from_secs(180);
            let status = loop {
                if let Some(status) = formatter.try_wait()? {
                    break status;
                }
                if Instant::now() >= deadline {
                    formatter.kill()?;
                    formatter.wait()?;
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "volume formatting deadline expired",
                    ));
                }
                thread::sleep(Duration::from_millis(20));
            };
            let diagnostic = reader
                .join()
                .map_err(|_| io::Error::other("formatter diagnostic worker failed"))??;
            if !status.success() {
                return Err(io::Error::other(format!(
                    "volume formatting failed: {}",
                    String::from_utf8_lossy(&diagnostic).escape_debug()
                )));
            }
            // Some formatter implementations can discard or sparsify the
            // fresh file. Reassert its physical reservation before publication.
            rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, capacity)?;
            file.sync_all()?;
            let metadata = file.metadata()?;
            if metadata.blocks().saturating_mul(512) < capacity {
                return Err(io::Error::other(
                    "volume backing did not retain its full physical allocation",
                ));
            }
            host::atomic_json(
                &proof,
                &Publication {
                    id,
                    attempt: config.attempt,
                    device: metadata.dev(),
                    inode: metadata.ino(),
                    bytes: capacity,
                },
            )?;
            fault::checkpoint(root, "volume_prepared", config.attempt)?;
        }
        let publication: Publication = host::read_json(&proof)?;
        if !data.try_exists()? {
            fs::rename(&stage, &data)?;
            File::open(&path)?.sync_all()?;
        }
        verify_publication(root, id, config.attempt, config.spec.size_mib, &publication)?;
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &data,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
        }
        File::open(&data)?.sync_all()?;
        claims.release()?;
        host::atomic_json(&path.join("ready.json"), &publication)?;
        fault::checkpoint(root, "volume_published", config.attempt)?;
        Ok(())
    })();
    if let Err(error) = &result {
        host::atomic_json(
            &path.join("failed.json"),
            &error.to_string().chars().take(512).collect::<String>(),
        )?;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_storage_does_not_reserve_or_inspect_controller_disk_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let volume = store.create_volume_on(
            crate::domain::RequestId::new(),
            VolumeSpec {
                runtime: Default::default(),
                filesystem: Filesystem::Ext4,
                name: "remote".into(),
                size_mib: 32,
                uid: 0,
                gid: 0,
            },
            Some(crate::domain::NodeId::new()),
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
    fn failed_and_deleting_jobs_reserve_resources_until_the_formatter_terminates() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let mut volume = Volume {
            worker: None,
            id: VolumeId::new(),
            attempt: AttemptId::new(),
            request_id: crate::domain::RequestId::new(),
            spec: VolumeSpec {
                runtime: Default::default(),
                filesystem: Filesystem::Ext4,
                name: "reservation".into(),
                size_mib: 32,
                uid: 0,
                gid: 0,
            },
            state: VolumeState::Creating,
        };
        let path = directory(root.path(), volume.id);
        supervisor::private_directory(&path)?;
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
        assert!(dead(root.path(), &volume)?);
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
    fn volatile_storage_is_rejected_without_modifying_it() {
        let error = check_backend(Path::new("/dev/shm")).err();
        assert!(error.is_some_and(|error| error.kind() == io::ErrorKind::Unsupported));
    }
}
