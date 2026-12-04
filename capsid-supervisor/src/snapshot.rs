use std::{
    fs::{self, File},
    io::{self, ErrorKind},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::{compatibility, guest};
use capsid_error::{Error, Result};
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::{
    AttemptId, MIB, RuntimeMode, TemplateId, checkpoint::Compatibility, mib, time::BootId, versions,
};
use capsid_protocol::{
    CheckpointId, ContentDigest,
    boot::Network,
    checkpoint::{Action, Phase},
};
use capsid_runtime::{
    BootFiles, DiskSource, Purpose, RuntimeConfig,
    firecracker::{
        self, API_SOCKET, PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY, SNAPSHOT_MACHINE,
        SNAPSHOT_MEMORY, VmState,
    },
};
use capsid_transfer::{MANIFEST, open_file};
use serde::{Deserialize, Serialize};

// Bumped when what a snapshot contains, or how a clone uses it, changes.
const FORMAT: u32 = 1;

const BUDGET_BYTES: u64 = 4 * 1024 * MIB;

const MAX_SNAPSHOTS: usize = 16;

// A snapshot that no attempt restored for this long is removed.
const IDLE: Duration = Duration::from_secs(60 * 60);

// A capture that left its staging directory this long ago has died.
const STAGING_GRACE: Duration = Duration::from_secs(10 * 60);

const STAGE: &str = "snapshot-stage";

// Everything that decides the state of a guest that has booted and waits for
// its launch. The attempt is not part of it: a clone binds to its own.
#[derive(Serialize)]
struct Key<'a> {
    format: u32,
    state_record: u32,
    mode: RuntimeMode,
    kernel: &'a ContentDigest,
    runtime: &'a ContentDigest,
    application: &'a ContentDigest,
    vcpus: u8,
    memory_mib: u32,
    writable_mib: u32,
    template: Option<TemplateId>,
    network: Network,
    tcp_ports: Vec<u16>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    key: ContentDigest,
    checkpoint: CheckpointId,
    source_attempt: AttemptId,
    // Snapshots are a cache that is never synced to disk; a host boot ends them.
    host_boot: BootId,
    compatibility: Compatibility,
    memory_bytes: u64,
    machine_bytes: u64,
    disk_bytes: u64,
}

impl Manifest {
    fn stored_bytes(&self) -> u64 {
        self.memory_bytes
            .saturating_add(self.machine_bytes)
            .saturating_add(self.disk_bytes)
    }
}

// The snapshot an attempt may restore from, or capture once it has booted.
pub(crate) struct Plan {
    key: ContentDigest,
    pub(crate) capture: bool,
}

impl Plan {
    pub(crate) fn key(&self) -> &ContentDigest {
        &self.key
    }
}

pub(crate) struct Restore {
    checkpoint: CheckpointId,
    source_attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Use {
    Restored { key: ContentDigest },

    Captured { key: ContentDigest },

    CaptureFailed { reason: String },

    RestoreFailed { reason: String },
}

// A snapshot listed in the snapshot directory, with when an attempt last
// restored it and the bytes it holds.
struct Stored {
    path: PathBuf,
    used: SystemTime,
    bytes: u64,
}

fn directory(state: &Path, key: &ContentDigest) -> PathBuf {
    state.snapshots().join(key.hex())
}

// Only a fresh application boot without attached devices or host-specific
// guest state can be shared: volumes, workspaces, private networks, and GPUs
// make the booted guest depend on the instance.
pub(crate) fn plan(config: &SupervisorConfig, files: &BootFiles) -> Result<Option<Plan>> {
    let launch = config.launch();
    let spec = &config.spec;
    let template = match launch.disk {
        DiskSource::Empty => None,
        DiskSource::Template => config.spec.template.as_ref().map(|disk| disk.id),
        DiskSource::Existing | DiskSource::Checkpoint => return Ok(None),
    };
    if !matches!(config.runtime, RuntimeConfig::Firecracker(_))
        || !matches!(config.purpose, Purpose::Application)
        || !spec.mounts.is_empty()
        || !spec.workspaces.is_empty()
        || !config.startup_workspaces.is_empty()
        || spec.private_network.is_some()
        || config.private_context.is_some()
        || spec.resources.gpus != 0
    {
        return Ok(None);
    }

    let key = Key {
        format: FORMAT,
        state_record: versions::STATE_RECORD,
        mode: config.mode,
        kernel: &files.kernel.digest,
        runtime: &files.runtime.digest,
        application: &files.application.digest,
        vcpus: spec.resources.vcpus,
        memory_mib: spec.resources.memory_mib,
        writable_mib: spec.resources.writable_mib,
        template,
        network: launch.network,
        tcp_ports: spec
            .tcp_ports()?
            .into_iter()
            .map(|port| port.get())
            .collect(),
    };
    Ok(Some(Plan {
        key: ContentDigest::of(&serde_json::to_vec(&key)?),
        capture: false,
    }))
}

fn read_manifest(state: &Path, key: &ContentDigest) -> Result<Option<Manifest>> {
    let manifest: Option<Manifest> =
        capsid_host::read_json_optional(&directory(state, key).join(MANIFEST))?;
    Ok(manifest.filter(|manifest| manifest.version == versions::STATE_RECORD))
}

// Links the snapshot's memory and machine state into the VM root and clones its
// disk to the instance's private disk. None means the attempt boots instead,
// and captures the snapshot once its guest is ready.
pub(crate) fn claim(
    state: &Path,
    config: &SupervisorConfig,
    plan: &mut Plan,
    vm: &Path,
    disk: &Path,
) -> Result<Option<Restore>> {
    let Some(manifest) = read_manifest(state, &plan.key)? else {
        plan.capture = true;
        return Ok(None);
    };
    let firecracker = &config.runtime.firecracker()?.firecracker;
    if manifest.key != plan.key
        || manifest.host_boot != capsid_host::boot_id()?
        || manifest.compatibility != compatibility(firecracker)?
    {
        discard(state, &plan.key)?;
        plan.capture = true;
        return Ok(None);
    }

    let source = directory(state, &plan.key);
    let result = (|| {
        for (name, target, size) in [
            (SNAPSHOT_MEMORY, RESTORE_MEMORY, manifest.memory_bytes),
            (SNAPSHOT_MACHINE, RESTORE_MACHINE, manifest.machine_bytes),
        ] {
            if open_file(&source.join(name))?.metadata()?.len() != size {
                return Err(Error::invalid("snapshot file size does not match"));
            }

            fs::remove_file(vm.join(target)).ignore_not_found()?;
            fs::hard_link(source.join(name), vm.join(target))?;
        }

        let input = open_file(&source.join(PRIVATE_DISK))?;
        if input.metadata()?.len() != manifest.disk_bytes {
            return Err(Error::invalid("snapshot disk size does not match"));
        }

        let staging = disk.with_extension("snapshot.tmp");
        fs::remove_file(&staging).ignore_not_found()?;
        let output = capsid_host::create_private(&staging)?;
        capsid_host::clone_file(&input, &output)?;
        if config.mode == RuntimeMode::Jailed {
            capsid_host::fchown_nobody(&output)?;
        }

        output.sync_all()?;
        capsid_host::rename_durable(&staging, disk)?;
        Ok(())
    })();
    if let Err(error) = result {
        for name in [RESTORE_MEMORY, RESTORE_MACHINE] {
            fs::remove_file(vm.join(name)).ignore_not_found()?;
        }

        // A sweep may have removed the snapshot after its manifest was read.
        if error.is_not_found() {
            plan.capture = true;
            return Ok(None);
        }
        return Err(error);
    }

    // The manifest's modification time records the last restore for the sweep.
    File::open(source.join(MANIFEST))?.set_modified(SystemTime::now())?;
    Ok(Some(Restore {
        checkpoint: manifest.checkpoint,
        source_attempt: manifest.source_attempt,
    }))
}

pub(crate) fn resume(config: &SupervisorConfig, vm: &Path, restore: &Restore) -> Result<()> {
    capsid_checkpoint::restore::resume(
        config,
        vm,
        restore.checkpoint,
        restore.source_attempt,
        false,
    )
}

// Captures a booted guest that waits for its launch. The guest stops its tasks,
// the VM pauses for the memory snapshot and the disk clone, and then continues
// to its own launch. An error after the guest was released leaves the attempt
// usable; Err(Fatal) means the guest could not be released.
pub(crate) fn capture(
    state: &Path,
    config: &SupervisorConfig,
    plan: &Plan,
    vm: &Path,
    disk: &Path,
) -> std::result::Result<bool, Failure> {
    let snapshots = state.snapshots();
    capsid_host::private_directory(&snapshots).map_err(|error| Failure::Skipped(error.into()))?;
    let published = directory(state, &plan.key);
    let staging = snapshots.join(format!(".{}.capture", plan.key.hex()));
    match fs::create_dir(&staging) {
        Ok(()) => {}
        // Another attempt with the same key is capturing it.
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(Failure::Skipped(error.into())),
    }

    let result = (|| {
        if published.try_exists()? {
            return Ok(false);
        }

        let memory_bytes = mib(u64::from(config.spec.resources.memory_mib));
        make_room(state, memory_bytes)?;
        let firecracker = &config
            .runtime
            .firecracker()
            .map_err(Error::from)?
            .firecracker;
        let compatibility = compatibility(firecracker)?;
        let stage = vm.join(STAGE);
        fs::remove_dir_all(&stage).ignore_not_found()?;
        capsid_host::private_directory(&stage).map_err(Error::from)?;
        if config.mode == RuntimeMode::Jailed {
            capsid_host::chown_nobody(&stage)?;
        }

        let mut manifest = freeze(config, vm, &stage, disk, &staging, compatibility)?;
        manifest.key = plan.key.clone();
        for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE] {
            fs::rename(stage.join(name), staging.join(name))?;
        }

        fs::remove_dir(&stage)?;
        for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK] {
            fs::set_permissions(staging.join(name), fs::Permissions::from_mode(0o400))?;
            if config.mode == RuntimeMode::Jailed {
                capsid_host::chown_nobody(&staging.join(name))?;
            }
        }

        capsid_host::atomic_json(&staging.join(MANIFEST), &manifest)?;
        fs::rename(&staging, &published)?;
        Ok(true)
    })();
    match result {
        Ok(captured) => {
            fs::remove_dir_all(&staging)
                .ignore_not_found()
                .map_err(Failure::skipped)?;
            Ok(captured)
        }
        Err(failure) => {
            // The capture failure is what the attempt reports; leftover
            // staging is removed by the next capture or by the sweep.
            let _ = fs::remove_dir_all(&staging);
            let _ = fs::remove_dir_all(vm.join(STAGE));
            Err(failure)
        }
    }
}

pub(crate) enum Failure {
    // The guest continues; the attempt boots without a snapshot.
    Skipped(Error),

    // The guest may still be paused or stopped by its barrier.
    Fatal(Error),
}

impl Failure {
    fn skipped(error: impl Into<Error>) -> Self {
        Self::Skipped(error.into())
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Skipped(error)
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Skipped(error.into())
    }
}

fn freeze(
    config: &SupervisorConfig,
    vm: &Path,
    stage: &Path,
    disk: &Path,
    staging: &Path,
    compatibility: Compatibility,
) -> std::result::Result<Manifest, Failure> {
    let checkpoint = CheckpointId::new();
    let api = vm.join(API_SOCKET);
    let mut prepared = false;
    let snapshot = (|| {
        let status = guest(config, vm, Action::Prepare { checkpoint })?;
        prepared = true;
        if status.phase != Phase::Quiesced || status.checkpoint != checkpoint {
            return Err(Error::invalid("guest did not confirm its boot barrier"));
        }

        let path = |name: &str| {
            if config.mode == RuntimeMode::Jailed {
                format!("/{STAGE}/{name}")
            } else {
                format!("{STAGE}/{name}")
            }
        };
        firecracker::set_state(&api, VmState::Paused)?;
        firecracker::create_snapshot(&api, &path(SNAPSHOT_MACHINE), &path(SNAPSHOT_MEMORY))?;
        // The disk must be cloned while the VCPUs are paused so that it matches
        // the memory snapshot's page cache.
        let input = open_file(disk)?;
        let output = capsid_host::create_private(&staging.join(PRIVATE_DISK))?;
        capsid_host::clone_file(&input, &output)?;
        Ok(Manifest {
            version: versions::STATE_RECORD,
            key: ContentDigest::of(b""),
            checkpoint,
            source_attempt: config.attempt,
            host_boot: capsid_host::boot_id()?,
            compatibility,
            memory_bytes: open_file(&stage.join(SNAPSHOT_MEMORY))?.metadata()?.len(),
            machine_bytes: open_file(&stage.join(SNAPSHOT_MACHINE))?.metadata()?.len(),
            disk_bytes: input.metadata()?.len(),
        })
    })();
    // A failed Prepare may still have left a barrier that refuses the launch.
    let release = (|| {
        if firecracker::state(&api)? == Some(VmState::Paused) {
            firecracker::set_state(&api, VmState::Resumed)?;
        }

        match guest(config, vm, Action::Cancel { checkpoint }) {
            Ok(status) if status.phase == Phase::Running => Ok(()),
            Ok(_) => Err(Error::invalid("guest did not release its boot barrier")),
            // A Prepare the guest refused left no barrier to cancel.
            Err(_) if !prepared => Ok(()),
            Err(error) => Err(error),
        }
    })();
    if let Err(error) = release {
        return Err(Failure::Fatal(error));
    }
    snapshot.map_err(Failure::Skipped)
}

// Removes the least recently restored snapshots until one more of this size fits.
fn make_room(state: &Path, memory_bytes: u64) -> Result<()> {
    let mut snapshots = list(state)?;
    snapshots.sort_by_key(|stored| stored.used);
    let mut total: u64 = snapshots.iter().map(|stored| stored.bytes).sum();
    let needed = memory_bytes.saturating_mul(2);
    let mut index = 0;
    while (total.saturating_add(needed) > BUDGET_BYTES || snapshots.len() - index >= MAX_SNAPSHOTS)
        && index < snapshots.len()
    {
        let stored = &snapshots[index];
        fs::remove_dir_all(&stored.path).ignore_not_found()?;
        total = total.saturating_sub(stored.bytes);
        index += 1;
    }

    if total.saturating_add(needed) > BUDGET_BYTES {
        return Err(Error::quota(
            "the snapshot budget cannot hold this guest's memory",
        ));
    }
    Ok(())
}

fn list(state: &Path) -> Result<Vec<Stored>> {
    let mut snapshots = Vec::new();
    let Some(entries) = fs::read_dir(state.snapshots()).ignore_not_found()? else {
        return Ok(snapshots);
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }

        let path = entry.path();
        let manifest = path.join(MANIFEST);
        let (used, bytes) = match fs::metadata(&manifest).ignore_not_found()? {
            Some(metadata) => {
                // An unreadable manifest counts as empty; the sweep removes it once idle.
                let bytes = capsid_host::read_json::<Manifest>(&manifest)
                    .map_or(0, |manifest| manifest.stored_bytes());
                (metadata.modified()?, bytes)
            }
            None => (SystemTime::UNIX_EPOCH, 0),
        };
        snapshots.push(Stored { path, used, bytes });
    }
    Ok(snapshots)
}

// The number of snapshots this host keeps and the bytes they hold.
pub fn usage(state: &Path) -> Result<(usize, u64)> {
    let snapshots = list(state)?;
    Ok((
        snapshots.len(),
        snapshots.iter().map(|stored| stored.bytes).sum(),
    ))
}

fn discard(state: &Path, key: &ContentDigest) -> Result<()> {
    fs::remove_dir_all(directory(state, key)).ignore_not_found()?;
    Ok(())
}

pub(crate) fn discard_plan(state: &Path, plan: &Plan) -> Result<()> {
    discard(state, &plan.key)
}

// Removes snapshots that no attempt restored within IDLE and staging that a
// dead capture left behind. A clone links what it uses, so removal never
// pulls files from under a running VM.
pub fn sweep(state: &Path) -> Result<usize> {
    let now = SystemTime::now();
    let mut removed = 0;
    for stored in list(state)? {
        if now.duration_since(stored.used).unwrap_or_default() >= IDLE {
            fs::remove_dir_all(stored.path).ignore_not_found()?;
            removed += 1;
        }
    }

    let Some(entries) = fs::read_dir(state.snapshots()).ignore_not_found()? else {
        return Ok(removed);
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with('.')
            && now
                .duration_since(entry.metadata()?.modified()?)
                .unwrap_or_default()
                >= STAGING_GRACE
        {
            fs::remove_dir_all(entry.path()).ignore_not_found()?;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, File},
        path::{Path, PathBuf},
        time::{Duration, SystemTime},
    };

    use capsid_host::StateLayout;
    use capsid_model::{
        AttemptId, MIB,
        checkpoint::{Artifact, Compatibility},
        versions,
    };
    use capsid_protocol::{CheckpointId, ContentDigest};
    use capsid_transfer::MANIFEST;

    use crate::{
        snapshot::{IDLE, Manifest, STAGING_GRACE, make_room, sweep},
        testing::Result,
    };

    fn manifest(bytes: u64) -> Result<Manifest> {
        Ok(Manifest {
            version: versions::STATE_RECORD,
            key: ContentDigest::of(b"key"),
            checkpoint: CheckpointId::new(),
            source_attempt: AttemptId::new(),
            host_boot: capsid_host::boot_id()?,
            compatibility: Compatibility {
                uid: 0,
                architecture: String::new(),
                kernel: String::new(),
                cpu_digest: ContentDigest::of(b"cpu"),
                firecracker: Artifact {
                    size_bytes: 0,
                    digest: ContentDigest::of(b"vmm"),
                },
            },
            memory_bytes: bytes,
            machine_bytes: 0,
            disk_bytes: 0,
        })
    }

    fn publish(state: &Path, name: &str, bytes: u64, used: SystemTime) -> Result<PathBuf> {
        let path = state.snapshots().join(name);
        fs::create_dir_all(&path)?;
        capsid_host::atomic_json(&path.join(MANIFEST), &manifest(bytes)?)?;
        File::open(path.join(MANIFEST))?.set_modified(used)?;
        Ok(path)
    }

    #[test]
    fn test_room_for_a_capture_removes_the_least_recently_restored_snapshots() -> Result {
        let state = tempfile::tempdir()?;
        let now = SystemTime::now();
        let gib = 1024 * MIB;
        let old = publish(state.path(), "old", 3 * gib, now - Duration::from_secs(60))?;
        let new = publish(state.path(), "new", gib, now)?;
        make_room(state.path(), gib / 2)?;
        assert!(!old.exists());
        assert!(new.exists());
        assert!(make_room(state.path(), 4 * gib).is_err());
        Ok(())
    }

    #[test]
    fn test_a_sweep_removes_idle_snapshots_and_dead_staging() -> Result {
        let state = tempfile::tempdir()?;
        let now = SystemTime::now();
        let idle = publish(state.path(), "idle", 1, now - IDLE - Duration::from_secs(1))?;
        let used = publish(state.path(), "used", 1, now)?;
        let staging = state.path().snapshots().join(".dead.capture");
        fs::create_dir_all(&staging)?;
        File::open(&staging)?.set_modified(now - STAGING_GRACE - Duration::from_secs(1))?;
        let live = state.path().snapshots().join(".live.capture");
        fs::create_dir_all(&live)?;
        assert_eq!(sweep(state.path())?, 1);
        assert!(!idle.exists());
        assert!(used.exists());
        assert!(!staging.exists());
        assert!(live.exists());
        Ok(())
    }
}
