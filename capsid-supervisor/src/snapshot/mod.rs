pub(crate) mod gvisor;

use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, File},
    io::{self, ErrorKind},
    num::NonZero,
    os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt},
    path::{Path, PathBuf},
    result,
    time::{Duration, Instant, SystemTime},
};

use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::{
    self as checkpoint, Gate, compatibility,
    keys::{self, host_key},
    opened, restore,
};
use capsid_core::{IgnoreNotFound, Scratch, files, units::mib};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, STAGING_GRACE, StateRoot, secret::SealingKey};
use capsid_model::{
    AttemptId, InstanceSpec, Name, ProjectId, RuntimeMode, checkpoint::Compatibility, time::BootId,
    versions,
};
use capsid_protocol::{CheckpointId, ContentDigest, boot::Network};
use capsid_runtime::{
    BootFiles, Channel, DiskSource, Process, Purpose, RuntimeConfig,
    firecracker::{
        PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
    },
    host::remove_root,
};
use capsid_transfer::{MANIFEST, open_file};
use serde::{Deserialize, Serialize};

// Bumped when what a snapshot contains, or how a clone uses it, changes.
const FORMAT: u32 = 4;

// Snapshots take at most one part in this many of the disk that nothing else
// uses.
const DISK_SHARE: u64 = 4;

const MAX_SNAPSHOTS: usize = 16;

// A snapshot that no attempt restored for this long is removed.
const IDLE: Duration = Duration::from_hours(1);

// The same for one that was taken after an application's setup.
const SETUP_IDLE: Duration = Duration::from_hours(24);

const STAGE: &str = "snapshot-stage";

// Why a snapshot was dropped that nothing should capture again.
const FAILURE: &str = "failure.json";

// Sandboxes share it while they load the snapshot.
const LOCK: &str = "lock";

// Everything that decides the state of a guest that has booted and waits for
// its launch. The attempt is not part of it: a clone binds to its own.
#[derive(Serialize)]
struct Key<'a> {
    format: u32,
    state_record: u32,
    mode: RuntimeMode,
    // A VM's kernel and agent, or the programs that run a gVisor sandbox.
    programs: Vec<&'a ContentDigest>,
    application: &'a ContentDigest,
    vcpus: u8,
    memory_mib: u32,
    writable_mib: u32,
    network: Network,
    tcp_ports: Vec<u16>,
    setup: Option<Setup<'a>>,
}

// What else decides the state of an application that has finished its setup.
// No two projects share a snapshot, and no two revisions of a function.
#[derive(Serialize)]
struct Setup<'a> {
    project: ProjectId,
    spec: &'a InstanceSpec,
    environment: &'a BTreeMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    schema_version: u32,
    key: ContentDigest,
    checkpoint: CheckpointId,
    source_attempt: AttemptId,
    after_setup: bool,
    // Snapshots are a cache that is never synced to disk; a host boot ends them.
    host_boot_id: BootId,
    // Of a VM; the key names the programs of a gVisor sandbox.
    compatibility: Option<Compatibility>,
    // In the channel directory of a gVisor sandbox.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sockets: Vec<String>,
    // The digest of the host key that sealed a VM's snapshot after its setup,
    // which holds what the setup read. A booted guest's holds nothing of its
    // launch and stays plain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_key: Option<ContentDigest>,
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

    fn idle(&self) -> Duration {
        if self.after_setup { SETUP_IDLE } else { IDLE }
    }
}

// The snapshot an attempt may restore from, or capture once it has booted.
pub(crate) struct Plan {
    key: ContentDigest,
    after_setup: bool,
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
    key: ContentDigest,
    pub(crate) after_setup: bool,
    pub(crate) sockets: Vec<String>,
    // Keeps the files that a gVisor sandbox loads; a VM has links of its own.
    hold: Option<FileLock>,
}

impl Restore {
    pub(crate) fn release(&mut self) {
        self.hold = None;
    }

    pub(crate) fn key(&self) -> &ContentDigest {
        &self.key
    }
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
    idle: Duration,
}

fn directory(state: &StateRoot, key: &ContentDigest) -> PathBuf {
    state.snapshots().join(key.hex())
}

// Only a fresh application boot without attached devices or host-specific
// guest state can be shared: volumes, workspaces, private networks, and most
// GPUs make the booted guest depend on the instance.
pub(crate) fn plan(config: &SupervisorConfig, files: &BootFiles) -> Result<Option<Plan>> {
    planned(config, &Programs::of(files), None)
}

pub(crate) struct Programs<'a> {
    run: Vec<&'a ContentDigest>,
    application: &'a ContentDigest,
}

impl<'a> Programs<'a> {
    pub(crate) fn of(files: &'a BootFiles) -> Self {
        Self {
            run: vec![&files.kernel.digest, &files.runtime.digest],
            application: &files.application.digest,
        }
    }

    pub(crate) fn gvisor(config: &'a SupervisorConfig, programs: &'a ContentDigest) -> Self {
        Self {
            run: vec![programs],
            application: &config.spec.image,
        }
    }
}

// For an application that says when it is set up.
pub(crate) fn plan_setup(
    config: &SupervisorConfig,
    programs: &Programs<'_>,
    environment: &BTreeMap<String, String>,
) -> Result<Option<Plan>> {
    if !config.spec.process.snapshot || !config.spec.datasets.is_empty() {
        return Ok(None);
    }

    let mut spec = config.spec.clone();
    // Each sandbox has a name of its own.
    spec.name = Name::create("sandbox")?;
    let setup = Setup {
        project: config.project,
        spec: &spec,
        environment,
    };
    planned(config, programs, Some(setup))
}

fn planned(
    config: &SupervisorConfig,
    programs: &Programs<'_>,
    setup: Option<Setup<'_>>,
) -> Result<Option<Plan>> {
    let after_setup = setup.is_some();
    let launch = config.launch();
    let spec = &config.spec;
    if launch.disk != DiskSource::Empty
        || !matches!(config.purpose, Purpose::Application)
        || !spec.mounts.is_empty()
        || matches!(config.runtime, RuntimeConfig::Firecracker(_)) && !spec.datasets.is_empty()
        || !spec.workspaces.is_empty()
        || !config.startup_workspaces.is_empty()
        || spec.private_network.is_some()
        || config.private_context.is_some()
        || spec.resources.gpu.is_some() && !gpu_state_is_moved(config, after_setup)
    {
        return Ok(None);
    }

    let key = Key {
        format: FORMAT,
        state_record: versions::STATE_RECORD,
        mode: config.mode,
        programs: programs.run.clone(),
        application: programs.application,
        vcpus: spec.resources.vcpus,
        memory_mib: spec.resources.memory_mib,
        writable_mib: spec.resources.writable_mib,
        network: launch.network,
        tcp_ports: spec.tcp_ports()?.into_iter().map(NonZero::get).collect(),
        setup,
    };
    Ok(Some(Plan {
        after_setup,
        key: ContentDigest::of(&serde_json::to_vec(&key)?),
        capture: false,
    }))
}

// An application that stops itself has moved what it had on its GPU into memory,
// from where it goes back to the same one. The environment in the key names it.
fn gpu_state_is_moved(config: &SupervisorConfig, after_setup: bool) -> bool {
    after_setup
        && matches!(config.runtime, RuntimeConfig::Gvisor(_))
        && config
            .gpus
            .as_ref()
            .is_some_and(|gpus| gpus.devices.len() == 1)
}

fn read_manifest(state: &StateRoot, key: &ContentDigest) -> Result<Option<Manifest>> {
    let manifest: Option<Manifest> =
        capsid_host::read_json_optional(&directory(state, key).join(MANIFEST))?;
    Ok(manifest.filter(|manifest| manifest.schema_version == versions::STATE_RECORD))
}

// Links the snapshot's memory and machine state into the VM root and clones its
// disk to the instance's private disk. None means the attempt boots instead,
// and captures the snapshot once its guest is ready.
pub(crate) fn claim(
    state: &StateRoot,
    config: &SupervisorConfig,
    plan: &mut Plan,
    vm: &Path,
    disk: &Path,
) -> Result<Option<Restore>> {
    let Some(manifest) = read_manifest(state, &plan.key)? else {
        plan.capture = true;
        return Ok(None);
    };
    let host = match &config.runtime {
        RuntimeConfig::Firecracker(settings) => Some(compatibility(&settings.firecracker)?),
        _ => None,
    };
    if manifest.key != plan.key
        || manifest.host_boot_id != capsid_host::boot_id()?
        || manifest.compatibility != host
    {
        discard(state, &plan.key)?;
        plan.capture = true;
        return Ok(None);
    }

    let key = match opening(state, &manifest)? {
        Opening::Plain => None,
        Opening::Sealed(key) => Some(key),
        Opening::Stale => {
            discard(state, &plan.key)?;
            plan.capture = true;
            return Ok(None);
        }
    };
    let source = directory(state, &plan.key);
    let mut hold = None;
    let result = (|| {
        if host.is_none() {
            hold = capsid_host::try_lock_file_shared(&source.join(LOCK))?;
            // Who has the lock alone removes the snapshot, and the manifest first.
            if hold.is_none() || read_manifest(state, &plan.key)?.is_none() {
                return Err(Error::not_found("the snapshot is being removed"));
            }
            return gvisor::claim(state, config, &source, &manifest, disk);
        }

        for (name, size) in [
            (SNAPSHOT_MEMORY, manifest.memory_bytes),
            (SNAPSHOT_MACHINE, manifest.machine_bytes),
            (PRIVATE_DISK, manifest.disk_bytes),
        ] {
            if open_file(&source.join(name))?.metadata()?.len() != size {
                return Err(Error::invalid("snapshot file size does not match"));
            }
        }

        // Clones of a sealed snapshot share one opened copy of it, as clones
        // of a plain one share the snapshot's own files.
        let (plain, _opening) = match &key {
            None => (source.clone(), None),
            Some(key) => {
                let (opened, lock) = open_once(&source, &manifest, key, config.mode)?;
                (opened, Some(lock))
            }
        };
        for (name, target) in [
            (SNAPSHOT_MEMORY, RESTORE_MEMORY),
            (SNAPSHOT_MACHINE, RESTORE_MACHINE),
        ] {
            fs::remove_file(vm.join(target)).ignore_not_found()?;
            fs::hard_link(plain.join(name), vm.join(target))?;
        }

        let staging = Scratch::new(disk.with_extension("snapshot.tmp"));
        fs::remove_file(staging.path()).ignore_not_found()?;
        let output = capsid_host::clone_private(&plain.join(PRIVATE_DISK), staging.path(), None)?;
        if config.mode == RuntimeMode::Jailed {
            capsid_host::fchown_nobody(&output)?;
        }

        output.sync_all()?;
        capsid_host::rename_durable(staging.path(), disk)?;
        Ok(())
    })();
    if let Err(error) = result {
        if host.is_none() {
            gvisor::unclaim(state, config)?;
        } else {
            for name in [RESTORE_MEMORY, RESTORE_MACHINE] {
                fs::remove_file(vm.join(name)).ignore_not_found()?;
            }
        }

        // A sweep may have removed the snapshot after its manifest was read.
        if error.is_not_found() {
            plan.capture = true;
            return Ok(None);
        }
        return Err(error);
    }

    // The manifest's modification time records the last restore for the sweep.
    if let Some(manifest) = File::open(source.join(MANIFEST)).ignore_not_found()? {
        manifest.set_modified(SystemTime::now())?;
    }

    Ok(Some(Restore {
        checkpoint: manifest.checkpoint,
        source_attempt: manifest.source_attempt,
        key: plan.key.clone(),
        after_setup: plan.after_setup,
        sockets: manifest.sockets,
        hold,
    }))
}

// The plaintext of a sealed snapshot, which its clones link while it lasts;
// the sweep removes it once no clone has linked it for a while.
const OPENED: &str = "opened";

// Held while the opened copy is made, linked, or removed.
const OPENING: &str = "opening.lock";

fn open_once(
    source: &Path,
    manifest: &Manifest,
    key: &SealingKey,
    mode: RuntimeMode,
) -> Result<(PathBuf, FileLock)> {
    let opened = source.join(OPENED);
    let lock = capsid_host::lock_file(&source.join(OPENING))?;
    if opened.try_exists()? {
        return Ok((opened, lock));
    }

    let staging = source.join(format!(".{OPENED}"));
    remove_root(&staging)?;
    files::private_directory(&staging)?;
    for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK] {
        let file = keys::open(
            key,
            keys::binding(manifest.checkpoint, name)?,
            &source.join(name),
            &staging.join(name),
        )?;
        if name == PRIVATE_DISK {
            continue;
        }

        if mode == RuntimeMode::Jailed {
            capsid_host::fchown_nobody(&file)?;
        }

        file.set_permissions(fs::Permissions::from_mode(0o400))?;
    }

    capsid_host::rename_durable(&staging, &opened)?;
    Ok((opened, lock))
}

// Removes a snapshot's opened copy that no clone has linked for a while.
fn drop_unused_opened(snapshot: &Path) -> Result<()> {
    let opened = snapshot.join(OPENED);
    if !opened.try_exists()? || !opened::unused_for(&opened, opened::IDLE)? {
        return Ok(());
    }

    if let Some(_lock) = capsid_host::try_lock_file(&snapshot.join(OPENING))?
        && opened::unused_for(&opened, opened::IDLE)?
    {
        remove_root(&opened)?;
    }
    Ok(())
}

// The unit of `st_blocks`.
const BLOCK_BYTES: u64 = 512;

// Blocks taken by a snapshot's opened copy.
fn opened_bytes(snapshot: &Path) -> Result<u64> {
    let mut bytes = 0_u64;
    let Some(entries) = fs::read_dir(snapshot.join(OPENED)).ignore_not_found()? else {
        return Ok(0);
    };
    for entry in entries {
        // The copy may be swept while this counts.
        if let Some(metadata) = entry?.metadata().ignore_not_found()? {
            bytes = bytes.saturating_add(metadata.blocks().saturating_mul(BLOCK_BYTES));
        }
    }
    Ok(bytes)
}

enum Opening {
    Plain,
    Sealed(SealingKey),
    // Sealed under a key that this host no longer has.
    Stale,
}

fn opening(state: &StateRoot, manifest: &Manifest) -> Result<Opening> {
    let Some(digest) = &manifest.host_key else {
        return Ok(Opening::Plain);
    };
    Ok(match host_key(state)? {
        Some(key) if &ContentDigest::of(key.expose()) == digest => Opening::Sealed(key),
        _ => Opening::Stale,
    })
}

pub(crate) fn resume(
    state: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
    restore: &Restore,
    gate: &Gate,
) -> Result<()> {
    if matches!(config.runtime, RuntimeConfig::Gvisor(_)) {
        return restore::rebind(
            config,
            &Channel::of(state, &config.launch()),
            restore.checkpoint,
            restore.source_attempt,
            restore.after_setup,
            Instant::now() + restore::LOAD_TIMEOUT,
            gate,
        );
    }

    restore::resume(
        config,
        vm,
        restore.checkpoint,
        restore.source_attempt,
        restore.after_setup,
        false,
        gate,
    )
}

// Captures a booted guest that waits for its launch. The guest stops its tasks,
// the VM pauses for the memory snapshot and the disk clone, and then continues
// to its own launch. An error after the guest was released leaves the attempt
// usable; Err(Fatal) means the guest could not be released.
pub(crate) fn capture(
    state: &StateRoot,
    config: &SupervisorConfig,
    process: &mut Process,
    plan: &Plan,
    vm: &Path,
    disk: &Path,
    gate: &Gate,
) -> result::Result<bool, Failure> {
    let snapshots = state.snapshots();
    files::private_directory(&snapshots).map_err(|error| Failure::Skipped(error.into()))?;
    let published = directory(state, &plan.key);
    let staging = snapshots.join(format!(".{}.capture", plan.key.hex()));
    match DirBuilder::new().mode(0o700).create(&staging) {
        Ok(()) => {}
        // Another attempt with the same key is capturing it.
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(Failure::Skipped(error.into())),
    }

    let staging = Scratch::new(staging);
    let result = (|| {
        if published.try_exists()? {
            return Ok(false);
        }

        let resources = &config.spec.resources;
        let most = mib(u64::from(resources.memory_mib))
            .saturating_add(mib(u64::from(resources.writable_mib)));
        make_room(state, most, capsid_host::available_disk_bytes(&snapshots)?)?;
        if matches!(config.runtime, RuntimeConfig::Gvisor(_)) {
            let mut manifest = gvisor::freeze(state, config, process, disk, staging.path(), gate)?;
            manifest.key = plan.key.clone();
            capsid_host::atomic_json(&staging.path().join(MANIFEST), &manifest)?;
            return Ok(true);
        }

        let firecracker = &config
            .runtime
            .firecracker()
            .map_err(Error::from)?
            .firecracker;
        let compatibility = compatibility(firecracker)?;
        let key = if plan.after_setup {
            Some(host_key(state)?.ok_or_else(|| {
                Error::unsupported("this host has no key in memory to seal setup snapshots")
            })?)
        } else {
            None
        };
        let stage = vm.join(STAGE);
        fs::remove_dir_all(&stage).ignore_not_found()?;
        files::private_directory(&stage).map_err(Error::from)?;
        if config.mode == RuntimeMode::Jailed {
            capsid_host::chown_nobody(&stage)?;
        }

        let directory = staging.path();
        let mut manifest = freeze(
            config,
            vm,
            disk,
            directory,
            compatibility,
            key.as_ref(),
            gate,
        )?;
        manifest.key = plan.key.clone();
        manifest.after_setup = plan.after_setup;
        for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE] {
            match &key {
                Some(key) => {
                    keys::seal(
                        key,
                        keys::binding(manifest.checkpoint, name)?,
                        &stage.join(name),
                        &directory.join(name),
                    )?;
                    fs::remove_file(stage.join(name))?;
                }
                None => fs::rename(stage.join(name), directory.join(name))?,
            }
        }

        fs::remove_dir(&stage)?;
        if let Some(key) = &key {
            manifest.host_key = Some(ContentDigest::of(key.expose()));
            manifest.memory_bytes = fs::metadata(directory.join(SNAPSHOT_MEMORY))?.len();
            manifest.machine_bytes = fs::metadata(directory.join(SNAPSHOT_MACHINE))?.len();
        }

        for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK] {
            fs::set_permissions(directory.join(name), fs::Permissions::from_mode(0o400))?;
            // A VMM reads a plain snapshot's files where they are.
            if key.is_none() && config.mode == RuntimeMode::Jailed {
                capsid_host::chown_nobody(&directory.join(name))?;
            }
        }

        capsid_host::atomic_json(&directory.join(MANIFEST), &manifest)?;
        Ok(true)
    })();
    match result {
        Ok(true) => {
            staging.persist(&published)?;
            Ok(true)
        }
        Ok(false) => Ok(false),
        Err(failure) => {
            // The capture failure is what the attempt reports.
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
    disk: &Path,
    staging: &Path,
    compatibility: Compatibility,
    key: Option<&SealingKey>,
    gate: &Gate,
) -> result::Result<Manifest, Failure> {
    let checkpoint = CheckpointId::new();
    let stage = vm.join(STAGE);
    let mut prepared = false;
    let snapshot = (|| {
        let status = checkpoint::prepare(config, vm, checkpoint, true, gate)?;
        prepared = true;
        checkpoint::confirm_quiesced(config, &status, checkpoint)?;
        checkpoint::pause_and_snapshot(vm, STAGE, gate)?;
        // The disk must be copied while the VCPUs are paused so that it matches
        // the memory snapshot's page cache.
        let target = staging.join(PRIVATE_DISK);
        match key {
            Some(key) => keys::seal(key, keys::binding(checkpoint, PRIVATE_DISK)?, disk, &target)?,
            None => {
                capsid_host::clone_private(disk, &target, None)?;
            }
        }
        Ok(Manifest {
            schema_version: versions::STATE_RECORD,
            key: ContentDigest::of(b""),
            checkpoint,
            source_attempt: config.attempt,
            after_setup: false,
            host_boot_id: capsid_host::boot_id()?,
            compatibility: Some(compatibility),
            sockets: Vec::new(),
            memory_bytes: open_file(&stage.join(SNAPSHOT_MEMORY))?.metadata()?.len(),
            machine_bytes: open_file(&stage.join(SNAPSHOT_MACHINE))?.metadata()?.len(),
            disk_bytes: fs::metadata(&target)?.len(),
            host_key: None,
        })
    })();
    // A failed Prepare may still have left a barrier that refuses the launch.
    let release = match checkpoint::release(config, vm, checkpoint, false, gate) {
        // A Prepare the guest refused left no barrier to cancel.
        Err(_) if !prepared => Ok(()),
        released => released,
    };
    if let Err(error) = release {
        return Err(Failure::Fatal(error));
    }
    snapshot.map_err(Failure::Skipped)
}

// Removes the least recently restored snapshots until one more of this size fits.
fn make_room(state: &StateRoot, needed: u64, free: u64) -> Result<()> {
    let mut snapshots = list(state)?;
    snapshots.sort_by_key(|stored| stored.used);
    let mut total: u64 = snapshots.iter().map(|stored| stored.bytes).sum();
    let budget = free.saturating_add(total) / DISK_SHARE;
    if needed > budget {
        return Err(Error::quota_exceeded(
            "the disk has no room for a snapshot of this guest",
        ));
    }

    let mut index = 0;
    while (total.saturating_add(needed) > budget || snapshots.len() - index >= MAX_SNAPSHOTS)
        && index < snapshots.len()
    {
        let stored = &snapshots[index];
        if remove(&stored.path)? {
            total = total.saturating_sub(stored.bytes);
        }

        index += 1;
    }

    if total.saturating_add(needed) > budget {
        return Err(Error::quota_exceeded(
            "the snapshots that could make room are in use",
        ));
    }
    Ok(())
}

fn list(state: &StateRoot) -> Result<Vec<Stored>> {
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
        let (used, bytes, idle) = match fs::metadata(&manifest).ignore_not_found()? {
            Some(metadata) => {
                // An unreadable manifest counts as empty; the sweep removes it once idle.
                let (bytes, idle) = capsid_host::read_json::<Manifest>(&manifest)
                    .map_or((0, IDLE), |manifest| {
                        (manifest.stored_bytes(), manifest.idle())
                    });
                (metadata.modified()?, bytes, idle)
            }
            // `fail` left it.
            None => match fs::metadata(&path).ignore_not_found()? {
                Some(metadata) => (metadata.modified()?, 0, SETUP_IDLE),
                None => continue,
            },
        };
        let bytes = bytes.saturating_add(opened_bytes(&path)?);
        snapshots.push(Stored {
            path,
            used,
            bytes,
            idle,
        });
    }
    Ok(snapshots)
}

// The number of snapshots this host keeps and the bytes they hold.
pub fn usage(state: &StateRoot) -> Result<(usize, u64)> {
    let snapshots = list(state)?;
    Ok((
        snapshots.len(),
        snapshots.iter().map(|stored| stored.bytes).sum(),
    ))
}

fn discard(state: &StateRoot, key: &ContentDigest) -> Result<()> {
    remove(&directory(state, key))?;
    Ok(())
}

// Removes a snapshot unless a sandbox is loading it, and says whether it's gone.
// Without its manifest, no other sandbox starts to.
fn remove(path: &Path) -> Result<bool> {
    let Some(lock) = empty(path)? else {
        return Ok(!path.try_exists()?);
    };
    remove_root(path)?;
    drop(lock);
    Ok(true)
}

// Takes everything out of a snapshot but the note that it failed.
fn empty(path: &Path) -> Result<Option<FileLock>> {
    fs::remove_file(path.join(MANIFEST)).ignore_not_found()?;
    if !path.try_exists()? {
        return Ok(None);
    }

    let Some(lock) = capsid_host::try_lock_file(&path.join(LOCK))? else {
        return Ok(None);
    };
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name() != FAILURE && entry.file_name() != LOCK {
            // The guest chose the modes of the files that it wrote.
            remove_root(&entry.path())?;
        }
    }
    Ok(Some(lock))
}

// Drops a snapshot that failed. One that was taken after a setup leaves its empty
// directory, so that nothing captures it again for a while: some programs can't
// go on from a copy.
pub(crate) fn fail(state: &StateRoot, restore: &Restore, reason: &str) -> Result<()> {
    if !restore.after_setup {
        return discard(state, &restore.key);
    }

    let blocked = directory(state, &restore.key);
    files::private_directory(&blocked)?;
    capsid_host::atomic_json(&blocked.join(FAILURE), &reason)?;
    // The sweep tries again if another sandbox is loading it.
    empty(&blocked)?;
    Ok(())
}

// Removes snapshots that no attempt restored within IDLE and staging that a
// dead capture left behind. A clone links what it uses, so removal never
// pulls files from under a running VM.
pub fn sweep(state: &StateRoot) -> Result<usize> {
    let now = SystemTime::now();
    let mut removed = 0;
    for stored in list(state)? {
        if now.duration_since(stored.used).unwrap_or_default() >= stored.idle {
            removed += usize::from(remove(&stored.path)?);
        } else if stored.path.join(FAILURE).try_exists()? {
            empty(&stored.path)?;
        } else if !stored.path.join(MANIFEST).try_exists()? {
            removed += usize::from(remove(&stored.path)?);
        } else {
            drop_unused_opened(&stored.path)?;
        }
    }

    let Some(entries) = fs::read_dir(state.snapshots()).ignore_not_found()? else {
        return Ok(removed);
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with('.')
            && capsid_host::older_than(&entry.path(), STAGING_GRACE)?
        {
            remove_root(&entry.path())?;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, File},
        os::unix::fs::PermissionsExt as _,
        path::PathBuf,
        time::{Duration, SystemTime},
    };

    use capsid_checkpoint::keys;
    use capsid_core::{testing::Result, units::MIB};
    use capsid_host::{STAGING_GRACE, StateRoot, secret::KeyDirectory};
    use capsid_model::{
        AttemptId,
        checkpoint::{Artifact, Compatibility},
        versions,
    };
    use capsid_protocol::{CheckpointId, ContentDigest};
    use capsid_transfer::MANIFEST;

    use crate::snapshot::{IDLE, LOCK, Manifest, Opening, make_room, opening, remove, sweep};

    fn manifest(bytes: u64) -> Result<Manifest> {
        Ok(Manifest {
            schema_version: versions::STATE_RECORD,
            key: ContentDigest::of(b"key"),
            checkpoint: CheckpointId::new(),
            source_attempt: AttemptId::new(),
            after_setup: false,
            host_boot_id: capsid_host::boot_id()?,
            compatibility: Some(Compatibility {
                uid: 0,
                architecture: String::new(),
                kernel: String::new(),
                cpu_digest: ContentDigest::of(b"cpu"),
                firecracker: Artifact {
                    size_bytes: 0,
                    digest: ContentDigest::of(b"vmm"),
                },
            }),
            sockets: Vec::new(),
            memory_bytes: bytes,
            machine_bytes: 0,
            disk_bytes: 0,
            host_key: None,
        })
    }

    fn publish(state: &StateRoot, name: &str, bytes: u64, used: SystemTime) -> Result<PathBuf> {
        let path = state.snapshots().join(name);
        fs::create_dir_all(&path)?;
        capsid_host::atomic_json(&path.join(MANIFEST), &manifest(bytes)?)?;
        File::open(path.join(MANIFEST))?.set_modified(used)?;
        Ok(path)
    }

    #[test]
    fn test_a_sealed_snapshot_opens_only_under_the_host_key_that_sealed_it() -> Result {
        let state = tempfile::tempdir()?;
        let state_root = StateRoot::new(state.path());
        let directory = KeyDirectory::of(&state_root);
        let result = (|| {
            let mut sealed = manifest(1)?;
            assert!(matches!(opening(&state_root, &sealed)?, Opening::Plain));

            sealed.host_key = Some(ContentDigest::of(b"a key this host never had"));
            assert!(matches!(opening(&state_root, &sealed)?, Opening::Stale));
            if !KeyDirectory::memory_backed()? {
                return Ok(());
            }

            keys::ensure_host_key(&state_root)?;
            let key = keys::host_key(&state_root)?.ok_or("no host key")?;
            assert!(matches!(opening(&state_root, &sealed)?, Opening::Stale));
            sealed.host_key = Some(ContentDigest::of(key.expose()));
            assert!(matches!(opening(&state_root, &sealed)?, Opening::Sealed(_)));

            // A host boot empties the directory, and a new key opens nothing older.
            directory.remove("host.key")?;
            keys::ensure_host_key(&state_root)?;
            assert!(matches!(opening(&state_root, &sealed)?, Opening::Stale));
            Ok(())
        })();
        let _ = fs::remove_dir_all(directory.path());
        result
    }

    #[test]
    fn test_room_for_a_capture_removes_the_least_recently_restored_snapshots() -> Result {
        let state = tempfile::tempdir()?;
        let state_root = StateRoot::new(state.path());
        let now = SystemTime::now();
        let gib = 1024 * MIB;
        let old = publish(&state_root, "old", 3 * gib, now - Duration::from_secs(60))?;
        let new = publish(&state_root, "new", gib, now)?;
        // A quarter of the 12 GiB that are free and the 4 GiB that snapshots hold.
        make_room(&state_root, gib, 12 * gib)?;
        assert!(!old.exists());
        assert!(new.exists());
        assert!(make_room(&state_root, 5 * gib, 12 * gib).is_err());
        assert!(new.exists());
        Ok(())
    }

    #[test]
    fn test_a_sweep_removes_idle_snapshots_and_dead_staging() -> Result {
        let state = tempfile::tempdir()?;
        let state_root = StateRoot::new(state.path());
        let now = SystemTime::now();
        let idle = publish(&state_root, "idle", 1, now - IDLE - Duration::from_secs(1))?;
        let used = publish(&state_root, "used", 1, now)?;
        let staging = state_root.snapshots().join(".dead.capture");
        fs::create_dir_all(&staging)?;
        File::open(&staging)?.set_modified(now - STAGING_GRACE - Duration::from_secs(1))?;
        let live = state_root.snapshots().join(".live.capture");
        fs::create_dir_all(&live)?;
        assert_eq!(sweep(&state_root)?, 1);
        assert!(!idle.exists());
        assert!(used.exists());
        assert!(!staging.exists());
        assert!(live.exists());
        Ok(())
    }

    #[test]
    fn test_a_snapshot_stays_while_a_sandbox_loads_it_and_goes_whatever_its_modes() -> Result {
        let state = tempfile::tempdir()?;
        let state_root = StateRoot::new(state.path());
        let path = publish(&state_root, "loading", 1, SystemTime::now())?;
        let closed = path.join("saved/upper");
        fs::create_dir_all(closed.join("inner"))?;
        fs::set_permissions(&closed, fs::Permissions::from_mode(0o000))?;
        let hold = capsid_host::try_lock_file_shared(&path.join(LOCK))?;
        assert!(hold.is_some());
        assert!(!remove(&path)?);
        assert!(closed.exists());
        assert!(!path.join(MANIFEST).exists());
        drop(hold);
        assert_eq!(sweep(&state_root)?, 1);
        assert!(!path.exists());
        Ok(())
    }
}
