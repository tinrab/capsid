mod gvisor;

use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, File},
    io::{self, ErrorKind},
    num::NonZero,
    os::unix::fs::{DirBuilderExt as _, PermissionsExt},
    path::{Path, PathBuf},
    result,
    time::{Duration, SystemTime},
};

use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::{
    self as checkpoint, Gate, Layout, Source, compatibility,
    keys::{self, host_key},
    opened, restore,
};
use capsid_core::{IgnoreNotFound, Scratch, files, units::mib};
use capsid_error::{Error, Result};
use capsid_host::{Entries, FileLock, STAGING_GRACE, StateRoot, secret::SealingKey};
use capsid_model::{
    AttemptId, InstanceSpec, Name, ProjectId, RuntimeMode,
    checkpoint::{Compatibility, RestoreSource},
    time::BootId,
    versions,
};
use capsid_protocol::{
    CheckpointId, ContentDigest, HexDigest,
    boot::Network,
    checkpoint::{Action, Notice},
};
use capsid_runtime::{
    BootFiles, DiskSource, Purpose, RuntimeConfig, firecracker::PRIVATE_DISK, gvisor::Gvisor,
    host::remove_root,
};
use capsid_transfer::{MANIFEST, open_file};
use serde::{Deserialize, Serialize};

// Bumped when what a snapshot contains, or how a clone uses it, changes.
const FORMAT: u32 = 6;

// Snapshots take at most one part in this many of the disk that nothing else
// uses.
const DISK_SHARE: u64 = 4;

const MAX_SNAPSHOTS: usize = 16;

// A snapshot that no attempt restored for this long is removed.
const IDLE_TTL: Duration = Duration::from_hours(1);

// The same for one that was taken after an application's setup.
const SETUP_IDLE_TTL: Duration = Duration::from_hours(24);

// Held while the opened copy is made, linked, or removed.
const OPENING: &str = "opening.lock";

// The plaintext of a sealed snapshot, which its clones link while it lasts;
// the sweep removes it once no clone has linked it for a while.
const OPENED: &str = "opened";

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

    compatibility: Compatibility,

    // The digest of the host key that sealed a snapshot after its setup, which
    // holds what the setup read. A booted guest's holds nothing of its launch
    // and stays plain, and so does what a host without root keeps of a gVisor
    // sandbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_key: Option<ContentDigest>,

    // Their sizes by name.
    files: BTreeMap<String, u64>,
}

impl Manifest {
    fn stored_bytes(&self) -> u64 {
        self.files
            .values()
            .fold(0, |sum: u64, bytes| sum.saturating_add(*bytes))
    }

    fn idle(&self) -> Duration {
        if self.after_setup {
            SETUP_IDLE_TTL
        } else {
            IDLE_TTL
        }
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

    // Keeps a snapshot that the sandbox reads where it is; others have links of
    // their own.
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
            run: vec![&files.vm.kernel.digest, &files.vm.runtime_disk.digest],
            application: &files.vm.application.digest,
        }
    }

    pub(crate) fn gvisor(config: &'a SupervisorConfig, settings: &'a Gvisor) -> Self {
        Self {
            run: vec![&settings.runsc_digest, &settings.agent_digest],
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

// Puts the snapshot where the attempt's runtime loads it from and clones its
// disk to the instance's private disk. None means the attempt boots instead,
// and captures the snapshot once its guest is ready.
pub(crate) fn claim(
    state: &StateRoot,
    config: &SupervisorConfig,
    plan: &mut Plan,
    disk: &Path,
) -> Result<Option<Restore>> {
    let Some(manifest) = read_manifest(state, &plan.key)? else {
        plan.capture = true;
        return Ok(None);
    };
    if manifest.key != plan.key
        || manifest.host_boot_id != capsid_host::boot_id()?
        || manifest.compatibility != compatibility(&config.runtime)?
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
    let layout = Layout::of(state, config)?;
    let claimed = if gvisor::shares(config) {
        gvisor::share(state, config, &source).map(Some)
    } else {
        link(&source, &manifest, key.as_ref(), &layout, disk, config.mode).map(|()| None)
    };
    let hold = match claimed {
        Ok(hold) => hold,
        Err(error) => {
            layout.discard_loaded()?;
            // A sweep may have removed the snapshot after its manifest was
            // read.
            if error.is_not_found() {
                plan.capture = true;
                return Ok(None);
            }
            return Err(error);
        }
    };

    // The manifest's modification time records the last restore for the sweep.
    if let Some(manifest) = File::open(source.join(MANIFEST)).ignore_not_found()? {
        manifest.set_modified(SystemTime::now())?;
    }

    Ok(Some(Restore {
        checkpoint: manifest.checkpoint,
        source_attempt: manifest.source_attempt,
        key: plan.key.clone(),
        after_setup: plan.after_setup,
        hold,
    }))
}

// Clones of a sealed snapshot share one opened copy of it, as clones of a plain
// one share the snapshot's own files.
fn link(
    source: &Path,
    manifest: &Manifest,
    key: Option<&SealingKey>,
    layout: &Layout,
    disk: &Path,
    mode: RuntimeMode,
) -> Result<()> {
    for (name, size) in &manifest.files {
        if open_file(&source.join(name))?.metadata()?.len() != *size {
            return Err(Error::corrupt("snapshot file size does not match"));
        }
    }

    let Some(key) = key else {
        return opened::link(source, layout, disk);
    };
    let opened = source.join(OPENED);
    let _lock = capsid_host::lock_file(&source.join(OPENING))?;
    if !opened.try_exists()? {
        let staging = source.join(format!(".{OPENED}"));
        capsid_host::remove_tree(&staging)?;
        let names: Vec<_> = manifest.files.keys().collect();
        opened::open(source, &staging, manifest.checkpoint, &names, key, mode)?;
        capsid_host::rename_durable(&staging, &opened)?;
    }
    opened::link(&opened, layout, disk)
}

// Removes a snapshot's opened copy that no clone has linked for a while.
fn drop_unused_opened(snapshot: &Path) -> Result<()> {
    let opened = snapshot.join(OPENED);
    if !opened.try_exists()? || !opened::unused_for(&opened, opened::IDLE_TTL)? {
        return Ok(());
    }

    if let Some(_lock) = capsid_host::try_lock_file(&snapshot.join(OPENING))?
        && opened::unused_for(&opened, opened::IDLE_TTL)?
    {
        remove_root(&opened)?;
    }
    Ok(())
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
    restore: &Restore,
    gate: &Gate,
) -> Result<()> {
    let source = RestoreSource {
        fork: restore.after_setup,
        checkpoint: restore.checkpoint,
        source_attempt: restore.source_attempt,
        fills: Vec::new(),
    };
    restore::load(state, config, &source, None, gate)?;
    Ok(())
}

// Captures a booted guest that waits for its launch, or an application after
// its setup. The guest stops its tasks, its runtime saves it, and it goes on.
// An error after that leaves the attempt usable; Err(Fatal) means the guest
// could not be released.
pub(crate) fn capture(
    source: &mut Source<'_>,
    plan: &Plan,
    disk: &Path,
) -> result::Result<bool, Failure> {
    let (state, config) = (source.root, source.config);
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
    if published.try_exists()? {
        return Ok(false);
    }

    let resources = &config.spec.resources;
    let most =
        mib(u64::from(resources.memory_mib)).saturating_add(mib(u64::from(resources.writable_mib)));
    make_room(state, most, capsid_host::available_disk_bytes(&snapshots)?)?;
    let stage = source.create_stage()?;
    let manifest = save(source, plan, &stage, disk, staging.path());
    let cleared = checkpoint::discard_stage(state, config);
    let manifest = manifest?;
    cleared?;
    capsid_host::atomic_json(&staging.path().join(MANIFEST), &manifest)?;
    staging.persist(&published)?;
    Ok(true)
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

// Saves the guest into `staging` by way of `stage`, and lets it go on.
fn save(
    source: &mut Source<'_>,
    plan: &Plan,
    stage: &Path,
    disk: &Path,
    staging: &Path,
) -> result::Result<Manifest, Failure> {
    let (state, config) = (source.root, source.config);
    let shares = gvisor::shares(config);
    let key = if plan.after_setup && !shares {
        Some(host_key(state)?.ok_or_else(|| {
            Error::unsupported("this host has no key in memory to seal setup snapshots")
        })?)
    } else {
        None
    };
    let checkpoint = CheckpointId::new();
    let saved = (|| {
        let prepare = Action::Prepare {
            checkpoint,
            notice: Some(Notice::Plain),
            flush: false,
            drop_cache: false,
        };
        let saved = source.save(stage, checkpoint, prepare)?;
        // The disk matches the memory only while the guest stands still.
        if !shares {
            let target = staging.join(PRIVATE_DISK);
            match &key {
                Some(key) => {
                    let binding = keys::binding(checkpoint, PRIVATE_DISK)?;
                    keys::seal(key, binding, disk, &target, None)?;
                }
                None => {
                    capsid_host::clone_private(disk, &target, None)?;
                }
            }
        }
        Ok(saved)
    })();
    // A failed save may still have left a barrier that refuses the launch.
    source.release(checkpoint, false).map_err(Failure::Fatal)?;
    let saved = saved.map_err(Failure::Skipped)?;

    let files = if shares {
        gvisor::keep(state, config, stage, staging)?
    } else {
        keep(checkpoint, saved.files, key.as_ref(), staging, config.mode)?
    };
    Ok(Manifest {
        schema_version: versions::STATE_RECORD,
        key: plan.key.clone(),
        checkpoint,
        source_attempt: config.attempt,
        after_setup: plan.after_setup,
        host_boot_id: capsid_host::boot_id()?,
        compatibility: compatibility(&config.runtime)?,
        host_key: key.as_ref().map(|key| ContentDigest::of(key.expose())),
        files,
    })
}

// Moves the saved files to the disk in `staging`, sealed if there is a key, and
// returns the sizes of all.
fn keep(
    checkpoint: CheckpointId,
    saved: Vec<(PathBuf, String)>,
    key: Option<&SealingKey>,
    staging: &Path,
    mode: RuntimeMode,
) -> Result<BTreeMap<String, u64>> {
    let mut names = vec![PRIVATE_DISK.to_owned()];
    for (file, name) in saved {
        // The runtime wrote them, so they may be anything.
        open_file(&file)?;
        let target = staging.join(&name);
        match key {
            Some(key) => {
                keys::seal(key, keys::binding(checkpoint, &name)?, &file, &target, None)?;
            }
            None => fs::rename(file, target)?,
        }

        names.push(name);
    }

    names
        .into_iter()
        .map(|name| {
            let path = staging.join(&name);
            fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
            // A VMM reads a plain snapshot's files where they are.
            if key.is_none() && mode == RuntimeMode::Jailed {
                capsid_host::chown_nobody(&path)?;
            }

            let bytes = fs::metadata(path)?.len();
            Ok((name, bytes))
        })
        .collect()
}

// Removes the least recently restored snapshots until one more of this size fits.
fn make_room(state: &StateRoot, needed: u64, free: u64) -> Result<()> {
    let mut snapshots = list(state)?;
    snapshots.sort_by_key(|stored| stored.used);
    let mut total: u64 = snapshots.iter().map(|stored| stored.bytes).sum();
    let budget = free.saturating_add(total) / DISK_SHARE;
    if needed > budget {
        return Err(Error::storage_full(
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
        return Err(Error::storage_full(
            "the snapshots that could make room are in use",
        ));
    }
    Ok(())
}

fn list(state: &StateRoot) -> Result<Vec<Stored>> {
    let mut snapshots = Vec::new();
    for (_, path) in capsid_host::named_entries::<HexDigest>(&state.snapshots(), Entries::Skip)? {
        let manifest = path.join(MANIFEST);
        let (used, bytes, idle) = match fs::metadata(&manifest).ignore_not_found()? {
            Some(metadata) => {
                // An unreadable manifest counts as empty; the sweep removes it once idle.
                let (bytes, idle) = capsid_host::read_json::<Manifest>(&manifest)
                    .map_or((0, IDLE_TTL), |manifest| {
                        (manifest.stored_bytes(), manifest.idle())
                    });
                (metadata.modified()?, bytes, idle)
            }
            // `fail` left it.
            None => match fs::metadata(&path).ignore_not_found()? {
                Some(metadata) => (metadata.modified()?, 0, SETUP_IDLE_TTL),
                None => continue,
            },
        };
        let bytes = bytes.saturating_add(capsid_host::allocated_in(&path.join(OPENED))?);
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

// Removes snapshots that no attempt restored within IDLE_TTL and staging that a
// dead capture left behind. A clone links what it uses, so removal never
// pulls files from under a running VM.
pub fn sweep(state: &StateRoot) -> Result<()> {
    let now = SystemTime::now();
    for stored in list(state)? {
        if now.duration_since(stored.used).unwrap_or_default() >= stored.idle {
            remove(&stored.path)?;
        } else if stored.path.join(FAILURE).try_exists()? {
            empty(&stored.path)?;
        } else if !stored.path.join(MANIFEST).try_exists()? {
            remove(&stored.path)?;
        } else {
            drop_unused_opened(&stored.path)?;
        }
    }

    for path in capsid_host::sorted_entries(&state.snapshots())? {
        if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            && capsid_host::older_than(&path, STAGING_GRACE)?
        {
            remove_root(&path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
