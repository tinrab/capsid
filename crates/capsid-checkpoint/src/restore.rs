use std::{
    fs,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use capsid_attempt::{
    SupervisorConfig,
    keys::{self as handed, Sealed},
};
use capsid_core::{IgnoreNotFound, poll_until};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{SealingKey, random_bytes},
    userfault,
};
use capsid_model::{
    CheckpointId, RuntimeMode,
    checkpoint::{Manifest, RestoreSource},
};
use capsid_protocol::checkpoint::{Action, Phase};
use capsid_runtime::{
    Channel, RuntimeConfig,
    firecracker::{PRIVATE_DISK, RESTORE_PRIVATE, RESTORE_VOLUME, SNAPSHOT_MEMORY, volume_disk},
};
use capsid_transfer::{MANIFEST, modified};

use crate::{
    barrier,
    baseline::Baseline,
    conversion::to_u64,
    firecracker::{
        self,
        pages::{PageServer, Pieces},
    },
    gate::Gate,
    gvisor, keys,
    layout::Layout,
    manifest::{validate, verify_manifest, volume_count},
    opened,
    transfer::{self, lazy},
};

const BIND_POLL_INTERVAL: Duration = Duration::from_millis(50);

// How long a restored guest may take for an answer before it counts as one that
// didn't come back.
const BIND_TIMEOUT: Duration = Duration::from_secs(30);

// What the host mixes into a restored guest's random pool.
const BIND_ENTROPY_BYTES: usize = 64;

// Removes what a sandbox that ended was restored from, and what a capture of it
// left.
pub fn release_inputs(root: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    match &config.runtime {
        RuntimeConfig::Firecracker(_) => {
            firecracker::release_inputs(config, &Layout::of(root, config)?)?;
        }
        RuntimeConfig::Gvisor(_) => gvisor::release_inputs(&Layout::of(root, config)?)?,
        RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => {}
    }

    fs::remove_dir_all(root.attempt(config.attempt).baseline()).ignore_not_found()?;
    handed::discard(root, config.attempt)
}

// What a restore starts from.
pub struct Prepared {
    // The memory, if a page server gives it to the VM. Any other is whole where
    // the runtime loads it from.
    pub served: Option<Pieces>,

    // Of the sandbox's next checkpoint.
    pub baseline: Option<Baseline>,
}

// Whether a restore starts while the checkpoint still arrives here.
fn arrives(root: &StateRoot, checkpoint: CheckpointId) -> Result<bool> {
    Ok(!transfer::present(root, checkpoint) && lazy::ready(root, checkpoint)?)
}

fn source_directory(root: &StateRoot, checkpoint: CheckpointId, arrives: bool) -> Result<PathBuf> {
    if arrives {
        return Ok(lazy::directory(root, checkpoint));
    }

    // One that is still being sealed has nothing but its opened copy.
    let copy = opened::directory(root, checkpoint);
    Ok(if copy.try_exists()? {
        copy
    } else {
        root.checkpoint(checkpoint).to_path_buf()
    })
}

// What the checkpoint is of, once this host has enough of it to say so.
pub fn find_manifest(root: &StateRoot, checkpoint: CheckpointId) -> Result<Option<Manifest>> {
    let directory = source_directory(root, checkpoint, arrives(root, checkpoint)?)?;
    Ok(capsid_host::read_json_optional(&directory.join(MANIFEST))?)
}

// Puts what the restore needs where the attempt's runtime looks for it.
pub fn prepare(root: &StateRoot, config: &SupervisorConfig) -> Result<Prepared> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::internal("missing restore intent"))?;
    validate(config)?;
    // A copy that is still arriving runs from its staging.
    let lazy = arrives(root, restore.checkpoint)?;
    let lock = opened::lock(root, restore.checkpoint)?;
    let copy = opened::directory(root, restore.checkpoint);
    let directory = source_directory(root, restore.checkpoint, lazy)?;
    let manifest: Manifest = capsid_host::read_json(&directory.join(MANIFEST))?;
    if manifest.id != restore.checkpoint
        || (manifest.instance != config.instance) != restore.fork
        || manifest.source_attempt != restore.source_attempt
        || manifest.source_attempt == config.attempt
        || manifest.mode != config.mode
        || !manifest.left_volumes.is_empty()
            && manifest.left_volumes.len() != manifest.spec.mounts.len()
        || !filled(restore, &manifest)
    {
        return Err(Error::invalid(
            "checkpoint does not authorize this instance or attempt",
        ));
    }

    // A fork runs the captured spec with its own name, placement, network,
    // and volumes; a restore runs its instance's own.
    if restore.fork {
        config.spec.check_restorable_as(&manifest.spec)?;
    } else if !config.spec.continues(&manifest.spec) {
        return Err(Error::invalid(
            "checkpoint was captured with another configuration of its instance",
        ));
    }

    for (mount, left) in config.spec.mounts.iter().zip(&manifest.left_volumes) {
        if modified(&root.volume(mount.volume).data())? != *left {
            return Err(Error::conflict(format!(
                "volume {} was written to since the checkpoint",
                mount.volume
            )));
        }
    }

    verify_manifest(&manifest, &directory, config)?;
    let key = handed::handed_over(root, config.attempt, Sealed::Checkpoint(restore.checkpoint))?;
    let layout = Layout::of(root, config)?;
    let disk = layout.directory.join(RESTORE_PRIVATE);
    // Forks, and every restore once a copy exists, link one opened copy, so
    // their VMs share the pages none of them wrote. Any other VM starts on a
    // page server and writes no plaintext memory, unless the host has no
    // userfaultfd; so does one whose copy is still arriving, which the worker
    // makes only on a host with one.
    let vm = matches!(config.runtime, RuntimeConfig::Firecracker(_));
    let links = restore.fork
        || copy.try_exists()?
        || vm && !userfault::available(config.mode == RuntimeMode::Jailed);
    let served = if links && !lazy {
        let copy = opened::ensure(root, &manifest, &key, &lock)?;
        opened::link(&copy, &layout, &disk)?;
        restore_volumes(root, config, &manifest, |index| {
            Ok(copy.join(volume_disk(index)))
        })?;
        None
    } else {
        let left_out = vm.then_some(SNAPSHOT_MEMORY);
        open(&directory, &manifest, &key, &layout, &disk, left_out)?;
        // A copy that is still arriving already holds the volumes whole.
        let opened = layout.directory.join(RESTORE_VOLUME);
        restore_volumes(root, config, &manifest, |index| {
            let name = volume_disk(index);
            fs::remove_file(&opened).ignore_not_found()?;
            keys::open(
                &key,
                keys::binding(manifest.id, &name)?,
                &directory.join(&name),
                &opened,
            )?;
            Ok(opened.clone())
        })?;
        fs::remove_file(&opened).ignore_not_found()?;
        if vm {
            let arrivals = lazy
                .then(|| UnixStream::connect(directory.join(lazy::PIECES_SOCKET)))
                .transpose()?;
            Some(firecracker::pieces(&directory, &manifest, &key, arrivals)?)
        } else {
            None
        }
    };

    // The opened copy has no sealed files.
    let sealed = if lazy {
        directory
    } else {
        root.checkpoint(restore.checkpoint).to_path_buf()
    };
    let mut baseline = Baseline::open(root, &sealed, &key)?;
    if config.spec.checkpoint.track_changes {
        baseline = baseline
            .map(|baseline| baseline.keep(root, config.attempt))
            .transpose()?;
    }

    drop(lock);
    capsid_host::rename_durable(&disk, &root.instance(config.instance).private_disk())?;
    handed::forget(root, config.attempt, Sealed::Checkpoint(restore.checkpoint))?;
    Ok(Prepared { served, baseline })
}

// Whether the restore fills all volumes of the checkpoint or none. A fork has no
// others, and a sandbox that went to another worker left its own behind.
fn filled(restore: &RestoreSource, manifest: &Manifest) -> bool {
    let all = restore.fills.len() == volume_count(manifest);
    all || (!restore.fork && restore.fills.is_empty())
}

// Puts each volume back as the checkpoint holds it, from the file `source`
// gives for its mount: it fills new volumes, or rolls those of its instance back,
// since the guest's memory expects those bytes. An in-place checkpoint holds none.
fn restore_volumes(
    root: &StateRoot,
    config: &SupervisorConfig,
    manifest: &Manifest,
    mut source: impl FnMut(usize) -> Result<PathBuf>,
) -> Result<()> {
    let Some(restore) = &config.restore else {
        return Ok(());
    };
    let mounts = config.spec.mounts.iter().enumerate();
    for (index, mount) in mounts.take(volume_count(manifest)) {
        let source = source(index)?;
        match restore.fills.get(index) {
            Some(fill) => {
                if fill.volume != mount.volume {
                    return Err(Error::invalid(
                        "a restore fills a volume that its instance does not mount",
                    ));
                }

                capsid_volume::fill(root, fill, config.mode, &source)?;
            }
            None => capsid_volume::overwrite(root, mount.volume, &source)?,
        }
    }
    Ok(())
}

// Opens the disk and what the runtime loads, but for the file `left_out`, from
// `sealed`.
fn open(
    sealed: &Path,
    manifest: &Manifest,
    key: &SealingKey,
    layout: &Layout,
    disk: &Path,
    left_out: Option<&str>,
) -> Result<()> {
    layout.create()?;
    let loaded = layout
        .loaded
        .iter()
        .filter(|(name, _)| Some(*name) != left_out)
        .map(|(name, target)| (*name, target.as_path()));
    for (name, target) in loaded.chain([(PRIVATE_DISK, disk)]) {
        fs::remove_file(target).ignore_not_found()?;
        let binding = keys::binding(manifest.id, name)?;
        let file = keys::open(key, binding, &sealed.join(name), target)?;
        if layout.nobody {
            capsid_host::fchown_nobody(&file)?;
        }

        // The disk stays the sandbox's, unlike what the runtime loads.
        if name == PRIVATE_DISK {
            file.sync_all()?;
        }
    }
    Ok(())
}

// Loads what `prepare`, or a claim of a snapshot, put in place for `restore`,
// binds the guest to this attempt, and releases the tasks its barrier stopped.
// A page server runs on until the memory is whole.
pub fn load(
    root: &StateRoot,
    config: &SupervisorConfig,
    restore: &RestoreSource,
    served: Option<Pieces>,
    gate: &Gate,
) -> Result<Option<PageServer>> {
    match &config.runtime {
        RuntimeConfig::Gvisor(_) => {
            gvisor::load(root, config, restore, gate)?;
            Ok(None)
        }
        _ => firecracker::load(root, config, restore, served, gate),
    }
}

// Binds a restored guest to this attempt, and releases its tasks.
pub(crate) fn rebind(
    root: &StateRoot,
    config: &SupervisorConfig,
    restore: &RestoreSource,
    deadline: Instant,
    gate: &Gate,
) -> Result<()> {
    let checkpoint = restore.checkpoint;
    let channel = Channel::of(root, &config.launch());
    let mut last = None;
    let bound = poll_until(
        deadline.saturating_duration_since(Instant::now()),
        BIND_POLL_INTERVAL,
        || {
            let bind = Action::Bind {
                checkpoint,
                attempt: config.attempt,
                realtime_ns: realtime_ns()?,
                fork: restore.fork,
                entropy: random_bytes(BIND_ENTROPY_BYTES)?,
            };
            let answer = barrier::guest(config, &channel, &bind, BIND_TIMEOUT, gate);
            let bound = answer.as_ref().is_ok_and(|status| {
                status.phase == Phase::Bound
                    && status.checkpoint == checkpoint
                    && status.source_attempt == restore.source_attempt
            });
            last = answer.err();
            Ok::<_, Error>(bound.then_some(()))
        },
    )?;
    if bound.is_none() {
        let refusal = Error::invalid("restored guest did not bind to the accepted new attempt");
        return Err(match last {
            Some(error) => refusal.with_source(error),
            None => refusal,
        });
    }

    barrier::end(root, config, &Action::Resume { checkpoint }, gate)
}

fn realtime_ns() -> Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|error| Error::internal("host clock is before the epoch").with_source(error))?;
    to_u64(elapsed.as_nanos(), "host clock nanoseconds")
}
