use std::{
    fs::{self, File},
    io,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use capsid_attempt::{
    SupervisorConfig,
    keys::{self as handed, Sealed},
};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{SealedFile, SealingKey, random_bytes},
    userfault,
};
use capsid_model::{
    RuntimeMode,
    checkpoint::{Manifest, RestoreSource},
};
use capsid_protocol::checkpoint::{Action, Phase};
use capsid_runtime::{
    Channel,
    firecracker::{
        self, API_SOCKET, CHECKPOINT_STAGE, MEMORY_SOCKET, MemorySource, PRIVATE_DISK,
        RESTORE_MACHINE, RESTORE_MEMORY, RESTORE_PRIVATE, RESTORE_VOLUME, SNAPSHOT_MACHINE,
        SNAPSHOT_MEMORY, VSOCK_SOCKET, volume_disk,
    },
};
use capsid_transfer::{MANIFEST, modified};

use crate::{
    baseline::Baseline,
    capture,
    conversion::to_u64,
    gate::Gate,
    keys,
    manifest::{validate, verify_manifest, volume_count},
    opened,
    pages::{PageServer, Pieces},
    reclaim,
    transfer::{self, lazy},
};

pub const LOAD_TIMEOUT: Duration = Duration::from_secs(10);

const API_POLL_INTERVAL: Duration = Duration::from_millis(20);

const BIND_POLL_INTERVAL: Duration = Duration::from_millis(50);

// What the host mixes into a restored guest's random pool.
const BIND_ENTROPY_BYTES: usize = 64;

pub fn release_inputs(root: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    let vm = capsid_runtime::directory(root, &config.launch());
    let stage = vm.join(CHECKPOINT_STAGE);
    // Restores link restore-memory and restore-machine to an opened copy, and
    // starts from a boot snapshot link them to the snapshot.
    let mut files = vec![
        stage.join(SNAPSHOT_MEMORY),
        stage.join(SNAPSHOT_MACHINE),
        vm.join(RESTORE_MEMORY),
        vm.join(RESTORE_MACHINE),
        vm.join(MEMORY_SOCKET),
    ];
    if config.restore.is_some() {
        files.extend([
            vm.join(RESTORE_PRIVATE),
            vm.join(RESTORE_VOLUME),
            vm.join(PRIVATE_DISK),
        ]);
    }

    for path in files {
        fs::remove_file(path).ignore_not_found()?;
    }

    fs::remove_dir_all(root.attempt(config.attempt).baseline()).ignore_not_found()?;
    handed::discard(root, config.attempt)?;

    if vm.try_exists()? {
        if stage.try_exists()? {
            capsid_host::sync_directory(&stage)?;
        }

        capsid_host::sync_directory(vm)?;
    }
    Ok(())
}

// Where a restore's memory comes from.
pub enum Memory {
    // restore-memory, linked to the checkpoint's opened copy.
    Linked,
    // The sealed memory file, which a page server opens piece by piece, and
    // for a copy that is still arriving, the worker's socket to ask for them.
    Served(Pieces),
}

// Puts what the restore needs into the VM root, and returns the baseline of the
// sandbox's next checkpoint with where its memory comes from.
pub fn prepare(
    root: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
) -> Result<(Memory, Option<Baseline>)> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::internal("missing restore intent"))?;
    validate(config)?;
    // A copy that is still arriving runs from its staging.
    let lazy =
        !transfer::present(root, restore.checkpoint) && lazy::ready(root, restore.checkpoint)?;
    let lock = opened::lock(root, restore.checkpoint)?;
    let copy = opened::directory(root, restore.checkpoint);
    // One that is still being sealed has nothing but its opened copy.
    let directory = if lazy {
        lazy::directory(root, restore.checkpoint)
    } else if copy.try_exists()? {
        copy.clone()
    } else {
        root.checkpoint(restore.checkpoint).to_path_buf()
    };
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

    verify_manifest(
        &manifest,
        &directory,
        root,
        &config.runtime.firecracker()?.firecracker,
    )?;
    let key = handed::handed_over(root, config.attempt, Sealed::Checkpoint(restore.checkpoint))?;
    // Forks, and every restore once a copy exists, map one opened copy, so
    // their VMs share the pages none of them wrote. Any other restore starts
    // on a page server and writes no plaintext memory, unless the host has no
    // userfaultfd; so does a restore whose copy is still arriving, which the
    // worker makes only on a host with one.
    let memory = if lazy {
        let arrivals = UnixStream::connect(directory.join(lazy::PIECES_SOCKET))?;
        served(&directory, &manifest, &key, vm, config.mode, Some(arrivals))?
    } else if restore.fork
        || copy.try_exists()?
        || !userfault::available(config.mode == RuntimeMode::Jailed)
    {
        let copy = opened::ensure(root, &manifest, &key, &lock)?;
        opened::link(&copy, vm, &vm.join(RESTORE_PRIVATE), config.mode)?;
        restore_volumes(root, config, &manifest, |index| {
            Ok(copy.join(volume_disk(index)))
        })?;
        Memory::Linked
    } else {
        served(&directory, &manifest, &key, vm, config.mode, None)?
    };
    // Without an opened copy, each volume is opened from its sealed file,
    // which a copy that is still arriving already holds whole.
    if let Memory::Served(_) = &memory {
        let opened = vm.join(RESTORE_VOLUME);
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
    }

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
    capsid_host::rename_durable(
        &vm.join(RESTORE_PRIVATE),
        &root.instance(config.instance).private_disk(),
    )?;
    handed::forget(root, config.attempt, Sealed::Checkpoint(restore.checkpoint))?;
    Ok((memory, baseline))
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

// Opens the machine state and the disk from `sealed` into `vm`, and the
// memory for a page server.
fn served(
    sealed: &Path,
    manifest: &Manifest,
    key: &SealingKey,
    vm: &Path,
    mode: RuntimeMode,
    arrivals: Option<UnixStream>,
) -> Result<Memory> {
    for (name, target) in [
        (SNAPSHOT_MACHINE, RESTORE_MACHINE),
        (PRIVATE_DISK, RESTORE_PRIVATE),
    ] {
        fs::remove_file(vm.join(target)).ignore_not_found()?;
        let file = keys::open(
            key,
            keys::binding(manifest.id, name)?,
            &sealed.join(name),
            &vm.join(target),
        )?;
        if mode == RuntimeMode::Jailed {
            capsid_host::fchown_nobody(&file)?;
        }

        // The disk stays the sandbox's, unlike the machine state.
        if name == PRIVATE_DISK {
            file.sync_all()?;
        }
    }

    let memory = SealedFile::open(
        key,
        keys::binding(manifest.id, SNAPSHOT_MEMORY)?,
        File::open(sealed.join(SNAPSHOT_MEMORY))?,
    )?;
    Ok(Memory::Served(Pieces::new(memory, arrivals)))
}

// Loads the restore, on a page server if `memory` is served, which runs on
// until the memory is whole.
pub fn load(
    config: &SupervisorConfig,
    vm: &Path,
    memory: Memory,
    gate: &Gate,
) -> Result<Option<PageServer>> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::internal("missing restore intent"))?;
    let server = match memory {
        Memory::Linked => None,
        Memory::Served(pieces) => Some(PageServer::start(pieces, vm, config.mode)?),
    };
    resume(config, vm, restore, server.is_some(), gate)?;
    Ok(server)
}

// Loads restore-machine, and restore-memory or the page server's memory, from
// the VM root, rebinds the guest to this attempt, and releases the tasks its
// barrier stopped.
pub fn resume(
    config: &SupervisorConfig,
    vm: &Path,
    restore: &RestoreSource,
    served: bool,
    gate: &Gate,
) -> Result<()> {
    let deadline = Instant::now() + LOAD_TIMEOUT;
    let api = vm.join(API_SOCKET);
    capsid_core::poll_until(LOAD_TIMEOUT, API_POLL_INTERVAL, || {
        Ok::<_, io::Error>(firecracker::listens(&api)?.then_some(()))
    })?
    .ok_or_else(|| Error::timed_out("restored VMM API startup timed out"))?;

    let file = firecracker::guest_path;
    let socket = file(MEMORY_SOCKET);
    let memory = file(RESTORE_MEMORY);
    let source = if served {
        MemorySource::PageServer(&socket)
    } else {
        MemorySource::File(&memory)
    };
    firecracker::load_snapshot(
        &api,
        &file(RESTORE_MACHINE),
        source,
        &file(VSOCK_SOCKET),
        config.spec.checkpoint.track_changes,
    )?;
    // The capture may have taken the guest's free memory.
    reclaim::give_back(vm)?;
    // All application tasks were stopped by guest PID 1 before capture. Resume
    // the VCPUs to rebind that agent before releasing any application task.
    gate.start()?;
    rebind(config, &Channel::in_directory(vm), restore, deadline, gate)
}

// Binds a restored guest to this attempt, and releases its tasks.
pub fn rebind(
    config: &SupervisorConfig,
    channel: &Channel,
    restore: &RestoreSource,
    deadline: Instant,
    gate: &Gate,
) -> Result<()> {
    let checkpoint = restore.checkpoint;
    capture::await_guest(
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
            capture::guest(config, channel, bind, gate)
        },
        |status| {
            status.phase == Phase::Bound
                && status.checkpoint == checkpoint
                && status.source_attempt == restore.source_attempt
        },
        Error::invalid("restored guest did not bind to the accepted new attempt"),
    )?;

    capture::end_barrier(config, channel, &Action::Resume { checkpoint }, gate)
}

fn realtime_ns() -> Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|error| Error::internal("host clock is before the epoch").with_source(error))?;
    to_u64(elapsed.as_nanos(), "host clock nanoseconds")
}
