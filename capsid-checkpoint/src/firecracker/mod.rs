mod changes;
pub mod pages;
mod reclaim;

use std::{
    fs::{self, File},
    io,
    os::unix::net::UnixStream,
    path::Path,
    time::{Duration, Instant},
};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::SupervisorConfig;
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic, procfs, units::mib};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{SealedFile, SealingKey},
};
use capsid_model::checkpoint::{Artifact, Attached, Manifest, RestoreSource};
use capsid_protocol::{CheckpointId, ContentDigest, checkpoint::Action};
use capsid_runtime::firecracker::{
    self, API_SOCKET, CHECKPOINT_STAGE, LentMemory, MEMORY_SOCKET, MemorySource, PRIVATE_DISK,
    RESTORE_MACHINE, RESTORE_MEMORY, RESTORE_PRIVATE, RESTORE_VOLUME, SNAPSHOT_MACHINE,
    SNAPSHOT_MEMORY, SnapshotType, VSOCK_SOCKET,
};

use self::pages::{PageServer, Pieces};
use crate::{
    barrier,
    baseline::Baseline,
    capture::{Saved, Source},
    gate::Gate,
    keys,
    layout::Layout,
    restore::rebind,
};

pub const LOAD_TIMEOUT: Duration = Duration::from_secs(10);

const API_POLL_INTERVAL: Duration = Duration::from_millis(20);

// How often the guest's memory has to fit into what the host has available
// before a snapshot takes as much once more.
const SPARE_FACTOR: u64 = 2;

// Lets a capture write the memory into memory of the host, if it has enough to
// spare: a snapshot would keep the guest paused for longer on the disk.
pub(crate) struct Lending<'a> {
    // The sandbox's last checkpoint, of which this one may leave out what is as it
    // was.
    pub(crate) baseline: Option<&'a Baseline>,
}

pub(crate) fn attached(root: &StateRoot, image: &ContentDigest) -> Result<Attached> {
    // Opening the prepared image verifies its files.
    let image = PreparedImage::open(root, image)?;
    let artifact = |file: capsid_runtime::Artifact| Artifact {
        size_bytes: file.size_bytes,
        digest: file.digest,
    };
    Ok(Attached::Firecracker {
        kernel: artifact(image.kernel),
        runtime_disk: artifact(image.runtime),
        application: artifact(image.application),
    })
}

// Pauses the VM and writes its memory and machine state.
pub(crate) fn save(
    source: &Source<'_>,
    stage: &Path,
    checkpoint: CheckpointId,
    prepare: Action,
    lending: Option<Lending<'_>>,
) -> Result<Saved> {
    let (root, config, gate) = (source.root, source.config, source.gate);
    let vm = Layout::of(root, config)?.directory;
    let lent = lending.as_ref().and_then(|_| lend(source));
    let snapshot = lent
        .as_ref()
        .map_or_else(|| stage.to_owned(), LentMemory::path);
    // The VMM doesn't count memory that the guest gave back as changed.
    let drops_cache = matches!(
        prepare,
        Action::Prepare {
            drop_cache: true,
            ..
        }
    );
    let baseline = lending.and_then(|lending| lending.baseline);
    let changes = config.spec.checkpoint.track_changes
        && !drops_cache
        && lent.is_some()
        && match baseline {
            Some(baseline) => baseline.file(SNAPSHOT_MEMORY)?.is_some(),
            None => false,
        };
    let unchanged = changes
        .then(|| changes::mark(&snapshot.join(SNAPSHOT_MEMORY)))
        .transpose()?;
    let status = barrier::begin(root, config, checkpoint, prepare, gate)?;
    if let Some(free_mib) = status.free_mib {
        reclaim::take_free(&vm, free_mib);
    }

    let path = |name| firecracker::guest_path(&format!("{CHECKPOINT_STAGE}/{name}"));
    gate.hold()?;
    firecracker::create_snapshot(
        &vm.join(API_SOCKET),
        if changes {
            SnapshotType::Diff
        } else {
            SnapshotType::Full
        },
        &path(SNAPSHOT_MACHINE),
        &path(SNAPSHOT_MEMORY),
    )?;
    Ok(Saved {
        files: [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE]
            .map(|name| (snapshot.join(name), name.to_owned()))
            .into(),
        lent,
        unchanged,
    })
}

fn lend(source: &Source<'_>) -> Option<LentMemory> {
    let config = source.config;
    let memory_mib = u64::from(config.spec.resources.memory_mib);
    let available = procfs::meminfo().ok()?.available_mib;
    if available < memory_mib.saturating_mul(SPARE_FACTOR) {
        return None;
    }

    capsid_host::process_identity(source.process.id())
        .map_err(Error::from)
        .and_then(|vmm| {
            Ok(LentMemory::create(
                source.root,
                config.mode,
                config.attempt,
                vmm,
                mib(memory_mib),
            )?)
        })
        .inspect_err(|error| {
            diagnostic::warning!(
                "the snapshot of {} goes to the disk instead of the host's memory: {}",
                config.instance,
                error.report()
            );
        })
        .ok()
}

pub(crate) fn go_on(source: &Source<'_>) -> Result<()> {
    source.gate.release()?;
    reclaim::give_back(&Layout::of(source.root, source.config)?.directory)
}

// The sealed memory of a checkpoint for a page server; `arrivals` is the worker's
// socket for a copy that is still arriving.
pub(crate) fn pieces(
    sealed: &Path,
    manifest: &Manifest,
    key: &SealingKey,
    arrivals: Option<UnixStream>,
) -> Result<Pieces> {
    let memory = SealedFile::open(
        key,
        keys::binding(manifest.id, SNAPSHOT_MEMORY)?,
        File::open(sealed.join(SNAPSHOT_MEMORY))?,
    )?;
    Ok(Pieces::new(memory, arrivals))
}

// Loads restore-machine, and restore-memory or the page server's memory, from
// the VM root, rebinds the guest to this attempt, and releases the tasks its
// barrier stopped. The page server runs on until the memory is whole.
pub(crate) fn load(
    root: &StateRoot,
    config: &SupervisorConfig,
    restore: &RestoreSource,
    pieces: Option<Pieces>,
    gate: &Gate,
) -> Result<Option<PageServer>> {
    let vm = &Layout::of(root, config)?.directory;
    let server = pieces
        .map(|pieces| PageServer::start(pieces, vm, config.mode))
        .transpose()?;
    let deadline = Instant::now() + LOAD_TIMEOUT;
    let api = vm.join(API_SOCKET);
    capsid_core::poll_until(LOAD_TIMEOUT, API_POLL_INTERVAL, || {
        Ok::<_, io::Error>(firecracker::listens(&api)?.then_some(()))
    })?
    .ok_or_else(|| Error::timed_out("restored VMM API startup timed out"))?;

    let file = firecracker::guest_path;
    let socket = file(MEMORY_SOCKET);
    let memory = file(RESTORE_MEMORY);
    let source = if server.is_some() {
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
    rebind(root, config, restore, deadline, gate)?;
    Ok(server)
}

// Restores link restore-memory and restore-machine to an opened copy, and starts
// from a boot snapshot link them to the snapshot.
pub(crate) fn release_inputs(config: &SupervisorConfig, layout: &Layout) -> Result<()> {
    layout.discard_loaded()?;
    let vm = &layout.directory;
    let mut files = vec![
        layout.stage.join(SNAPSHOT_MEMORY),
        layout.stage.join(SNAPSHOT_MACHINE),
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

    if vm.try_exists()? {
        if layout.stage.try_exists()? {
            capsid_host::sync_directory(&layout.stage)?;
        }

        capsid_host::sync_directory(vm)?;
    }
    Ok(())
}
