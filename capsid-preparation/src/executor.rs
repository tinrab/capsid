use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{self, Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

use capsid_artifact::{ArtifactCache, Writer, WriterKind, image};
use capsid_attempt::ProcessState;
use capsid_core::{
    Category,
    units::{MIB, mib},
};
use capsid_disk::{self as disk, Ext4};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{PreparationDir, StateLayout};
use capsid_image::{ImageLimits, VerifiedImage};
use capsid_model::{
    AttemptId, PreparationId, ProcessIdentity, Runtime, RuntimeMode, TransferId,
    image::{ConversionKey, ImportRequest, PreparedRecord, ResolvedSource, Stage},
    logs::RetainedLog,
    process_defaults,
    time::BootId,
    versions,
};
use capsid_protocol::{
    ContentDigest,
    builder::{
        Action, BLOCK_SIZE, Decision, FailureReport, KERNEL_ARGUMENT, MAX_OUTPUT_BYTES,
        MAX_OUTPUT_MIB, MIN_OUTPUT_MIB, Outcome, PREPARER, Report, Resolution, VERSION,
    },
    console,
    image::{FailureCategory, ImageFailure},
    ports, read_frame, write_frame,
};
use capsid_runtime::{
    Artifact, Channel, DeadlineStream, Firecracker,
    firecracker::{
        APPLICATION_DISK, CONFIG, Drive, JAIL_ROOT, KERNEL, RUNTIME_DISK, VSOCK_SOCKET, VmConfig,
        VmmFiles,
    },
};
use serde::{Deserialize, Serialize};

use crate::{
    assets::Assets,
    builds::{BUILDER_GUEST_MIB, BUILDER_VCPUS},
    cache::Conversion,
    catalog::check_source,
    guard,
};

const FORMAT_TIMEOUT: Duration = Duration::from_secs(60);

const PREPARATION_TIMEOUT: Duration = Duration::from_secs(180);

// The builder reads and unpacks every byte of its input disk. On a loaded host,
// such as the test VM booting several guests, a large image like Postgres
// takes longer than the base allowance, so each input byte adds time.
const PREPARATION_BYTES_PER_SECOND: u64 = 2 * MIB;

const POLL_INTERVAL: Duration = Duration::from_millis(20);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

// The builder's read-only input disk holds the archive and, when given, the
// reference to select from it.
const INPUT_DISK: &str = "input.ext4";

const INPUT_ARCHIVE: &str = "image.tar";

const INPUT_REFERENCE: &str = "reference";

const WORK_DISK: &str = "work.ext4";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum FormatterState {
    NotStarted,

    Starting,

    Running { process: ProcessIdentity },

    Exited { code: Option<i32> },
}

impl FormatterState {
    pub(crate) fn termination_confirmed(&self) -> bool {
        matches!(self, Self::NotStarted | Self::Exited { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Config {
    pub id: PreparationId,
    pub attempt: AttemptId,
    pub request: ImportRequest,
    pub assets: Assets,
    pub mode: RuntimeMode,
    pub firecracker: Option<Firecracker>,
    pub host_boot_id: BootId,
    pub storage_version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub id: PreparationId,
    pub attempt: AttemptId,
    pub host_boot_id: BootId,
    pub supervisor: ProcessIdentity,
    pub runtime: ProcessState,
    pub formatter: FormatterState,
    pub state: ExecutionState,
    pub resolution: Option<ResolvedSource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ExecutionState {
    Preparing {
        stage: Stage,
    },

    Ready {
        image: Box<PreparedRecord>,

        cache_hit: bool,
    },

    Failed {
        reason: String,

        category: FailureCategory,
    },
}

struct Completed {
    image: PreparedRecord,
    cache_hit: bool,
    conversion: Option<Conversion>,
    publication: Option<Writer>,
}

// The source the builder resolved and the conversion claimed for it.
struct Negotiated {
    key: ConversionKey,
    resolution: Resolution,
    conversion: Conversion,
    cached: Option<PreparedRecord>,
}

pub(crate) fn runtime_dir(root: &Path, config: &Config) -> PathBuf {
    match config.mode {
        RuntimeMode::DiagnosticUnjailed => root.preparation(config.id).vm(),
        RuntimeMode::Jailed => root.jail(config.attempt).join(JAIL_ROOT),
    }
}

pub fn run_executor(root: &Path, id: PreparationId, owner: ProcessIdentity) -> Result<()> {
    let authorized_attempt = guard::authorize_worker(root, id, &owner)?;
    let directory = root.preparation(id);
    let config: Config = capsid_host::read_json(&directory.config())?;
    if config.storage_version != versions::PREPARATION_STORAGE
        || config.id != id
        || config.attempt != authorized_attempt
        || config.host_boot_id != capsid_host::boot_id()?
        || directory.status().exists()
    {
        return Err(Error::internal(
            "preparation identity is stale or already claimed",
        ));
    }

    let mut snapshot = Snapshot {
        id,
        attempt: config.attempt,
        host_boot_id: config.host_boot_id.clone(),
        supervisor: capsid_host::process_identity(process::id())?,
        runtime: ProcessState::NotStarted,
        formatter: FormatterState::NotStarted,
        state: ExecutionState::Preparing {
            stage: Stage::Allocating,
        },
        resolution: None,
    };
    capsid_host::atomic_json(&directory.status(), &snapshot)?;
    fault::point(root, "builder_preparation", config.attempt)?;
    let result = match config.request.runtime {
        Runtime::Firecracker => execute(root, &directory, &config, &mut snapshot),
        Runtime::Docker | Runtime::Host => {
            prepare_container(root, &directory, &config, &mut snapshot)
        }
    };
    if matches!(snapshot.runtime, ProcessState::NotStarted)
        && snapshot.formatter.termination_confirmed()
    {
        snapshot.runtime = ProcessState::Exited { code: None };
    }

    let (conversion, publication) = match result {
        Ok(Completed {
            image,
            cache_hit,
            conversion,
            publication,
        }) => {
            snapshot.state = ExecutionState::Ready {
                image: Box::new(image),
                cache_hit,
            };
            (conversion, publication)
        }
        Err(error) => {
            let failure = error.failure(FailureCategory::ConversionFailed);
            snapshot.state = ExecutionState::Failed {
                reason: failure.reason,
                category: failure.category,
            };
            (None, None)
        }
    };
    capsid_host::atomic_json(&directory.status(), &snapshot)?;
    if let Some(publication) = publication {
        let receipt = publication.finish()?;
        ArtifactCache::open(root)
            .lock()?
            .consume(receipt.transfer)?;
    }

    drop(conversion);
    fault::point(root, "builder_ready", config.attempt)?;
    Ok(())
}

fn execute(
    root: &Path,
    directory: &PreparationDir,
    config: &Config,
    snapshot: &mut Snapshot,
) -> Result<Completed> {
    let vm = runtime_dir(root, config);
    stage_vm(root, directory, config, snapshot, &vm)?;
    let (status, selection) = run_builder(root, directory, config, snapshot, &vm)?;
    let result = builder_report(directory, config, &status)?;
    let selected = selection
        .ok_or_else(|| Error::internal("builder committed without a source resolution"))?;
    if selected.resolution.manifest != result.resolution.manifest
        || selected.resolution.defaults != result.resolution.defaults
    {
        return Err(Error::internal(
            "builder result differs from the pinned source resolution",
        ));
    }

    snapshot.state = ExecutionState::Preparing {
        stage: Stage::Publishing,
    };
    capsid_host::atomic_json(&directory.status(), snapshot)?;
    fault::point(root, "builder_publication", config.attempt)?;
    match (result.outcome, selected.cached) {
        (Outcome::Reused, Some(image)) => Ok(Completed {
            image,
            cache_hit: true,
            conversion: Some(selected.conversion),
            publication: None,
        }),
        (Outcome::Materialized { output_bytes, .. }, None) => publish_output(
            root,
            config,
            &vm,
            output_bytes,
            result.resolution,
            selected.key,
            selected.conversion,
        ),
        _ => Err(Error::internal(
            "builder did not follow its materialization decision",
        )),
    }
}

fn stage_vm(
    root: &Path,
    directory: &PreparationDir,
    config: &Config,
    snapshot: &mut Snapshot,
    vm: &Path,
) -> Result<()> {
    capsid_host::private_directory(vm)?;
    Channel::in_directory(vm).check()?;
    for (asset, name) in [
        (&config.assets.kernel, KERNEL),
        (&config.assets.builder, RUNTIME_DISK),
    ] {
        asset.verify()?;
        fs::copy(&asset.path, vm.join(name))?;
        fs::set_permissions(vm.join(name), fs::Permissions::from_mode(0o444))?;
    }

    let input = directory.input();
    capsid_host::private_directory(&input)?;
    let source = root.artifact(&config.request.archive);
    if ContentDigest::read(File::open(&source)?)? != config.request.archive {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::InvalidInput,
            "source archive checksum mismatch",
        )));
    }

    fs::copy(&source, input.join(INPUT_ARCHIVE))?;
    if let Some(reference) = &config.request.reference {
        fs::write(input.join(INPUT_REFERENCE), reference)?;
    }

    let disks = Disks::for_archive(source.metadata()?.len());
    let input_disk = vm.join(INPUT_DISK);
    format_disk(
        root,
        directory,
        config,
        snapshot,
        &input_disk,
        disks.input_mib,
        Some(&input),
    )?;
    let work_disk = vm.join(WORK_DISK);
    format_disk(
        root,
        directory,
        config,
        snapshot,
        &work_disk,
        disks.work_mib,
        None,
    )?;
    disk::allocate(&vm.join(APPLICATION_DISK), mib(disks.output_mib))?;
    for name in [INPUT_DISK, WORK_DISK, APPLICATION_DISK] {
        if config.mode == RuntimeMode::Jailed {
            capsid_host::chown_nobody(&vm.join(name))?;
        }

        let mode = if name == INPUT_DISK { 0o444 } else { 0o600 };
        fs::set_permissions(vm.join(name), fs::Permissions::from_mode(mode))?;
    }

    vmm_config(config, vm).write(&vm.join(CONFIG))?;
    Ok(())
}

fn vmm_config(config: &Config, vm: &Path) -> VmConfig {
    let path = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            vm.join(name).display().to_string()
        }
    };
    VmConfig::new(
        path(KERNEL),
        &format!("{KERNEL_ARGUMENT}={}", config.attempt),
        BUILDER_VCPUS,
        BUILDER_GUEST_MIB,
        path(VSOCK_SOCKET),
    )
    .drive(Drive::root("runtime", path(RUNTIME_DISK)))
    .drive(Drive::read_only("input", path(INPUT_DISK)))
    .drive(Drive::writable("work", path(WORK_DISK)))
    .drive(Drive::writable("output", path(APPLICATION_DISK)))
}

fn preparation_timeout(input_bytes: u64) -> Duration {
    PREPARATION_TIMEOUT + Duration::from_secs(input_bytes / PREPARATION_BYTES_PER_SECOND)
}

// Bounds the whole pipeline for an archive: formatting both scratch disks,
// then running the builder over the input disk.
pub(crate) fn pipeline_timeout(archive_bytes: u64) -> Duration {
    2 * FORMAT_TIMEOUT + preparation_timeout(mib(Disks::for_archive(archive_bytes).input_mib))
}

fn builder_command(root: &Path, config: &Config, vm: &Path) -> Result<Command> {
    let firecracker = config.firecracker.as_ref().ok_or_else(|| {
        Error::unsupported("this worker is not configured for the firecracker runtime")
    })?;
    let files = VmmFiles {
        api_socket: false,
        config_file: true,
    };
    let mut command = firecracker.command(root, config.mode, config.attempt, vm, files);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    Ok(command)
}

// Runs the builder VM to exit and returns its status with the source
// resolution it negotiated.
fn run_builder(
    root: &Path,
    directory: &PreparationDir,
    config: &Config,
    snapshot: &mut Snapshot,
    vm: &Path,
) -> Result<(ExitStatus, Option<Negotiated>)> {
    let mut child = match builder_command(root, config, vm)?.spawn() {
        Ok(child) => child,
        Err(error) => {
            snapshot.runtime = ProcessState::Exited { code: None };
            return Err(error.into());
        }
    };
    let mut capture = None;
    let mut selection = None;
    let input_bytes = fs::metadata(vm.join(INPUT_DISK))?.len();
    let deadline = Instant::now() + preparation_timeout(input_bytes);
    let execution = (|| -> Result<()> {
        snapshot.runtime = ProcessState::Running {
            process: capsid_host::process_identity(child.id())?,
        };
        snapshot.state = ExecutionState::Preparing {
            stage: Stage::Validating,
        };
        capsid_host::atomic_json(&directory.status(), snapshot)?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::internal("missing builder stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| Error::internal("missing builder stderr"))?;
        capture = Some(capsid_host::output::capture(
            stdout,
            stderr,
            directory.serial(),
        ));
        selection = negotiate(root, directory, config, snapshot, &mut child, deadline)?;
        wait(&mut child, deadline, "image preparation")
    })();
    if child.try_wait()?.is_none() {
        child.kill()?;
    }

    let status = child.wait()?;
    snapshot.runtime = ProcessState::Exited {
        code: status.code(),
    };
    if let Some(capture) = capture {
        capture
            .join()
            .map_err(|_| Error::internal("builder serial collector failed"))??;
    }

    if let Some(failure) = reported_failure(directory, config) {
        return Err(failure.into());
    }

    execution?;
    Ok((status, selection))
}

fn reported_failure(directory: &PreparationDir, config: &Config) -> Option<ImageFailure> {
    let serial = capsid_host::read_json::<RetainedLog>(&directory.serial()).ok()?;
    String::from_utf8_lossy(&serial.bytes)
        .lines()
        .rev()
        .filter_map(|line| line.strip_prefix(console::BUILDER_FAILURE))
        .filter_map(|line| serde_json::from_str::<FailureReport>(line).ok())
        .find(|report| {
            report.version == VERSION
                && report.attempt == config.attempt
                && report.failure.is_bounded()
        })
        .map(|report| report.failure)
}

fn builder_report(
    directory: &PreparationDir,
    config: &Config,
    status: &ExitStatus,
) -> Result<Report> {
    if !status.success() {
        return Err(Error::internal(format!("builder VMM exited: {status}")));
    }

    let serial = capsid_host::read_json::<RetainedLog>(&directory.serial())?;
    let serial = String::from_utf8_lossy(&serial.bytes);
    if serial.contains("Kernel panic")
        || !serial
            .lines()
            .any(|line| line.trim() == console::BUILDER_COMMITTED)
    {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::Unclassified,
            "builder did not commit its output",
        )));
    }

    let messages = serial
        .lines()
        .filter_map(|line| line.strip_prefix(console::BUILDER_RESULT))
        .collect::<Vec<_>>();
    let [message] = messages.as_slice() else {
        return Err(Error::internal("builder result is missing or ambiguous"));
    };
    let result: Report = serde_json::from_str(message)?;
    if result.resolution.version != VERSION
        || result.resolution.attempt != config.attempt
        || result.preparer != PREPARER
    {
        return Err(Error::internal("builder result has a different identity"));
    }
    Ok(result)
}

fn publish_output(
    root: &Path,
    config: &Config,
    vm: &Path,
    output_bytes: u64,
    resolution: Resolution,
    key: ConversionKey,
    conversion: Conversion,
) -> Result<Completed> {
    let application = OpenOptions::new()
        .write(true)
        .open(vm.join(APPLICATION_DISK))?;
    if !(mib(MIN_OUTPUT_MIB)..=MAX_OUTPUT_BYTES).contains(&output_bytes)
        || !output_bytes.is_multiple_of(BLOCK_SIZE)
        || output_bytes > application.metadata()?.len()
    {
        return Err(Error::internal("builder returned an invalid output size"));
    }

    // Only shrink after the VMM has exited and its committed result is validated.
    application.set_len(output_bytes)?;
    application.sync_all()?;
    let process = process_defaults(&resolution.defaults)?;
    config.assets.kernel.verify()?;
    config.assets.runtime.verify()?;
    let kernel = &config.assets.kernel;
    let runtime = &config.assets.runtime;
    let application = Artifact {
        path: vm.join(APPLICATION_DISK),
        digest: ContentDigest::read(File::open(vm.join(APPLICATION_DISK))?)?,
        size_bytes: output_bytes,
    };
    let manifest = image::transfer_manifest(
        [kernel, runtime, &application],
        resolution.defaults.argv(),
        resolution.defaults.environment.clone(),
        process,
    )?;
    let id = ContentDigest::of(&manifest);
    let (objects, metadata) = image::manifest_requirements(&id, &manifest)?;
    let publication = ArtifactCache::open(root).reserve(
        TransferId::new(),
        objects.clone(),
        Some(metadata),
        WriterKind::Preparation,
    )?;
    for (object, source) in objects.iter().zip([kernel, runtime, &application]) {
        publication.publish(object, &source.path)?;
    }

    image::import_manifest(root, &id, &manifest, &publication)?;
    let image = PreparedRecord {
        id,
        manifest: resolution.manifest,
        defaults: resolution.defaults,
        assets: config.assets.fingerprint(),
        conversion: Some(key),
    };
    conversion.publish(&image)?;
    fault::point(root, "builder_cached", config.attempt)?;
    Ok(Completed {
        image,
        cache_hit: false,
        conversion: Some(conversion),
        publication: Some(publication),
    })
}

fn prepare_container(
    root: &Path,
    directory: &PreparationDir,
    config: &Config,
    snapshot: &mut Snapshot,
) -> Result<Completed> {
    let limits = ImageLimits::default();
    let archive = root.artifact(&config.request.archive);
    let size_bytes = check_source(&archive)?;
    let layout = directory.layout();
    let resolved = capsid_image::unpack_transport(File::open(&archive)?, &layout, &limits)
        .and_then(|()| VerifiedImage::load(&layout, config.request.reference.as_deref(), &limits));
    fs::remove_dir_all(&layout)?;
    let resolved = resolved?;
    snapshot.state = ExecutionState::Preparing {
        stage: Stage::Publishing,
    };
    capsid_host::atomic_json(&directory.status(), snapshot)?;
    let manifest = image::container_manifest(
        config.request.runtime,
        &resolved.manifest,
        &Artifact::cached(config.request.archive.clone(), size_bytes),
    )?;
    let id = ContentDigest::of(&manifest);
    let (objects, metadata) = image::manifest_requirements(&id, &manifest)?;
    let publication = ArtifactCache::open(root).reserve(
        TransferId::new(),
        objects.clone(),
        Some(metadata),
        WriterKind::Preparation,
    )?;
    for object in &objects {
        publication.publish(object, &archive)?;
    }

    image::import_manifest(root, &id, &manifest, &publication)?;
    Ok(Completed {
        image: PreparedRecord {
            id,
            manifest: resolved.manifest,
            defaults: resolved.defaults,
            assets: config.request.runtime.to_string(),
            conversion: None,
        },
        cache_hit: false,
        conversion: None,
        publication: Some(publication),
    })
}

fn negotiate(
    root: &Path,
    directory: &PreparationDir,
    config: &Config,
    snapshot: &mut Snapshot,
    child: &mut Child,
    deadline: Instant,
) -> Result<Option<Negotiated>> {
    let channel = Channel::in_directory(&runtime_dir(root, config));
    let Some(mut stream) = connect_builder(&channel, child, deadline)? else {
        return Ok(None);
    };
    // Resolving a source can take longer than connecting did; the
    // preparation's own deadline bounds it.
    stream.set_deadline(deadline);
    let resolution: Resolution = read_frame(&mut stream)?;
    if resolution.version != VERSION || resolution.attempt != config.attempt {
        return Err(Error::internal(
            "builder resolution has the wrong version or attempt",
        ));
    }

    if config
        .request
        .manifest
        .as_ref()
        .is_some_and(|pinned| *pinned != resolution.manifest)
    {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::ConversionFailed,
            "builder resolved a different manifest than the registry pinned",
        )));
    }

    process_defaults(&resolution.defaults)?;
    let key = ConversionKey::create(&resolution.manifest, &config.assets.fingerprint())?;
    snapshot.resolution = Some(ResolvedSource {
        manifest: resolution.manifest.clone(),
        conversion: key.clone(),
    });
    snapshot.state = ExecutionState::Preparing {
        stage: Stage::Resolved,
    };
    capsid_host::atomic_json(&directory.status(), snapshot)?;
    // The selected digest is durable before the first materialization side effect.
    fault::point(root, "builder_resolved", config.attempt)?;
    let conversion = claim_conversion(root, &key, child, deadline)?;
    let cached = conversion.load(root, &key)?;
    if cached
        .as_ref()
        .is_some_and(|image| image.defaults != resolution.defaults)
    {
        return Err(Error::internal(
            "cached conversion has different process defaults",
        ));
    }

    snapshot.state = ExecutionState::Preparing {
        stage: if cached.is_some() {
            Stage::CacheHit
        } else {
            Stage::Unpacking
        },
    };
    capsid_host::atomic_json(&directory.status(), snapshot)?;
    write_frame(
        &mut stream,
        &Decision {
            version: VERSION,
            attempt: config.attempt,
            action: if cached.is_some() {
                Action::Reuse
            } else {
                Action::Materialize
            },
        },
    )?;
    Ok(Some(Negotiated {
        key,
        resolution,
        conversion,
        cached,
    }))
}

fn connect_builder(
    channel: &Channel,
    child: &mut Child,
    deadline: Instant,
) -> Result<Option<DeadlineStream>> {
    loop {
        if child.try_wait()?.is_some() {
            return Ok(None);
        }

        if Instant::now() >= deadline {
            return Err(Error::timed_out("builder resolution deadline expired"));
        }
        match channel.connect(
            ports::BUILDER,
            CONNECT_TIMEOUT.min(deadline.saturating_duration_since(Instant::now())),
        ) {
            Ok(stream) => return Ok(Some(stream)),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::BrokenPipe
                ) =>
            {
                thread::sleep(POLL_INTERVAL)
            }
            Err(error) => return Err(error.into()),
        }
    }
}

// Another builder may hold the conversion for the same source; wait while it
// works and this builder is still alive.
fn claim_conversion(
    root: &Path,
    key: &ConversionKey,
    child: &mut Child,
    deadline: Instant,
) -> Result<Conversion> {
    loop {
        match Conversion::claim(root, key) {
            Ok(conversion) => return Ok(conversion),
            Err(error)
                if error.category() == Category::Busy
                    && Instant::now() < deadline
                    && child.try_wait()?.is_none() =>
            {
                thread::sleep(POLL_INTERVAL)
            }
            Err(error) => return Err(error),
        }
    }
}

fn wait(child: &mut Child, deadline: Instant, what: &str) -> Result<()> {
    capsid_core::poll_until(
        deadline.saturating_duration_since(Instant::now()),
        POLL_INTERVAL,
        || Ok::<_, io::Error>(child.try_wait()?.map(drop)),
    )?
    .ok_or_else(|| Error::timed_out(format!("{what} timed out")))
}

#[derive(Debug, PartialEq, Eq)]
struct Disks {
    input_mib: u64,

    work_mib: u64,

    output_mib: u64,
}

impl Disks {
    const EXPANSION: u64 = 4;

    fn for_archive(bytes: u64) -> Self {
        let archive = bytes.div_ceil(MIB);
        let expanded = archive
            .saturating_mul(Self::EXPANSION)
            .clamp(MIN_OUTPUT_MIB, MAX_OUTPUT_MIB);
        Self {
            input_mib: (archive + archive / 16 + 64).max(96),
            work_mib: (archive + expanded + expanded / 8 + 256).max(512),
            output_mib: (expanded + expanded / 8 + 64).clamp(512, MAX_OUTPUT_MIB),
        }
    }
}

fn format_disk(
    root: &Path,
    directory: &PreparationDir,
    config: &Config,
    snapshot: &mut Snapshot,
    path: &Path,
    size_mib: u64,
    source: Option<&Path>,
) -> Result<()> {
    disk::allocate(path, mib(size_mib))?;
    let mut command = Ext4 {
        source,
        ..Ext4::root()
    }
    .mkfs(path);
    command.stdin(Stdio::null());
    snapshot.state = ExecutionState::Preparing {
        stage: Stage::Formatting,
    };
    snapshot.formatter = FormatterState::Starting;
    capsid_host::atomic_json(&directory.status(), snapshot)?;
    fault::point(root, "builder_formatter_authorized", config.attempt)?;
    let deadline = Instant::now() + FORMAT_TIMEOUT;
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            snapshot.formatter = FormatterState::Exited { code: None };
            capsid_host::atomic_json(&directory.status(), snapshot)?;
            return Err(error.into());
        }
    };
    let execution = (|| {
        fault::point(root, "builder_formatter_spawned", config.attempt)?;
        let process = match capsid_host::process_identity(child.id()) {
            Ok(process) => process,
            Err(_) if child.try_wait()?.is_some() => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        snapshot.formatter = FormatterState::Running { process };
        capsid_host::atomic_json(&directory.status(), snapshot)?;
        fault::point(root, "builder_formatter_recorded", config.attempt)?;
        wait(
            &mut child,
            deadline,
            "builder scratch filesystem formatting",
        )
    })();
    if child.try_wait()?.is_none() {
        child.kill()?;
    }

    let status = child.wait()?;
    snapshot.formatter = FormatterState::Exited {
        code: status.code(),
    };
    capsid_host::atomic_json(&directory.status(), snapshot)?;
    fault::point(root, "builder_formatter_reaped", config.attempt)?;
    execution?;
    if !status.success() {
        return Err(Error::internal(
            "builder scratch filesystem formatting failed",
        ));
    }
    Ok(File::open(path)?.sync_all()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_disks_grow_with_the_archive_within_the_output_limit() {
        let small = Disks::for_archive(mib(17));
        assert_eq!(
            small,
            Disks {
                input_mib: 96,
                work_mib: 512,
                output_mib: 512,
            }
        );
        // A headless browser image: room for the archive, its layout, and the tree.
        let browser = Disks::for_archive(mib(344));
        assert!(browser.input_mib >= 344 + 64);
        assert!(browser.work_mib >= 344 + 4 * 344);
        assert!(browser.output_mib >= 4 * 344);
        let huge = Disks::for_archive(mib(4096));
        assert_eq!(huge.output_mib, MAX_OUTPUT_MIB);
    }

    #[test]
    fn test_a_larger_builder_input_gets_a_longer_deadline() {
        let small = pipeline_timeout(mib(17));
        let postgres = pipeline_timeout(mib(110));
        assert!(small >= 2 * FORMAT_TIMEOUT + PREPARATION_TIMEOUT);
        assert!(postgres > small);
    }
}
