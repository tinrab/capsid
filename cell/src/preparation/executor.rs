use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use cell_image::{
    ContentDigest, ImageLimits, VerifiedImage,
    builder::{
        BLOCK_SIZE, BUILDER_PORT, BUILDER_PROTOCOL_VERSION, BuildOutcome, BuilderAction,
        BuilderDecision, BuilderFailure, BuilderResolution, BuilderResult, MAX_OUTPUT_MIB,
        MIN_OUTPUT_MIB, PREPARER,
    },
    failure::{FailureCategory, ImageFailure},
};
use cell_protocol::{read_frame, write_frame};
use serde::{Deserialize, Serialize};

use super::{
    BUILDER_GUEST_MIB, BUILDER_VCPUS, ImportRequest, PreparedRecord, ResolvedSource,
    assets::{Asset, Assets},
    cache::{Conversion, ConversionKey},
};
use crate::{
    domain::{AttemptId, PreparationId, ProcessIdentity, Runtime, TransferId},
    fault, host,
    image::{self, Content},
    logs::RetainedLog,
    runtime::Channel,
    storage::{ArtifactCache, Writer, WriterKind},
    supervisor::{self, ProcessState, RuntimeMode},
    worker::DriverPaths,
};

const FORMAT_TIMEOUT: Duration = Duration::from_secs(60);

/// Physical ownership of the host scratch formatter, separate from the VMM.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum FormatterState {
    /// No formatter has been spawned by this supervisor.
    NotStarted,
    /// Spawn is authorized, but its identity has not been committed.
    Starting,
    /// The formatter may still write its assigned scratch disk.
    Running { process: ProcessIdentity },
    /// The parent has reaped its formatter.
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
    pub paths: DriverPaths,
    pub host_boot_id: String,
    #[serde(default)]
    pub storage_version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub id: PreparationId,
    pub attempt: AttemptId,
    pub host_boot_id: String,
    pub supervisor: ProcessIdentity,
    pub runtime: ProcessState,
    pub formatter: FormatterState,
    pub state: ExecutionState,
    #[serde(default)]
    pub resolution: Option<ResolvedSource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ExecutionState {
    Preparing {
        stage: String,
    },
    Ready {
        image: Box<PreparedRecord>,
        #[serde(default)]
        cache_hit: bool,
    },
    Failed {
        reason: String,
        #[serde(default)]
        category: FailureCategory,
    },
}

struct Completed {
    image: PreparedRecord,
    cache_hit: bool,
    conversion: Option<Conversion>,
    publication: Option<Writer>,
}

struct Selection {
    key: ConversionKey,
    resolution: BuilderResolution,
    conversion: Conversion,
    cached: Option<PreparedRecord>,
}

pub(crate) fn directory(root: &Path, id: PreparationId) -> PathBuf {
    root.join("preparations").join(id.to_string())
}

pub(crate) fn runtime_dir(root: &Path, config: &Config) -> PathBuf {
    match config.mode {
        RuntimeMode::DiagnosticUnjailed => directory(root, config.id).join("vm"),
        RuntimeMode::Jailed => root
            .join("jails/firecracker")
            .join(config.attempt.to_string())
            .join("root"),
    }
}

/// Run an independently supervised image preparation. Invoked by the selected host executable.
pub fn run_worker(root: &Path, id: PreparationId, owner: ProcessIdentity) -> io::Result<()> {
    let authorized_attempt = super::guard::authorize_worker(root, id, &owner)?;
    let directory = directory(root, id);
    let config: Config = host::read_json(&directory.join("config.json"))?;
    if config.storage_version != 1
        || config.id != id
        || config.attempt != authorized_attempt
        || config.host_boot_id != host::boot_id()?
        || directory.join("status.json").exists()
    {
        return Err(io::Error::other(
            "preparation identity is stale or already claimed",
        ));
    }
    let mut snapshot = Snapshot {
        id,
        attempt: config.attempt,
        host_boot_id: config.host_boot_id.clone(),
        supervisor: host::process_identity(std::process::id())?,
        runtime: ProcessState::NotStarted,
        formatter: FormatterState::NotStarted,
        state: ExecutionState::Preparing {
            stage: "allocating".to_owned(),
        },
        resolution: None,
    };
    host::atomic_json(&directory.join("status.json"), &snapshot)?;
    fault::checkpoint(root, "builder_preparation", config.attempt)?;
    let result = match config.request.runtime {
        Runtime::Firecracker => execute(root, &directory, &config, &mut snapshot),
        Runtime::Docker => prepare_container(root, &directory, &config, &mut snapshot),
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
            let failure = ImageFailure::from_io(&error, FailureCategory::ConversionFailed);
            snapshot.state = ExecutionState::Failed {
                reason: failure.reason,
                category: failure.category,
            };
            (None, None)
        }
    };
    host::atomic_json(&directory.join("status.json"), &snapshot)?;
    if let Some(publication) = publication {
        let receipt = publication.finish()?;
        ArtifactCache::open(root)
            .lock()?
            .consume(receipt.transfer)?;
    }
    drop(conversion);
    fault::checkpoint(root, "builder_ready", config.attempt)?;
    Ok(())
}

fn execute(
    root: &Path,
    directory: &Path,
    config: &Config,
    snapshot: &mut Snapshot,
) -> io::Result<Completed> {
    let vm = runtime_dir(root, config);
    supervisor::private_directory(&vm)?;
    Channel::in_directory(&vm).check()?;
    for (asset, name) in [
        (&config.assets.kernel, "vmlinux"),
        (&config.assets.builder, "runtime.ext4"),
    ] {
        asset.verify()?;
        fs::copy(&asset.path, vm.join(name))?;
        fs::set_permissions(vm.join(name), fs::Permissions::from_mode(0o444))?;
    }
    let input = directory.join("input");
    supervisor::private_directory(&input)?;
    let source = root.join("artifacts").join(config.request.archive.hex());
    if ContentDigest::read(File::open(&source)?)? != config.request.archive {
        return Err(io::Error::other(ImageFailure::new(
            FailureCategory::InvalidInput,
            "source archive checksum mismatch",
        )));
    }
    fs::copy(&source, input.join("image.tar"))?;
    if let Some(reference) = &config.request.reference {
        fs::write(input.join("reference"), reference)?;
    }
    let disks = Disks::for_archive(source.metadata()?.len());
    format_disk(
        root,
        directory,
        config,
        snapshot,
        &vm.join("input.ext4"),
        disks.input_mib,
        Some(&input),
    )?;
    format_disk(
        root,
        directory,
        config,
        snapshot,
        &vm.join("work.ext4"),
        disks.work_mib,
        None,
    )?;
    allocate(&vm.join("application.ext4"), disks.output_mib)?;
    for name in ["input.ext4", "work.ext4", "application.ext4"] {
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                vm.join(name),
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
        }
        fs::set_permissions(
            vm.join(name),
            fs::Permissions::from_mode(if name == "input.ext4" { 0o444 } else { 0o600 }),
        )?;
    }
    let path = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            vm.join(name).display().to_string()
        }
    };
    let vmm = serde_json::json!({
        "boot-source":{"kernel_image_path":path("vmlinux"),"boot_args":format!("console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init cell.builder={}",config.attempt)},
        "machine-config":{"vcpu_count":BUILDER_VCPUS,"mem_size_mib":BUILDER_GUEST_MIB},
        "vsock":{"guest_cid":3,"uds_path":path("vsock.sock")},
        "drives":[
            {"drive_id":"runtime","path_on_host":path("runtime.ext4"),"is_root_device":true,"is_read_only":true},
            {"drive_id":"input","path_on_host":path("input.ext4"),"is_root_device":false,"is_read_only":true},
            {"drive_id":"work","path_on_host":path("work.ext4"),"is_root_device":false,"is_read_only":false,"cache_type":"Writeback"},
            {"drive_id":"output","path_on_host":path("application.ext4"),"is_root_device":false,"is_read_only":false,"cache_type":"Writeback"}
        ]
    });
    host::atomic_json(&vm.join("config.json"), &vmm)?;
    fs::set_permissions(vm.join("config.json"), fs::Permissions::from_mode(0o444))?;
    let firecracker = config.paths.firecracker.as_ref().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "this worker is not configured for the firecracker runtime",
        )
    })?;
    let mut command = match config.mode {
        RuntimeMode::DiagnosticUnjailed => {
            let mut command = Command::new(&firecracker.firecracker);
            command
                .arg("--no-api")
                .arg("--config-file")
                .arg(vm.join("config.json"));
            command
        }
        RuntimeMode::Jailed => {
            let mut command = Command::new(&firecracker.jailer);
            command
                .arg("--id")
                .arg(config.attempt.to_string())
                .arg("--exec-file")
                .arg(&firecracker.firecracker)
                .args([
                    "--uid",
                    "65534",
                    "--gid",
                    "65534",
                    "--cgroup-version",
                    "2",
                    "--parent-cgroup",
                ])
                .arg(format!("system.slice/{}", config.attempt.unit_name()))
                .arg("--chroot-base-dir")
                .arg(root.join("jails"))
                .args(["--", "--no-api", "--config-file", "/config.json"]);
            command
        }
    };
    let mut child = match command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            snapshot.runtime = ProcessState::Exited { code: None };
            return Err(error);
        }
    };
    let mut capture = None;
    let mut selection = None;
    let deadline = Instant::now() + Duration::from_secs(180);
    let execution = (|| -> io::Result<()> {
        snapshot.runtime = ProcessState::Running {
            process: host::process_identity(child.id())?,
        };
        snapshot.state = ExecutionState::Preparing {
            stage: "validating".to_owned(),
        };
        host::atomic_json(&directory.join("status.json"), snapshot)?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("missing builder stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("missing builder stderr"))?;
        capture = Some(supervisor::capture(
            stdout,
            stderr,
            directory.join("serial.json"),
        ));
        selection = negotiate(root, directory, config, snapshot, &mut child, deadline)?;
        wait(
            &mut child,
            deadline.saturating_duration_since(Instant::now()),
        )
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
            .map_err(|_| io::Error::other("builder serial collector failed"))??;
    }
    let retained = host::read_json::<RetainedLog>(&directory.join("serial.json"));
    if let Ok(serial) = &retained
        && let Some(failure) = String::from_utf8_lossy(&serial.bytes)
            .lines()
            .rev()
            .filter_map(|line| line.strip_prefix("CELL_BUILDER_FAILURE:"))
            .filter_map(|line| serde_json::from_str::<BuilderFailure>(line).ok())
            .find(|report| {
                report.schema_version == 1
                    && report.attempt == config.attempt.to_string()
                    && report.failure.reason.len() <= 4096
                    && !report.failure.reason.chars().any(char::is_control)
            })
    {
        return Err(io::Error::other(failure.failure));
    }
    execution?;
    if !status.success() {
        return Err(io::Error::other(format!("builder VMM exited: {status}")));
    }
    let serial = retained?;
    let serial = String::from_utf8_lossy(&serial.bytes);
    if serial.contains("Kernel panic")
        || !serial
            .lines()
            .any(|line| line.trim() == "CELL_BUILDER_COMMITTED")
    {
        return Err(io::Error::other(ImageFailure::new(
            FailureCategory::Unclassified,
            "builder did not commit its output",
        )));
    }
    let messages = serial
        .lines()
        .filter_map(|line| line.strip_prefix("CELL_BUILDER_RESULT:"))
        .collect::<Vec<_>>();
    let [message] = messages.as_slice() else {
        return Err(io::Error::other("builder result is missing or ambiguous"));
    };
    let result: BuilderResult = serde_json::from_str(message).map_err(io::Error::other)?;
    if result.resolution.schema_version != BUILDER_PROTOCOL_VERSION
        || result.resolution.attempt != config.attempt.to_string()
        || result.preparer != PREPARER
    {
        return Err(io::Error::other("builder result has a different identity"));
    }
    let selected = selection
        .ok_or_else(|| io::Error::other("builder committed without a source resolution"))?;
    if selected.resolution.manifest != result.resolution.manifest
        || selected.resolution.defaults != result.resolution.defaults
    {
        return Err(io::Error::other(
            "builder result differs from the pinned source resolution",
        ));
    }
    snapshot.state = ExecutionState::Preparing {
        stage: "publishing".to_owned(),
    };
    host::atomic_json(&directory.join("status.json"), snapshot)?;
    fault::checkpoint(root, "builder_publication", config.attempt)?;
    let output_bytes = match (result.outcome, selected.cached) {
        (BuildOutcome::Reused, Some(image)) => {
            return Ok(Completed {
                image,
                cache_hit: true,
                conversion: Some(selected.conversion),
                publication: None,
            });
        }
        (BuildOutcome::Materialized { output_bytes, .. }, None) => output_bytes,
        _ => {
            return Err(io::Error::other(
                "builder did not follow its materialization decision",
            ));
        }
    };
    let application = OpenOptions::new()
        .write(true)
        .open(vm.join("application.ext4"))?;
    if !(MIN_OUTPUT_MIB * 1024 * 1024..=MAX_OUTPUT_MIB * 1024 * 1024).contains(&output_bytes)
        || !output_bytes.is_multiple_of(BLOCK_SIZE)
        || output_bytes > application.metadata()?.len()
    {
        return Err(io::Error::other("builder returned an invalid output size"));
    }
    // Only shrink after the VMM has exited and its committed result is validated.
    application.set_len(output_bytes)?;
    application.sync_all()?;
    let process = image::process_defaults(&result.resolution.defaults).map_err(io::Error::other)?;
    config.assets.kernel.verify()?;
    config.assets.runtime.verify()?;
    let kernel = &config.assets.kernel;
    let runtime = &config.assets.runtime;
    let application = Asset {
        path: vm.join("application.ext4"),
        sha256: ContentDigest::read(File::open(vm.join("application.ext4"))?)?
            .hex()
            .to_owned(),
        size_bytes: output_bytes,
    };
    let content = |asset: &Asset| Content {
        sha256: asset.sha256.clone(),
        size_bytes: asset.size_bytes,
    };
    let manifest = image::transfer_manifest(
        [content(kernel), content(runtime), content(&application)],
        result.resolution.defaults.argv(),
        result.resolution.defaults.environment.clone(),
        process,
    )
    .map_err(io::Error::other)?;
    let id = image::content_id(&manifest);
    let (objects, metadata) =
        image::manifest_requirements(&id, &manifest).map_err(io::Error::other)?;
    let publication = ArtifactCache::open(root).reserve(
        TransferId::new(),
        objects.clone(),
        Some(metadata),
        WriterKind::Preparation,
    )?;
    for (object, source) in objects.iter().zip([kernel, runtime, &application]) {
        publication.publish(object, &source.path)?;
    }
    image::import_manifest(root, &id, &manifest, &publication).map_err(io::Error::other)?;
    let image = PreparedRecord {
        id,
        manifest: result.resolution.manifest,
        defaults: result.resolution.defaults,
        assets: config.assets.fingerprint(),
        conversion: Some(selected.key),
    };
    selected.conversion.publish(&image)?;
    fault::checkpoint(root, "builder_cached", config.attempt)?;
    Ok(Completed {
        image,
        cache_hit: false,
        conversion: Some(selected.conversion),
        publication: Some(publication),
    })
}

/// Validate and resolve the archive as the builder would, and publish it as a
/// container image. The worker that runs a container loads it into Docker.
fn prepare_container(
    root: &Path,
    directory: &Path,
    config: &Config,
    snapshot: &mut Snapshot,
) -> io::Result<Completed> {
    let limits = ImageLimits::default();
    let archive = root.join("artifacts").join(config.request.archive.hex());
    let size_bytes = fs::metadata(&archive)?.len();
    if size_bytes > limits.source_bytes {
        return Err(io::Error::other(ImageFailure::new(
            FailureCategory::ResourceLimit,
            "source archive exceeds the source byte limit",
        )));
    }
    let layout = directory.join("layout");
    let resolved = cell_image::unpack_transport(File::open(&archive)?, &layout, &limits)
        .and_then(|()| VerifiedImage::load(&layout, config.request.reference.as_deref(), &limits));
    fs::remove_dir_all(&layout)?;
    let resolved = resolved.map_err(|error| {
        io::Error::other(ImageFailure::new(
            FailureCategory::InvalidInput,
            error.to_string(),
        ))
    })?;
    snapshot.state = ExecutionState::Preparing {
        stage: "publishing".to_owned(),
    };
    host::atomic_json(&directory.join("status.json"), snapshot)?;
    let manifest = image::container_manifest(
        &resolved.manifest,
        Content {
            sha256: config.request.archive.hex().to_owned(),
            size_bytes,
        },
    )
    .map_err(io::Error::other)?;
    let id = image::content_id(&manifest);
    let (objects, metadata) =
        image::manifest_requirements(&id, &manifest).map_err(io::Error::other)?;
    let publication = ArtifactCache::open(root).reserve(
        TransferId::new(),
        objects.clone(),
        Some(metadata),
        WriterKind::Preparation,
    )?;
    for object in &objects {
        publication.publish(object, &archive)?;
    }
    image::import_manifest(root, &id, &manifest, &publication).map_err(io::Error::other)?;
    Ok(Completed {
        image: PreparedRecord {
            id,
            manifest: resolved.manifest,
            defaults: resolved.defaults,
            assets: Runtime::Docker.to_string(),
            conversion: None,
        },
        cache_hit: false,
        conversion: None,
        publication: Some(publication),
    })
}

fn negotiate(
    root: &Path,
    directory: &Path,
    config: &Config,
    snapshot: &mut Snapshot,
    child: &mut Child,
    deadline: Instant,
) -> io::Result<Option<Selection>> {
    let channel = Channel::in_directory(&runtime_dir(root, config));
    let mut stream = loop {
        if child.try_wait()?.is_some() {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "builder resolution deadline expired",
            ));
        }
        match channel.connect(
            BUILDER_PORT,
            Duration::from_secs(2).min(deadline.saturating_duration_since(Instant::now())),
        ) {
            Ok(stream) => break stream,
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
                thread::sleep(Duration::from_millis(20))
            }
            Err(error) => return Err(error),
        }
    };
    // Resolving a source can take longer than connecting did; the
    // preparation's own deadline bounds it.
    stream.set_deadline(deadline);
    let resolution: BuilderResolution = read_frame(&mut stream)?;
    if resolution.schema_version != BUILDER_PROTOCOL_VERSION
        || resolution.attempt != config.attempt.to_string()
    {
        return Err(io::Error::other(
            "builder resolution has the wrong version or attempt",
        ));
    }
    image::process_defaults(&resolution.defaults).map_err(io::Error::other)?;
    let key = ConversionKey::create(&resolution.manifest, &config.assets.fingerprint())?;
    snapshot.resolution = Some(ResolvedSource {
        manifest: resolution.manifest.clone(),
        conversion: key.clone(),
    });
    snapshot.state = ExecutionState::Preparing {
        stage: "resolved".to_owned(),
    };
    host::atomic_json(&directory.join("status.json"), snapshot)?;
    // The selected digest is durable before the first materialization side effect.
    fault::checkpoint(root, "builder_resolved", config.attempt)?;
    let conversion = loop {
        match Conversion::claim(root, &key) {
            Ok(conversion) => break conversion,
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    && Instant::now() < deadline
                    && child.try_wait()?.is_none() =>
            {
                thread::sleep(Duration::from_millis(20))
            }
            Err(error) => return Err(error),
        }
    };
    let cached = conversion.load(root, &key)?;
    if cached
        .as_ref()
        .is_some_and(|image| image.defaults != resolution.defaults)
    {
        return Err(io::Error::other(
            "cached conversion has different process defaults",
        ));
    }
    snapshot.state = ExecutionState::Preparing {
        stage: if cached.is_some() {
            "cache_hit"
        } else {
            "unpacking"
        }
        .to_owned(),
    };
    host::atomic_json(&directory.join("status.json"), snapshot)?;
    write_frame(
        &mut stream,
        &BuilderDecision {
            schema_version: BUILDER_PROTOCOL_VERSION,
            attempt: config.attempt.to_string(),
            action: if cached.is_some() {
                BuilderAction::Reuse
            } else {
                BuilderAction::Materialize
            },
        },
    )?;
    Ok(Some(Selection {
        key,
        resolution,
        conversion,
        cached,
    }))
}

fn wait(child: &mut Child, timeout: Duration) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    while child.try_wait()?.is_none() {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "image preparation deadline expired",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

fn allocate(path: &Path, mib: u64) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    rustix::fs::fallocate(
        &file,
        rustix::fs::FallocateFlags::empty(),
        0,
        mib * 1024 * 1024,
    )?;
    file.sync_all()?;
    Ok(file)
}

/// Builder disk sizes for one source archive, in MiB.
#[derive(Debug, PartialEq, Eq)]
struct Disks {
    /// The archive, plus ext4 metadata and journal.
    input_mib: u64,
    /// The unpacked OCI layout and the materialized tree.
    work_mib: u64,
    /// The published application filesystem.
    output_mib: u64,
}

impl Disks {
    /// Compressed layers typically expand two to three times; allow four.
    const EXPANSION: u64 = 4;

    fn for_archive(bytes: u64) -> Self {
        let archive = bytes.div_ceil(1024 * 1024);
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
    directory: &Path,
    config: &Config,
    snapshot: &mut Snapshot,
    path: &Path,
    mib: u64,
    source: Option<&Path>,
) -> io::Result<()> {
    allocate(path, mib)?;
    let mut command = Command::new("mkfs.ext4");
    command.args([
        "-q",
        "-F",
        "-E",
        "root_owner=0:0,lazy_itable_init=0,lazy_journal_init=0",
    ]);
    if let Some(source) = source {
        command.arg("-d").arg(source);
    }
    command.arg(path).stdin(Stdio::null());
    snapshot.state = ExecutionState::Preparing {
        stage: "formatting".to_owned(),
    };
    snapshot.formatter = FormatterState::Starting;
    host::atomic_json(&directory.join("status.json"), snapshot)?;
    fault::checkpoint(root, "builder_formatter_authorized", config.attempt)?;
    let deadline = Instant::now() + FORMAT_TIMEOUT;
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            snapshot.formatter = FormatterState::Exited { code: None };
            host::atomic_json(&directory.join("status.json"), snapshot)?;
            return Err(error);
        }
    };
    let execution = (|| {
        fault::checkpoint(root, "builder_formatter_spawned", config.attempt)?;
        let process = match host::process_identity(child.id()) {
            Ok(process) => process,
            Err(_) if child.try_wait()?.is_some() => return Ok(()),
            Err(error) => return Err(error),
        };
        snapshot.formatter = FormatterState::Running { process };
        host::atomic_json(&directory.join("status.json"), snapshot)?;
        fault::checkpoint(root, "builder_formatter_recorded", config.attempt)?;
        wait(
            &mut child,
            deadline.saturating_duration_since(Instant::now()),
        )
        .map_err(|error| {
            if error.kind() == io::ErrorKind::TimedOut {
                io::Error::new(
                    error.kind(),
                    "builder scratch filesystem formatting deadline expired",
                )
            } else {
                error
            }
        })
    })();
    if child.try_wait()?.is_none() {
        child.kill()?;
    }
    let status = child.wait()?;
    snapshot.formatter = FormatterState::Exited {
        code: status.code(),
    };
    host::atomic_json(&directory.join("status.json"), snapshot)?;
    fault::checkpoint(root, "builder_formatter_reaped", config.attempt)?;
    execution?;
    if !status.success() {
        return Err(io::Error::other(
            "builder scratch filesystem formatting failed",
        ));
    }
    File::open(path)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_disks_grow_with_the_archive_within_the_output_limit() {
        let small = Disks::for_archive(17 * 1024 * 1024);
        assert_eq!(
            small,
            Disks {
                input_mib: 96,
                work_mib: 512,
                output_mib: 512,
            }
        );
        // A headless browser image: room for the archive, its layout, and the tree.
        let browser = Disks::for_archive(344 * 1024 * 1024);
        assert!(browser.input_mib >= 344 + 64);
        assert!(browser.work_mib >= 344 + 4 * 344);
        assert!(browser.output_mib >= 4 * 344);
        let huge = Disks::for_archive(4 * 1024 * 1024 * 1024);
        assert_eq!(huge.output_mib, MAX_OUTPUT_MIB);
    }
}
