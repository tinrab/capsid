//! One independent supervisor per boot, with durable exit acknowledgement.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use cell_protocol::{GuestAction, GuestResult, GuestState};
mod startup;
use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, StartupStage},
    host,
    image::PreparedImage,
    logs::RetainedLog,
};

/// Snapshot 6 retains classified startup failures.
pub const SNAPSHOT_VERSION: u32 = 6;

/// Whether preparation could have authorized a host disk writer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskClaimState {
    /// Older supervisors did not publish a separate preparation boundary.
    #[default]
    Legacy,
    /// No disk-writing child can have been authorized yet.
    Unclaimed,
    /// The shared disk ownership receipt must exist before preparation.
    Claimed,
}

/// Explicit host execution modes. Diagnostics never count as jailed acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    /// Production prototype path: matching jailer inside a systemd service.
    Jailed,
    /// Trusted-fixture development only, without host isolation claims.
    DiagnosticUnjailed,
}

/// One boot's immutable role. Management boots never launch application commands.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Purpose {
    /// Execute the instance's configured application.
    #[default]
    Application,
    /// Mount an existing private disk for bounded file operations only.
    Files {
        /// Absolute expiry, enforced even after controller loss.
        expires_ms: u64,
        /// Pinned management kernel and runtime, or this image's own runtime.
        runtime: Option<ManagementRuntime>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ManagementRuntime {
    pub kernel: crate::preparation::assets::Asset,
    pub runtime: crate::preparation::assets::Asset,
}

/// Trusted host configuration, written before launching the independent service.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorConfig {
    /// Fixed host-only restricted-network authority for this attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_context: Option<crate::egress::gateway::Context>,
    /// Pinned filesystem source for a new cold-boot instance.
    #[serde(default)]
    pub(crate) template: Option<uuid::Uuid>,
    /// Accepted restore input, absent for ordinary cold boots.
    #[serde(default)]
    pub(crate) restore: Option<crate::checkpoint::restore::Intent>,
    /// Frozen logical mounts required before this application's launch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<cell_protocol::workspace::RequiredMount>,
    /// Trusted local private networking context, absent for legacy instances.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<crate::private_network::Context>,
    /// Independent service publisher; only its process binds host listeners.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<crate::domain::WorkloadId>,
    /// Application execution or a temporary management boot.
    #[serde(default)]
    pub(crate) purpose: Purpose,
    /// Retained instances must never silently receive a replacement empty disk.
    #[serde(default)]
    pub(crate) require_existing_disk: bool,
    /// Host-selected resolver and protected destinations, fixed before launch.
    #[serde(default)]
    pub network: crate::egress::NetworkOptions,
    /// Logical owner of retained writable storage.
    pub instance: InstanceId,
    /// Unique boot identity.
    pub attempt: AttemptId,
    /// Immutable application configuration.
    pub spec: InstanceSpec,
    /// Explicit isolation mode.
    pub mode: RuntimeMode,
    /// Validated static Firecracker binary selected by host installation.
    pub firecracker: PathBuf,
    /// Matching jailer selected by host installation.
    pub jailer: PathBuf,
}

/// Host VMM lifecycle, separate from application exit and retained storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum VmmState {
    /// The supervisor has not spawned the VMM.
    NotStarted,
    /// Spawn is durably authorized, but its process identity is not yet known.
    Starting,
    /// Process identity was observed after spawning.
    Running {
        /// PID and start time bound to this boot.
        process: ProcessIdentity,
    },
    /// Child termination has been confirmed by its parent.
    Exited {
        /// Host exit code, absent for signal termination.
        code: Option<i32>,
    },
}

/// Published by exactly one supervisor, read by the worker after reconnecting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Snapshot schema version.
    pub schema_version: u32,
    /// VM boot identity.
    pub attempt: AttemptId,
    /// Host boot identity.
    pub host_boot_id: String,
    /// Supervisor identity, independently checked during worker recovery.
    pub supervisor: ProcessIdentity,
    /// Actual VMM state.
    pub vmm: VmmState,
    /// Durable boundary before host formatting or VMM creation.
    #[serde(default)]
    pub disk_claims: DiskClaimState,
    /// Application observation.
    pub observed: ObservedState,
}

impl Snapshot {
    pub(crate) fn creation_uncertain(&self) -> bool {
        matches!(self.vmm, VmmState::Starting)
            || (self.schema_version == 1 && matches!(self.vmm, VmmState::NotStarted))
    }
}

/// Worker-published stop intent with a deadline independent of worker lifetime.
#[derive(Debug, Serialize, Deserialize)]
pub struct StopIntent {
    /// Time the stop intent was published.
    pub requested_ms: u64,
    /// Grace period, capped to 30 seconds.
    pub grace_ms: u64,
}

/// Derive the VM's owned root directory from a typed identity.
pub fn vm_root(state: &Path, config: &SupervisorConfig) -> PathBuf {
    match config.mode {
        RuntimeMode::Jailed => state
            .join("jails/firecracker")
            .join(config.attempt.to_string())
            .join("root"),
        RuntimeMode::DiagnosticUnjailed => state
            .join("attempts")
            .join(config.attempt.to_string())
            .join("vm"),
    }
}

/// Run one supervisor. Call only through a host-selected executable and typed attempt ID.
pub fn run(state: &Path, attempt: AttemptId) -> io::Result<()> {
    let directory = state.join("attempts").join(attempt.to_string());
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("supervisor.lock"))?;
    lock.try_lock().map_err(io::Error::other)?;
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    if config.attempt != attempt {
        return Err(io::Error::other(
            "supervisor config has the wrong attempt identity",
        ));
    }
    match (config.spec.egress, &config.restricted_context) {
        (crate::egress::EgressPolicy::Restricted(_), Some(context))
            if context.handle.scope.instance == config.instance
                && context.handle.scope.attempt == attempt
                && context.api_socket.is_absolute() => {}
        (crate::egress::EgressPolicy::Restricted(_), _) | (_, Some(_)) => {
            return Err(io::Error::other(
                "restricted supervisor context does not match execution",
            ));
        }
        (_, None) => {}
    }
    if matches!(config.purpose, Purpose::Files { .. })
        && (!config.spec.published_ports.is_empty()
            || config.spec.egress != crate::egress::EgressPolicy::None
            || config.spec.private_network.is_some()
            || config.private_context.is_some())
    {
        return Err(io::Error::other(
            "file management boots cannot publish ports or enable egress",
        ));
    }
    if directory.join("status.json").exists() {
        return Err(io::Error::other(
            "a boot attempt cannot be launched a second time",
        ));
    }
    let mut snapshot = Snapshot {
        schema_version: SNAPSHOT_VERSION,
        attempt,
        host_boot_id: host::boot_id()?,
        supervisor: host::process_identity(std::process::id())?,
        vmm: VmmState::NotStarted,
        disk_claims: DiskClaimState::Unclaimed,
        observed: ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: None,
        },
    };
    let status_path = directory.join("status.json");
    host::atomic_json(&status_path, &snapshot)?;
    if directory.join("stop.json").exists() {
        snapshot.observed = ObservedState::Stopped { outcome: None };
        snapshot.vmm = VmmState::Exited { code: None };
        return host::atomic_json(&status_path, &snapshot);
    }
    if config.mode == RuntimeMode::DiagnosticUnjailed {
        // Secret bytes arrive only through the inherited anonymous socket.
        host::detach_supervisor_session()?;
    }
    let mut launch_environment = if matches!(config.purpose, Purpose::Application)
        && !config.spec.secret_environment.is_empty()
    {
        let read = || -> io::Result<crate::secrets::LaunchEnvironment> {
            use std::os::fd::AsFd;
            if config.mode != RuntimeMode::DiagnosticUnjailed {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "private secret handoff requires a direct supervisor",
                ));
            }
            let input = io::stdin().as_fd().try_clone_to_owned()?;
            let mut reader = std::os::unix::net::UnixStream::from(input);
            crate::secrets::receive_launch_environment(
                &mut reader,
                config.instance,
                config.attempt,
                &config.spec,
            )
        };
        match read() {
            Ok(environment) => Some(environment),
            Err(error) => {
                snapshot.observed = ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Application,
                    reason: error.to_string(),
                };
                snapshot.vmm = VmmState::Exited { code: None };
                return host::atomic_json(&status_path, &snapshot);
            }
        }
    } else {
        None
    };
    if config.restricted_context.is_some() {
        let environment = launch_environment
            .get_or_insert_with(|| crate::secrets::LaunchEnvironment::new(&config.spec.env));
        environment.configure_proxy(
            crate::egress::gateway::PROXY_ADDRESS,
            config.spec.private_network.as_ref(),
        );
        environment.validate_launch(
            &config.spec.argv,
            &config.spec.process,
            &config.startup_workspaces,
        )?;
    }
    let owned_disks = std::iter::once(crate::disk::Disk::Instance(config.instance))
        .chain(
            config
                .spec
                .mounts
                .iter()
                .map(|mount| crate::disk::Disk::Volume(mount.volume)),
        )
        .collect();
    let mut disk = match crate::disk::DiskClaims::acquire(state, owned_disks, attempt) {
        Ok(disk) => disk,
        Err(error) => {
            snapshot.observed = ObservedState::Failed {
                code: None,
                stage: StartupStage::Preparation,
                reason: error.to_string(),
            };
            snapshot.vmm = VmmState::Exited { code: None };
            return host::atomic_json(&status_path, &snapshot);
        }
    };
    let host_ports = if config.publisher.is_none() {
        config.spec.published_ports.as_slice()
    } else {
        &[]
    };
    snapshot.disk_claims = DiskClaimState::Claimed;
    host::atomic_json(&status_path, &snapshot)?;
    let mut publications = match crate::network::Publications::bind(host_ports) {
        Ok(publications) => publications,
        Err(error) => {
            snapshot.observed = ObservedState::Failed {
                code: None,
                stage: StartupStage::Preparation,
                reason: error.to_string(),
            };
            snapshot.vmm = VmmState::Exited { code: None };
            return host::atomic_json(&status_path, &snapshot);
        }
    };
    crate::fault::checkpoint(state, "supervisor_preparation", attempt)?;
    startup::record(&directory, attempt, startup::Boundary::Preparation)?;
    if let Err(error) = prepare(state, &config, &mut disk) {
        drop(publications);
        snapshot.observed = if disk.creation_uncertain() {
            ObservedState::Unknown {
                reason: format!("private disk writer termination is uncertain: {error}"),
            }
        } else if directory.join("stop.json").try_exists()? {
            ObservedState::Stopped { outcome: None }
        } else {
            ObservedState::Failed {
                code: None,
                stage: StartupStage::Preparation,
                reason: error.to_string(),
            }
        };
        if !disk.creation_uncertain() {
            snapshot.vmm = VmmState::Exited { code: None };
        }
        return host::atomic_json(&status_path, &snapshot);
    }
    if directory.join("stop.json").exists() {
        snapshot.observed = ObservedState::Stopped { outcome: None };
        snapshot.vmm = VmmState::Exited { code: None };
        drop(publications);
        return host::atomic_json(&status_path, &snapshot);
    }
    snapshot.observed = ObservedState::Pending {
        stage: StartupStage::Boot,
        reason: None,
    };
    startup::record(&directory, attempt, startup::Boundary::FilesReady)?;
    host::atomic_json(&status_path, &snapshot)?;
    let root = vm_root(state, &config);
    let public_egress = config.spec.egress == crate::egress::EgressPolicy::Public;
    let mut network = if public_egress
        || config.private_context.is_some()
        || config.restricted_context.is_some()
    {
        let tap_uid = if config.mode == RuntimeMode::Jailed {
            65534
        } else {
            rustix::process::geteuid().as_raw()
        };
        let setup = if let Some(context) = &config.restricted_context {
            crate::egress::NetworkLease::start_restricted(
                &directory,
                attempt,
                config.network.clone(),
                tap_uid,
                config.private_context.clone(),
                context.clone(),
            )
        } else if let Some(context) = &config.private_context {
            crate::egress::NetworkLease::start_private(
                &directory,
                attempt,
                config.network.clone(),
                tap_uid,
                context.clone(),
                public_egress,
            )
        } else {
            crate::egress::NetworkLease::start(&directory, attempt, config.network.clone(), tap_uid)
        };
        match setup {
            Ok(network) => Some(network),
            Err(error) => {
                drop(publications);
                snapshot.observed = ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Preparation,
                    reason: error.to_string(),
                };
                snapshot.vmm = VmmState::Exited { code: None };
                return host::atomic_json(&status_path, &snapshot);
            }
        }
    } else {
        None
    };
    if directory.join("stop.json").exists() {
        drop(publications);
        if let Some(network) = &mut network {
            network.close()?;
        }
        snapshot.observed = ObservedState::Stopped { outcome: None };
        snapshot.vmm = VmmState::Exited { code: None };
        return host::atomic_json(&status_path, &snapshot);
    }
    let mut command = match config.mode {
        RuntimeMode::DiagnosticUnjailed => {
            let mut command = Command::new(&config.firecracker);
            command.args(["--api-sock"]).arg(root.join("api.sock"));
            if config.restore.is_none() {
                command.arg("--config-file").arg(root.join("config.json"));
            }
            command.current_dir(&root);
            command
        }
        RuntimeMode::Jailed => {
            let mut command = Command::new(&config.jailer);
            command
                .arg("--id")
                .arg(attempt.to_string())
                .arg("--exec-file")
                .arg(&config.firecracker)
                .args([
                    "--uid",
                    "65534",
                    "--gid",
                    "65534",
                    "--cgroup-version",
                    "2",
                    "--parent-cgroup",
                ])
                .arg(format!("system.slice/{}", attempt.unit_name()))
                .arg("--chroot-base-dir")
                .arg(state.join("jails"))
                .args(["--", "--api-sock", "/api.sock"]);
            if config.restore.is_none() {
                command.args(["--config-file", "/config.json"]);
            }
            command
        }
    };
    // No external VMM side effect precedes this durable transition. Snapshot 2
    // readers may collect NotStarted resources after their supervisor dies.
    snapshot.vmm = VmmState::Starting;
    host::atomic_json(&status_path, &snapshot)?;
    crate::fault::checkpoint(state, "supervisor_vmm_starting", attempt)?;
    let mut child = match disk.spawn(
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    ) {
        Ok(child) => child,
        Err(error) => {
            snapshot.observed = if disk.creation_uncertain() {
                ObservedState::Unknown {
                    reason: format!("VMM launch or termination is uncertain: {error}"),
                }
            } else {
                ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("VMM launch: {error}"),
                }
            };
            if !disk.creation_uncertain() {
                snapshot.vmm = VmmState::Exited { code: None };
            }
            drop(publications);
            return host::atomic_json(&status_path, &snapshot);
        }
    };
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("missing VMM stdout"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("missing VMM stderr"))?;
    let serial = capture(stdout, stderr, directory.join("serial-log.json"));
    if let Some(network) = &mut network {
        network.vmm_started();
    }
    let result = (|| {
        if config.restore.is_some() {
            crate::checkpoint::restore::load(&config, &root)?;
        }
        Ok(())
    })()
    .and_then(|()| {
        publications
            .start(root.join("vsock.sock"), attempt)
            .and_then(|()| {
                if let Purpose::Files { expires_ms, .. } = &config.purpose {
                    return supervise_files(
                        &mut child,
                        &config,
                        &root,
                        &directory,
                        &mut snapshot,
                        *expires_ms,
                    );
                }
                supervise(
                    &mut child,
                    &config,
                    &root,
                    &directory,
                    &mut snapshot,
                    &mut publications,
                    network.as_mut(),
                    launch_environment,
                )
            })
    });
    if child.try_wait()?.is_none() {
        child.kill()?;
    }
    let status = child.wait()?;
    let disk_result = (|| {
        // Flush the owned backing file after the VMM has ceased writing. This
        // also makes a completed receipt from a legacy cache mode durable when
        // a new management boot retrieves it without publishing another file.
        let backing = File::from(rustix::fs::open(
            state
                .join("instances")
                .join(config.instance.to_string())
                .join("private.ext4"),
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )?);
        if !backing.metadata()?.is_file() {
            return Err(io::Error::other(
                "private disk backing is not a regular file",
            ));
        }
        backing.sync_all()?;
        for mount in &config.spec.mounts {
            let file = File::from(rustix::fs::open(
                crate::volume_jobs::directory(state, mount.volume).join("data.ext4"),
                rustix::fs::OFlags::RDONLY
                    | rustix::fs::OFlags::CLOEXEC
                    | rustix::fs::OFlags::NOFOLLOW,
                rustix::fs::Mode::empty(),
            )?);
            if !file.metadata()?.is_file() {
                return Err(io::Error::other("volume backing is not a regular file"));
            }
            file.sync_all()?;
        }
        disk.release()
    })();
    let result = result.and(disk_result);
    let network_result = network.as_mut().map_or(Ok(()), |network| network.close());
    if let Err(error) = &network_result {
        host::atomic_json(
            &directory.join("network-cleanup-error.json"),
            &serde_json::json!({
                "schema_version":1, "attempt":attempt, "error":error.to_string().chars().take(4096).collect::<String>()
            }),
        )?;
    }
    drop(publications);
    snapshot.vmm = VmmState::Exited {
        code: status.code(),
    };
    if let Err(error) = &result {
        snapshot.observed = ObservedState::Unknown {
            reason: format!("supervisor failed: {error}"),
        };
    }
    serial
        .join()
        .map_err(|_| io::Error::other("serial capture thread failed"))??;
    host::atomic_json(&status_path, &snapshot)?;
    // Keep the lock until child termination and final publication are confirmed.
    drop(lock);
    result.and(network_result)
}

fn publish_observation(
    path: &Path,
    snapshot: &Snapshot,
    publications: &mut crate::network::Publications,
) -> io::Result<()> {
    if matches!(
        snapshot.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    ) {
        publications.close();
    }
    host::atomic_json(path, snapshot)
}

fn prepare(
    state: &Path,
    config: &SupervisorConfig,
    claims: &mut crate::disk::DiskClaims,
) -> io::Result<()> {
    let root = vm_root(state, config);
    private_directory(&root)?;
    let image = PreparedImage::load(
        &state
            .join("images")
            .join(&config.spec.image)
            .join("prepared.json"),
    )
    .map_err(io::Error::other)?;
    if !config.spec.mounts.is_empty()
        && matches!(config.purpose, Purpose::Application)
        && image.volume_mount_version != Some(cell_protocol::volume::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support local volumes; rebuild guest assets and prepare the image again",
        ));
    }
    let private_ports = config
        .spec
        .private_network
        .as_ref()
        .is_some_and(|a| !a.provide.is_empty());
    if (!config.spec.published_ports.is_empty() || private_ports)
        && image.tcp_forwarding_version != Some(cell_protocol::forwarding::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support TCP publication; rebuild the guest bundle and reimport or pull the image",
        ));
    }
    if config.spec.process.readiness.as_ref().is_some_and(|probe| {
        matches!(probe, cell_protocol::ReadinessProbe::Http { .. })
            || !config.spec.published_ports.is_empty()
            || private_ports
    }) && image.readiness_version != Some(cell_protocol::readiness::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support monitored readiness and publication gating; rebuild guest assets and prepare a new image",
        ));
    }
    if config.spec.egress != crate::egress::EgressPolicy::None
        && image.egress_version != Some(crate::egress::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support public egress; rebuild the guest bundle and reimport or pull the image",
        ));
    }
    if config.spec.private_network.is_some()
        && image.private_network_version != Some(crate::private_network::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support private networking",
        ));
    }
    match (&config.spec.private_network, &config.private_context) {
        (None, None) => {}
        (Some(attachment), Some(context))
            if context.instance == config.instance
                && context.attempt == config.attempt
                && &context.attachment == attachment =>
        {
            context.network.validate_attachment(attachment)?;
        }
        _ => {
            return Err(io::Error::other(
                "private attachment does not match trusted launch context",
            ));
        }
    }
    let tcp_ports = config.spec.tcp_ports()?;
    let assets = match &config.purpose {
        Purpose::Files {
            runtime: Some(runtime),
            ..
        } => {
            runtime.kernel.verify()?;
            runtime.runtime.verify()?;
            Some(runtime)
        }
        _ => None,
    };
    for (source, name) in [
        (
            assets
                .as_ref()
                .map_or(image.kernel.path(), |a| a.kernel.path.as_path()),
            "vmlinux",
        ),
        (
            assets
                .as_ref()
                .map_or(image.runtime.path(), |a| a.runtime.path.as_path()),
            "runtime.ext4",
        ),
        (image.application.path(), "application.ext4"),
    ] {
        let target = root.join(name);
        if !target.exists() {
            match (name, assets) {
                ("vmlinux", Some(assets)) => assets.kernel.install(&target)?,
                ("runtime.ext4", Some(assets)) => assets.runtime.install(&target)?,
                _ => fs::hard_link(source, &target)?,
            }
        }
    }
    let private = state.join("instances").join(config.instance.to_string());
    private_directory(&private)?;
    if config.restore.is_some() {
        crate::checkpoint::restore::prepare(state, config, &root)?;
    }
    let disk = private.join("private.ext4");
    if (config.require_existing_disk || matches!(config.purpose, Purpose::Files { .. }))
        && !disk.try_exists()?
    {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "retained instance writable disk is missing; refusing to create an empty replacement",
        ));
    }
    if !disk.exists()
        && let Some(template) = config.template
    {
        crate::template::files::instantiate(state, template, &config.spec, &disk)?;
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &disk,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
            File::open(&disk)?.sync_all()?;
        }
    }
    if !disk.exists() {
        let staging_id = crate::domain::DiskStagingId::new();
        let staging = private.join(format!("private-{staging_id}.ext4.tmp"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)?;
        rustix::fs::fallocate(
            &file,
            rustix::fs::FallocateFlags::empty(),
            0,
            u64::from(config.spec.resources.writable_mib) * 1024 * 1024,
        )?;
        file.sync_all()?;
        let owner = host::process_identity(std::process::id())?;
        // Preserve the exact executable inode even during a developer rebuild.
        let mut command = Command::new("/proc/self/exe");
        command
            .arg("format-private-disk")
            .arg("--state-dir")
            .arg(state)
            .arg("--attempt")
            .arg(config.attempt.to_string())
            .arg("--instance")
            .arg(config.instance.to_string())
            .arg("--staging")
            .arg(staging_id.to_string())
            .arg("--owner-pid")
            .arg(owner.pid.to_string())
            .arg("--owner-start-ticks")
            .arg(owner.start_ticks.to_string());
        claims.format(state, &mut command)?;
        rustix::fs::fallocate(
            &file,
            rustix::fs::FallocateFlags::empty(),
            0,
            u64::from(config.spec.resources.writable_mib) * 1024 * 1024,
        )?;
        if file.metadata()?.blocks().saturating_mul(512)
            < u64::from(config.spec.resources.writable_mib) * 1024 * 1024
        {
            return Err(io::Error::other(
                "private backing did not retain its full physical allocation",
            ));
        }
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &staging,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
        }
        fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))?;
        File::open(&staging)?.sync_all()?;
        fs::rename(&staging, &disk)?;
        File::open(&private)?.sync_all()?;
    }
    if !root.join("private.ext4").exists() {
        fs::hard_link(&disk, root.join("private.ext4"))?;
    }
    let path = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            // Relative device paths let snapshots open the matching files in a
            // fresh attempt directory instead of reopening the source's disks.
            name.to_owned()
        }
    };
    let extra = if matches!(config.purpose, Purpose::Files { .. }) {
        " cell.management=files"
    } else if config.spec.egress != crate::egress::EgressPolicy::None {
        " cell.egress=public"
    } else {
        ""
    };
    let private_boot = if config.private_context.is_some() {
        " cell.network=private"
    } else {
        ""
    };
    let tcp_boot = if tcp_ports.is_empty() {
        String::new()
    } else {
        format!(
            " cell.tcp={}",
            tcp_ports
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    let mut json = serde_json::json!({
        "boot-source": {"kernel_image_path": path("vmlinux"), "boot_args": format!("console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init cell.attempt={}{tcp_boot}{extra}{private_boot}{}", config.attempt, if config.template.is_some() && !config.require_existing_disk { " cell.template=fresh" } else { "" })},
        "machine-config": {"vcpu_count": config.spec.resources.vcpus, "mem_size_mib": config.spec.resources.memory_mib},
        "drives": [
            {"drive_id":"runtime","path_on_host":path("runtime.ext4"),"is_root_device":true,"is_read_only":true},
            {"drive_id":"application","path_on_host":path("application.ext4"),"is_root_device":false,"is_read_only":true},
            {"drive_id":"private","path_on_host":path("private.ext4"),"is_root_device":false,"is_read_only":false,"cache_type":"Writeback"}
        ],
        "vsock":{"guest_cid":3,"uds_path":path("vsock.sock")}
    });
    if config.spec.egress != crate::egress::EgressPolicy::None || config.private_context.is_some() {
        json["network-interfaces"] = serde_json::json!([{"iface_id":"eth0","host_dev_name":"guest0","guest_mac":"02:fc:00:00:00:02"}]);
    }
    for (index, mount) in config.spec.mounts.iter().enumerate() {
        let name = format!("volume-{index}.ext4");
        let backing = crate::volume_jobs::directory(state, mount.volume).join("data.ext4");
        if !fs::symlink_metadata(&backing)?.is_file() {
            return Err(io::Error::other("volume backing is not a regular file"));
        }
        fs::hard_link(&backing, root.join(&name))?;
        json["drives"].as_array_mut().ok_or_else(|| io::Error::other("missing VM drives"))?.push(serde_json::json!({
            "drive_id":format!("volume-{index}"),"path_on_host":path(&name),"is_root_device":false,"is_read_only":mount.read_only,"cache_type":"Writeback"
        }));
    }
    host::atomic_json(&root.join("config.json"), &json)?;
    fs::set_permissions(root.join("config.json"), fs::Permissions::from_mode(0o444))?;
    Ok(())
}

fn configure_volumes(socket: &Path, config: &SupervisorConfig) -> io::Result<()> {
    if config.spec.mounts.is_empty() {
        return Ok(());
    }
    if !matches!(
        host::guest_request(
            socket,
            config.attempt,
            "volume-capabilities",
            GuestAction::Capabilities
        ),
        Ok(GuestResult::Capabilities {
            volume_mount_version: Some(cell_protocol::volume::VERSION),
            ..
        })
    ) {
        return Err(io::Error::other(
            "guest runtime does not support local volume mounting",
        ));
    }
    let mounts = config
        .spec
        .mounts
        .iter()
        .enumerate()
        .map(|(index, mount)| {
            Ok(cell_protocol::volume::Mount {
                device: u8::try_from(index).map_err(io::Error::other)?,
                target: mount.target.clone(),
                read_only: mount.read_only,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    match host::guest_request(
        socket,
        config.attempt,
        "volume-mounts",
        GuestAction::MountVolumes { mounts },
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => Ok(()),
        GuestResult::Error { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other(
            "unexpected guest volume mount acknowledgement",
        )),
    }
}

fn supervise_files(
    child: &mut Child,
    config: &SupervisorConfig,
    root: &Path,
    directory: &Path,
    snapshot: &mut Snapshot,
    expires_ms: u64,
) -> io::Result<()> {
    snapshot.vmm = VmmState::Running {
        process: host::process_identity(child.id())?,
    };
    let status = directory.join("status.json");
    host::atomic_json(&status, snapshot)?;
    let startup_deadline = Instant::now() + Duration::from_secs(30);
    let expiry = Instant::now()
        + Duration::from_millis(expires_ms.saturating_sub(host::unix_millis()?).min(300_000));
    let socket = root.join("vsock.sock");
    let mut ready = false;
    let mut stopping = None;
    loop {
        if let Some(exit) = child.try_wait()? {
            if !matches!(snapshot.observed, ObservedState::Stopped { .. }) {
                snapshot.observed = ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("file-management guest exited: {exit}"),
                };
            }
            return Ok(());
        }
        if stopping.is_none()
            && (directory.join("stop.json").try_exists()? || Instant::now() >= expiry)
        {
            let _ = host::guest_request(
                &socket,
                config.attempt,
                "management-stop",
                GuestAction::Stop { grace_ms: 0 },
            );
            stopping = Some(Instant::now() + Duration::from_secs(2));
        }
        if stopping.is_some_and(|deadline| Instant::now() >= deadline) {
            child.kill()?;
            child.wait()?;
            snapshot.observed = ObservedState::Stopped { outcome: None };
            return Ok(());
        }
        if stopping.is_none() && !ready {
            if let Ok(GuestResult::State {
                state: GuestState::Ready,
            }) = host::guest_request(
                &socket,
                config.attempt,
                "management-hello",
                GuestAction::Hello,
            ) {
                if !matches!(
                    host::guest_request(
                        &socket,
                        config.attempt,
                        "management-capabilities",
                        GuestAction::Capabilities
                    ),
                    Ok(GuestResult::Capabilities {
                        file_copy_version: Some(1),
                        file_management_version: Some(1),
                        ..
                    })
                ) {
                    return Err(io::Error::other(
                        "guest runtime does not support stopped-instance file management; configure the current --guest-assets bundle",
                    ));
                }
                configure_volumes(&socket, config)?;
                match host::guest_request(
                    &socket,
                    config.attempt,
                    "management-enable",
                    GuestAction::ManageFiles {
                        user: config.spec.process.user.clone(),
                    },
                )? {
                    GuestResult::State {
                        state: GuestState::FilesReady,
                    } => {
                        ready = true;
                        snapshot.observed = ObservedState::Running {
                            application_ready: false,
                            readiness: None,
                        };
                        host::atomic_json(&status, snapshot)?;
                    }
                    result => {
                        return Err(io::Error::other(format!(
                            "could not enable file management: {result:?}"
                        )));
                    }
                }
            }
            if !ready && Instant::now() >= startup_deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "file-management guest readiness deadline expired",
                ));
            }
        }
        if stopping.is_some() {
            snapshot.observed = ObservedState::Stopped { outcome: None };
        }
        thread::sleep(Duration::from_millis(50));
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep boot-owned resources and the nonpersistent launch environment explicit."
)]
fn supervise(
    child: &mut Child,
    config: &SupervisorConfig,
    root: &Path,
    directory: &Path,
    snapshot: &mut Snapshot,
    publications: &mut crate::network::Publications,
    mut network: Option<&mut crate::egress::NetworkLease>,
    mut launch_environment: Option<crate::secrets::LaunchEnvironment>,
) -> io::Result<()> {
    let identity = match host::process_identity(child.id()) {
        Ok(identity) => identity,
        Err(error) => {
            if let Some(status) = child.try_wait()? {
                snapshot.observed = ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("VMM exited before guest startup: {status}"),
                };
                return Ok(());
            }
            return Err(error);
        }
    };
    snapshot.vmm = VmmState::Running { process: identity };
    startup::record(directory, config.attempt, startup::Boundary::VmmStarted)?;
    let status_path = directory.join("status.json");
    publish_observation(&status_path, snapshot, publications)?;
    let mut persisted_snapshot = snapshot.clone();
    let mut persisted_log_end = None;
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut stop_deadline = None;
    let mut stop_sent = false;
    let mut application_attempted = config.restore.is_some();
    let mut launched = false;
    let mut workspace_capable = config.startup_workspaces.is_empty();
    let mut workspace_blocked = None;
    let mut terminal_deadline = None;
    let mut logs = RetainedLog::default();
    let socket = root.join("vsock.sock");
    let mut pool_deadline: Option<crate::pool::Deadline> = None;
    loop {
        if pool_deadline.is_none() {
            let path = directory.join(crate::pool::runtime::DEADLINE_FILE);
            if path.try_exists()? {
                let accepted: crate::pool::Deadline = host::read_json(&path)?;
                if accepted.version != crate::pool::VERSION
                    || accepted.selection.attempt != config.attempt
                    || accepted.selection.instance != config.instance
                {
                    return Err(io::Error::other("invalid pool lease deadline owner"));
                }
                pool_deadline = Some(accepted);
            }
        }
        let mut lease_limit = None;
        if let Some(accepted) = &pool_deadline {
            let now = host::boot_time()?;
            let remaining = if accepted.selection.deadline.boot_id == now.boot_id {
                accepted
                    .selection
                    .deadline
                    .millis
                    .saturating_sub(now.millis)
            } else {
                0
            };
            lease_limit = Some(Instant::now() + Duration::from_millis(remaining));
            if accepted.selection.deadline.boot_id != now.boot_id
                || accepted.selection.deadline.reached_by(&now)
            {
                publications.disable();
                stop_deadline.get_or_insert_with(Instant::now);
            }
        }
        let checkpoint_intent = directory.join("checkpoint.json");
        if launched && stop_deadline.is_none() && checkpoint_intent.try_exists()? {
            let intent: crate::checkpoint::CaptureIntent = host::read_json(&checkpoint_intent)?;
            publications.close();
            snapshot.observed = ObservedState::Running {
                application_ready: false,
                readiness: None,
            };
            host::atomic_json(&status_path, snapshot)?;
            crate::fault::checkpoint(
                state_root(directory)?,
                "session_before_capture",
                config.attempt,
            )?;
            match crate::checkpoint::capture(state_root(directory)?, config, root, &intent) {
                Ok(_) => {
                    crate::fault::checkpoint(
                        state_root(directory)?,
                        "session_after_publish",
                        config.attempt,
                    )?;
                    child.kill()?;
                    child.wait()?;
                    crate::fault::checkpoint(
                        state_root(directory)?,
                        "session_after_vmm_exit",
                        config.attempt,
                    )?;
                    snapshot.observed = ObservedState::Stopped { outcome: None };
                    return Ok(());
                }
                Err(error) => {
                    let published = crate::checkpoint::directory(state_root(directory)?, intent.id)
                        .join("manifest.json")
                        .try_exists()?;
                    let resumed = !published
                        && crate::checkpoint::cancel_capture(config, root, &intent).is_ok();
                    host::atomic_json(
                        &directory.join("checkpoint-error.json"),
                        &serde_json::json!({"version":crate::checkpoint::VERSION,"checkpoint":intent.id,"source_resumed":resumed,"error":error.to_string()}),
                    )?;
                    fs::rename(
                        &checkpoint_intent,
                        directory.join("checkpoint-handled.json"),
                    )?;
                    if !resumed {
                        return Err(error);
                    }
                    if root.join("checkpoint-stage").try_exists()? {
                        fs::remove_dir_all(root.join("checkpoint-stage"))?;
                    }
                    let ports = if config.publisher.is_none() {
                        config.spec.published_ports.as_slice()
                    } else {
                        &[]
                    };
                    *publications = crate::network::Publications::bind(ports)?;
                    publications.start(root.join("vsock.sock"), config.attempt)?;
                }
            }
        }
        if let Some(network) = &mut network {
            network.check()?;
        }
        publications.check()?;
        if !matches!(
            snapshot.observed,
            ObservedState::Pending { .. } | ObservedState::Running { .. }
        ) {
            publications.disable();
        }
        if let Some(status) = child.try_wait()? {
            if !matches!(
                snapshot.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) {
                snapshot.observed = if application_attempted {
                    ObservedState::Unknown {
                        reason: format!(
                            "VMM exited with {status} without a confirmed application result"
                        ),
                    }
                } else {
                    ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Boot,
                        reason: format!("VMM exited during guest startup: {status}"),
                    }
                };
            }
            return Ok(());
        }
        if stop_deadline.is_none() && directory.join("stop.json").exists() {
            publications.disable();
            let intent: StopIntent = host::read_json(&directory.join("stop.json"))?;
            let remaining = intent
                .grace_ms
                .min(30_000)
                .saturating_sub(host::unix_millis()?.saturating_sub(intent.requested_ms));
            stop_deadline = Some(Instant::now() + Duration::from_millis(remaining));
        }
        if let Some(stop_deadline) = stop_deadline
            && Instant::now() >= stop_deadline
        {
            child.kill()?;
            child.wait()?;
            if !matches!(
                snapshot.observed,
                ObservedState::Stopped { outcome: Some(_) }
            ) {
                snapshot.observed = ObservedState::Stopped { outcome: None };
            }
            return Ok(());
        }
        let lifecycle_limit = [
            lease_limit,
            stop_deadline,
            terminal_deadline,
            (!launched).then_some(deadline),
        ]
        .into_iter()
        .flatten()
        .min();
        let request = |id, action| {
            let timeout = lifecycle_limit
                .map(|limit| limit.saturating_duration_since(Instant::now()))
                .unwrap_or(Duration::from_secs(2))
                .min(Duration::from_secs(2));
            host::guest_request_timeout(&socket, config.attempt, id, action, timeout)
        };
        if stop_deadline.is_some() && !stop_sent {
            stop_sent = request("stop", GuestAction::Stop { grace_ms: 1000 }).is_ok();
        }
        let response = request("status", GuestAction::Status);
        if let Ok(GuestResult::State { state }) = response {
            match state {
                GuestState::Ready if !application_attempted => {
                    startup::record(
                        directory,
                        config.attempt,
                        startup::Boundary::ManagementReady,
                    )?;
                    if let Err(error) = configure_volumes(&socket, config) {
                        child.kill()?;
                        child.wait()?;
                        snapshot.observed = ObservedState::Failed {
                            code: None,
                            stage: StartupStage::Application,
                            reason: error.to_string(),
                        };
                        return Ok(());
                    }
                    snapshot.observed = ObservedState::Pending {
                        stage: if config.startup_workspaces.is_empty() {
                            StartupStage::Application
                        } else {
                            StartupStage::Workspaces
                        },
                        reason: None,
                    };
                    publish_observation(&status_path, snapshot, publications)?;
                    persisted_snapshot.clone_from(snapshot);
                    application_attempted = true;
                }
                GuestState::Ready if launched => {
                    snapshot.observed = ObservedState::Unknown {
                        reason: "guest lost its application state during the same boot".to_owned(),
                    };
                    return Ok(());
                }
                GuestState::Ready => {}
                GuestState::FilesReady => {
                    return Err(io::Error::other(
                        "application boot unexpectedly entered management mode",
                    ));
                }
                GuestState::Running {
                    application_ready,
                    readiness,
                    ..
                } => {
                    launched = true;
                    snapshot.observed = ObservedState::Running {
                        application_ready,
                        readiness,
                    };
                }
                GuestState::Exited { outcome } => {
                    snapshot.observed = ObservedState::Stopped {
                        outcome: Some(outcome),
                    };
                    terminal_deadline.get_or_insert(Instant::now() + Duration::from_secs(5));
                }
                GuestState::LaunchFailed { message } => {
                    child.kill()?;
                    child.wait()?;
                    snapshot.observed = ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Application,
                        reason: message,
                    };
                    return Ok(());
                }
            }
            if application_attempted
                && !launched
                && matches!(snapshot.observed, ObservedState::Pending { .. })
                && stop_deadline.is_none()
            {
                if !workspace_capable {
                    workspace_capable = matches!(
                        request("workspace-capabilities", GuestAction::Capabilities),
                        Ok(GuestResult::Capabilities {
                            workspace_mount_version: Some(cell_protocol::workspace::MOUNT_VERSION),
                            ..
                        })
                    );
                    if !workspace_capable {
                        snapshot.observed = ObservedState::Failed {
                            code: None,
                            stage: StartupStage::Workspaces,
                            reason: "guest does not support required workspace startup mounts"
                                .into(),
                        };
                        child.kill()?;
                        child.wait()?;
                        return Ok(());
                    }
                }
                if config.spec.process.readiness.as_ref().is_some_and(|probe| {
                    matches!(probe, cell_protocol::ReadinessProbe::Http { .. })
                        || !config.spec.published_ports.is_empty()
                }) && !matches!(
                    request("readiness-capabilities", GuestAction::Capabilities),
                    Ok(GuestResult::Capabilities {
                        readiness_version: Some(cell_protocol::readiness::VERSION),
                        ..
                    })
                ) {
                    snapshot.observed = ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Application,
                        reason: "guest does not support monitored readiness and publication gating"
                            .into(),
                    };
                    child.kill()?;
                    child.wait()?;
                    return Ok(());
                }
                if config.template.is_some()
                    && !matches!(
                        request("template-capabilities", GuestAction::Capabilities),
                        Ok(GuestResult::Capabilities {
                            filesystem_template_version: Some(
                                cell_protocol::FILESYSTEM_TEMPLATE_VERSION
                            ),
                            ..
                        })
                    )
                {
                    snapshot.observed = ObservedState::Failed {
code: None, stage: StartupStage::Application, reason: "guest runtime does not support fresh filesystem-template initialization".into() };
                    child.kill()?;
                    child.wait()?;
                    return Ok(());
                }
                if launch_environment.is_some() {
                    crate::fault::checkpoint(
                        directory,
                        "secret_before_guest_launch",
                        config.attempt,
                    )?;
                }
                let result = request(
                    "main-launch",
                    GuestAction::Launch {
                        workspaces: config.startup_workspaces.clone(),
                        argv: config.spec.argv.clone(),
                        env: launch_environment
                            .as_ref()
                            .map_or(&config.spec.env, |environment| environment.expose())
                            .clone(),
                        settings: config.spec.process.clone(),
                    },
                );
                match result {
                    Ok(GuestResult::WorkspacesPending { version, message })
                        if version == cell_protocol::workspace::MOUNT_VERSION =>
                    {
                        workspace_blocked = Some(message);
                        snapshot.observed = ObservedState::Pending {
                            stage: StartupStage::Workspaces,
                            reason: None,
                        };
                    }
                    Ok(GuestResult::State {
                        state:
                            GuestState::Running {
                                application_ready,
                                readiness,
                                ..
                            },
                    }) => {
                        launched = true;
                        snapshot.observed = ObservedState::Running {
                            application_ready,
                            readiness,
                        };
                    }
                    Ok(GuestResult::State {
                        state: GuestState::LaunchFailed { message },
                    }) => {
                        child.kill()?;
                        child.wait()?;
                        snapshot.observed = ObservedState::Failed {
                            code: None,
                            stage: StartupStage::Application,
                            reason: message,
                        };
                        return Ok(());
                    }
                    _ => {}
                }
            }
            if launched {
                launch_environment.take();
            }
            let log_deadline = Instant::now() + Duration::from_millis(200);
            let mut logs_caught_up = false;
            for _ in 0..32 {
                if Instant::now() >= log_deadline
                    || (stop_deadline.is_none() && directory.join("stop.json").exists())
                {
                    break;
                }
                let limit = lifecycle_limit.map_or(log_deadline, |limit| limit.min(log_deadline));
                match host::guest_request_timeout(
                    &socket,
                    config.attempt,
                    "logs",
                    GuestAction::Logs { offset: logs.end },
                    limit.saturating_duration_since(Instant::now()),
                ) {
                    Ok(GuestResult::Logs {
                        offset,
                        next_offset,
                        bytes,
                        ..
                    }) if offset.checked_add(bytes.len() as u64) == Some(next_offset) => {
                        if bytes.is_empty() {
                            logs_caught_up = true;
                            break;
                        }
                        logs.append(offset, &bytes)?;
                    }
                    _ => break,
                }
            }
            // Quiet polls need no disk allocation. Only advance these cursors
            // after durable publication; changed output and exit facts still
            // have to reach storage before acknowledging the guest.
            if persisted_log_end != Some(logs.end) {
                host::atomic_json(&directory.join("application-log.json"), &logs)?;
                persisted_log_end = Some(logs.end);
            }
            if *snapshot != persisted_snapshot {
                publish_observation(&status_path, snapshot, publications)?;
                persisted_snapshot.clone_from(snapshot);
            }
            // The exit result and final available output are durable before ACK.
            if terminal_deadline.is_some() && logs_caught_up {
                let _ = request("exit-ack", GuestAction::AckExit);
            }
        }
        if !launched && Instant::now() >= deadline && terminal_deadline.is_none() {
            child.kill()?;
            child.wait()?;
            snapshot.observed = if let Some(reason) = workspace_blocked {
                ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Workspaces,
                    reason: format!("required workspace startup deadline expired: {reason}"),
                }
            } else if application_attempted {
                ObservedState::Unknown {
                    reason: "application launch response was not confirmed before startup deadline"
                        .to_owned(),
                }
            } else {
                ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: "guest readiness deadline expired".to_owned(),
                }
            };
            return Ok(());
        }
        if terminal_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn state_root(attempt: &Path) -> io::Result<&Path> {
    attempt
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| io::Error::other("attempt directory has no state root"))
}

pub(crate) fn capture(
    stdout: impl Read + Send + 'static,
    stderr: impl Read + Send + 'static,
    path: PathBuf,
) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || {
        let (sender, receiver) = std::sync::mpsc::sync_channel(8);
        let stdout = pipe(stdout, sender.clone());
        let stderr = pipe(stderr, sender);
        let mut log = RetainedLog::default();
        let mut last_flush = Instant::now();
        let mut dirty = false;
        loop {
            match receiver.recv_timeout(Duration::from_millis(200)) {
                Ok(bytes) => {
                    log.append(log.end, &bytes)?;
                    dirty = true;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
            if dirty && last_flush.elapsed() >= Duration::from_millis(200) {
                host::atomic_json(&path, &log)?;
                last_flush = Instant::now();
                dirty = false;
            }
        }
        stdout
            .join()
            .map_err(|_| io::Error::other("serial stdout reader panicked"))??;
        stderr
            .join()
            .map_err(|_| io::Error::other("serial stderr reader panicked"))??;
        host::atomic_json(&path, &log)
    })
}

fn pipe(
    mut reader: impl Read + Send + 'static,
    sender: std::sync::mpsc::SyncSender<Vec<u8>>,
) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || {
        let mut bytes = [0; 4096];
        loop {
            match reader.read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(count) => {
                    if sender.send(bytes[..count].to_vec()).is_err() {
                        return Ok(());
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    })
}

/// Create private directories without granting guest processes access to host state.
pub fn private_directory(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if !metadata.is_dir()
                || metadata.uid() != rustix::process::geteuid().as_raw()
                || metadata.permissions().mode() & 0o077 != 0
            {
                return Err(io::Error::other(format!(
                    "{} must be an owned private directory; existing directories are never chmodded implicitly",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancelled_bootstrap_claims_attempt_without_spawning_vmm() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let attempt = AttemptId::new();
        let directory = temporary.path().join("attempts").join(attempt.to_string());
        private_directory(&directory)?;
        let config = SupervisorConfig {
            restricted_context: None,
            template: None,
            restore: None,
            startup_workspaces: Vec::new(),
            private_context: None,
            publisher: None,
            require_existing_disk: false,
            purpose: Purpose::Application,
            network: Default::default(),
            instance: InstanceId::new(),
            attempt,
            spec: InstanceSpec {
                workspaces: Vec::new(),
                private_network: None,
                secret_environment: Default::default(),
                restart: Default::default(),
                auto_remove: false,
                mounts: Vec::new(),
                egress: Default::default(),
                published_ports: Vec::new(),
                name: "cancelled".to_owned(),
                image: "unused".to_owned(),
                argv: vec!["/app/hello".to_owned()],
                env: Default::default(),
                process: Default::default(),
                resources: Default::default(),
            },
            mode: RuntimeMode::DiagnosticUnjailed,
            firecracker: "/does/not/exist/firecracker".into(),
            jailer: "/does/not/exist/jailer".into(),
        };
        host::atomic_json(&directory.join("supervisor.json"), &config)?;
        host::atomic_json(
            &directory.join("stop.json"),
            &StopIntent {
                requested_ms: host::unix_millis()?,
                grace_ms: 0,
            },
        )?;
        run(temporary.path(), attempt)?;
        let snapshot: Snapshot = host::read_json(&directory.join("status.json"))?;
        assert!(matches!(snapshot.vmm, VmmState::Exited { code: None }));
        assert_eq!(snapshot.observed, ObservedState::Stopped { outcome: None });
        assert!(run(temporary.path(), attempt).is_err());
        Ok(())
    }

    #[test]
    fn shared_directories_are_rejected_without_changing_their_permissions() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let shared = directory.path().join("shared");
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o755))?;
        assert!(private_directory(&shared).is_err());
        assert_eq!(fs::metadata(shared)?.permissions().mode() & 0o777, 0o755);
        Ok(())
    }
}
