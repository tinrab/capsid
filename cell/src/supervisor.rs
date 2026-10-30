//! One independent supervisor per boot, with durable exit acknowledgement.

use crate::versions;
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
use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, StartupStage},
    host,
    image::PreparedImage,
    logs::RetainedLog,
};

mod monitor;
mod prepare;
mod startup;

pub(crate) use monitor::capture;
use monitor::*;
use prepare::*;

/// Whether preparation could have authorized a host disk writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskClaimState {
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
    /// Trusted local private networking context, absent without private networks.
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
    pub disk_claims: DiskClaimState,
    /// Application observation.
    pub observed: ObservedState,
}

impl Snapshot {
    pub(crate) fn creation_uncertain(&self) -> bool {
        matches!(self.vmm, VmmState::Starting)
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
        (egress, Some(context))
            if egress.policy().is_some()
                && context.handle.scope.instance == config.instance
                && context.handle.scope.attempt == attempt
                && context.api_socket.is_absolute() => {}
        (egress, _) if egress.policy().is_some() => {
            return Err(io::Error::other(
                "restricted supervisor context does not match execution",
            ));
        }
        (_, Some(_)) => {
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
        schema_version: versions::STATE,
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
        if config.spec.egress.public() {
            environment.configure_broker(crate::egress::gateway::PROXY_ADDRESS);
        } else {
            environment.configure_proxy(
                crate::egress::gateway::PROXY_ADDRESS,
                config.spec.private_network.as_ref(),
            );
        }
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
    let public_egress = config.spec.egress.public();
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
                public_egress,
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
        // also makes a completed receipt durable when a new management boot
        // retrieves it without publishing another file.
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
mod tests;
