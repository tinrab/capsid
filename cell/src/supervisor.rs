//! One independent supervisor per boot, with durable exit acknowledgement.

use crate::{
    checkpoint::restore::Intent,
    disk::{Disk, DiskClaims},
    domain::{
        AttemptId, InstanceId, InstanceSpec, ObservedState, ProcessIdentity, StartupStage,
        WorkloadId,
    },
    egress::{
        EgressPolicy, NetworkLease, NetworkOptions, NetworkPlan,
        gateway::{self, Proxied},
    },
    fault, host, image,
    network::Publications,
    preparation::assets::Asset,
    runtime::{Channel, Process, RuntimeConfig, docker, firecracker},
    secrets::{self, LaunchEnvironment},
    versions,
};
use cell_protocol::boot;
use std::{
    env,
    ffi::OsString,
    fs::{self, File},
    io,
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    process::{self, Stdio},
};

use serde::{Deserialize, Serialize};

mod monitor;
mod startup;

pub(crate) use monitor::capture;
use monitor::*;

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
    pub kernel: Asset,
    pub runtime: Asset,
}

/// Trusted host configuration, written before launching the independent service.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorConfig {
    /// Fixed host-only restricted-network authority for this attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_context: Option<gateway::Context>,
    /// Pinned filesystem source for a new cold-boot instance.
    #[serde(default)]
    pub(crate) template: Option<uuid::Uuid>,
    /// Accepted restore input, absent for ordinary cold boots.
    #[serde(default)]
    pub(crate) restore: Option<Intent>,
    /// Frozen logical mounts required before this application's launch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<cell_protocol::workspace::RequiredMount>,
    /// Trusted local private networking context, absent without private networks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<crate::private_network::Context>,
    /// Independent service publisher; only its process binds host listeners.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<WorkloadId>,
    /// Application execution or a temporary management boot.
    #[serde(default)]
    pub(crate) purpose: Purpose,
    /// Retained instances must never silently receive a replacement empty disk.
    #[serde(default)]
    pub(crate) require_existing_disk: bool,
    /// Host-selected resolver and protected destinations, fixed before launch.
    #[serde(default)]
    pub network: NetworkOptions,
    /// Logical owner of retained writable storage.
    pub instance: InstanceId,
    /// Unique boot identity.
    pub attempt: AttemptId,
    /// Immutable application configuration.
    pub spec: InstanceSpec,
    /// Explicit isolation mode.
    pub mode: RuntimeMode,
    /// The runtime that executes this attempt, with host-selected binaries.
    pub runtime: RuntimeConfig,
}

/// Host runtime process lifecycle, separate from application exit and retained storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProcessState {
    /// The supervisor has not spawned the runtime process.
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

/// `systemd-run` arguments that give a jailed supervisor unit the launching
/// worker's network namespace and the environment an unjailed supervisor
/// would inherit: tool `PATH`, TLS trust settings, and Cell's own `CELL_*`
/// configuration. A unit would otherwise start in the init network namespace
/// with systemd's default environment. Nothing else is forwarded, because a
/// `systemd-run` command line is visible to every user on the host.
pub(crate) fn unit_environment() -> Vec<OsString> {
    let mut arguments = vec![OsString::from(format!(
        "--property=NetworkNamespacePath=/proc/{}/ns/net",
        process::id()
    ))];
    for (name, value) in env::vars_os() {
        let forwarded = name.to_str().is_some_and(|name| {
            matches!(name, "PATH" | "SSL_CERT_FILE" | "SSL_CERT_DIR") || name.starts_with("CELL_")
        });
        if forwarded {
            let mut argument = OsString::from("--setenv=");
            argument.push(&name);
            argument.push("=");
            argument.push(&value);
            arguments.push(argument);
        }
    }
    arguments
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
    /// Actual runtime process state.
    pub runtime: ProcessState,
    /// Durable boundary before host formatting or VMM creation.
    pub disk_claims: DiskClaimState,
    /// Application observation.
    pub observed: ObservedState,
}

impl Snapshot {
    pub(crate) fn creation_uncertain(&self) -> bool {
        matches!(self.runtime, ProcessState::Starting)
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

/// The runtime's private directory for one attempt.
pub fn runtime_dir(state: &Path, config: &SupervisorConfig) -> PathBuf {
    match &config.runtime {
        RuntimeConfig::Firecracker(_) => firecracker::directory(state, config),
        RuntimeConfig::Docker(_) => docker::channel_directory(state, config.instance),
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
            || config.spec.egress != EgressPolicy::None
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
        supervisor: host::process_identity(process::id())?,
        runtime: ProcessState::NotStarted,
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
        snapshot.runtime = ProcessState::Exited { code: None };
        return host::atomic_json(&status_path, &snapshot);
    }
    if config.mode == RuntimeMode::DiagnosticUnjailed {
        // Secret bytes arrive only through the inherited anonymous socket.
        host::detach_supervisor_session()?;
    }
    let mut launch_environment = if matches!(config.purpose, Purpose::Application)
        && !config.spec.secret_environment.is_empty()
    {
        let read = || -> io::Result<LaunchEnvironment> {
            use std::os::fd::AsFd;
            if config.mode != RuntimeMode::DiagnosticUnjailed {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "private secret handoff requires a direct supervisor",
                ));
            }
            let input = io::stdin().as_fd().try_clone_to_owned()?;
            let mut reader = UnixStream::from(input);
            secrets::receive_launch_environment(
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
                snapshot.runtime = ProcessState::Exited { code: None };
                return host::atomic_json(&status_path, &snapshot);
            }
        }
    } else {
        None
    };
    let proxied = gateway::proxied(config.spec.runtime, config.spec.egress);
    if proxied != Proxied::Nothing {
        let environment =
            launch_environment.get_or_insert_with(|| LaunchEnvironment::new(&config.spec.env));
        let address = gateway::proxy_address(config.spec.runtime);
        if proxied == Proxied::Brokers {
            environment.configure_broker(address);
        } else {
            environment.configure_proxy(address, config.spec.private_network.as_ref());
        }
        environment.validate_launch(
            &config.spec.argv,
            &config.spec.process,
            &config.startup_workspaces,
        )?;
    }
    let owned_disks = match &config.runtime {
        RuntimeConfig::Firecracker(_) => Some(
            std::iter::once(Disk::Instance(config.instance))
                .chain(
                    config
                        .spec
                        .mounts
                        .iter()
                        .map(|mount| Disk::Volume(mount.volume)),
                )
                .collect(),
        ),
        // A container has no host disk files, and its instance has one container.
        RuntimeConfig::Docker(_) => None,
    };
    let mut disk = match owned_disks
        .map(|disks| DiskClaims::acquire(state, disks, attempt))
        .transpose()
    {
        Ok(disk) => disk,
        Err(error) => {
            snapshot.observed = ObservedState::Failed {
                code: None,
                stage: StartupStage::Preparation,
                reason: error.to_string(),
            };
            snapshot.runtime = ProcessState::Exited { code: None };
            return host::atomic_json(&status_path, &snapshot);
        }
    };
    let host_ports = if config.publisher.is_none() {
        config.spec.published_ports.as_slice()
    } else {
        &[]
    };
    if disk.is_some() {
        snapshot.disk_claims = DiskClaimState::Claimed;
    }
    host::atomic_json(&status_path, &snapshot)?;
    let mut publications = match Publications::bind(host_ports) {
        Ok(publications) => publications,
        Err(error) => {
            snapshot.observed = ObservedState::Failed {
                code: None,
                stage: StartupStage::Preparation,
                reason: error.to_string(),
            };
            snapshot.runtime = ProcessState::Exited { code: None };
            return host::atomic_json(&status_path, &snapshot);
        }
    };
    fault::checkpoint(state, "supervisor_preparation", attempt)?;
    startup::record(&directory, attempt, startup::Boundary::Preparation)?;
    let prepared = match &config.runtime {
        RuntimeConfig::Firecracker(_) => match &mut disk {
            Some(disk) => firecracker::prepare(state, &config, disk),
            None => Err(io::Error::other("firecracker attempts claim their disks")),
        },
        RuntimeConfig::Docker(settings) => image::container_image(state, &config.spec.image)
            .and_then(|image| docker::prepare(state, &config, settings, &image)),
    };
    if let Err(error) = prepared {
        drop(publications);
        snapshot.observed = if disk.as_ref().is_some_and(DiskClaims::creation_uncertain) {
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
        if !disk.as_ref().is_some_and(DiskClaims::creation_uncertain) {
            snapshot.runtime = ProcessState::Exited { code: None };
        }
        return host::atomic_json(&status_path, &snapshot);
    }
    if directory.join("stop.json").exists() {
        snapshot.observed = ObservedState::Stopped { outcome: None };
        snapshot.runtime = ProcessState::Exited { code: None };
        drop(publications);
        return host::atomic_json(&status_path, &snapshot);
    }
    snapshot.observed = ObservedState::Pending {
        stage: StartupStage::Boot,
        reason: None,
    };
    startup::record(&directory, attempt, startup::Boundary::FilesReady)?;
    host::atomic_json(&status_path, &snapshot)?;
    let root = runtime_dir(state, &config);
    let public_egress = config.spec.egress.public();
    let container = matches!(config.runtime, RuntimeConfig::Docker(_));
    let mut network =
        if public_egress || config.private_context.is_some() || config.restricted_context.is_some()
        {
            let tap_uid = if config.mode == RuntimeMode::Jailed {
                65534
            } else {
                rustix::process::geteuid().as_raw()
            };
            let setup = NetworkLease::start(
                &directory,
                attempt,
                tap_uid,
                NetworkPlan {
                    options: config.network.clone(),
                    public: public_egress,
                    private: config.private_context.clone(),
                    restricted: config.restricted_context.clone(),
                    proxy_socket: container
                        .then(|| Channel::of(state, &config).listener(boot::EGRESS_PORT)),
                },
            );
            match setup {
                Ok(network) => Some(network),
                Err(error) => {
                    drop(publications);
                    snapshot.observed = ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Preparation,
                        reason: error.to_string(),
                    };
                    snapshot.runtime = ProcessState::Exited { code: None };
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
        snapshot.runtime = ProcessState::Exited { code: None };
        return host::atomic_json(&status_path, &snapshot);
    }
    // No external runtime side effect precedes this durable transition. Readers
    // may collect NotStarted resources after their supervisor dies.
    snapshot.runtime = ProcessState::Starting;
    host::atomic_json(&status_path, &snapshot)?;
    fault::checkpoint(state, "supervisor_vmm_starting", attempt)?;
    let started = match &config.runtime {
        RuntimeConfig::Firecracker(firecracker) => match &mut disk {
            Some(disk) => disk
                .spawn(
                    firecracker::command(state, &config, firecracker, &root)
                        .stdin(Stdio::null())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped()),
                )
                .map(Process::Child),
            None => Err(io::Error::other("firecracker attempts claim their disks")),
        },
        RuntimeConfig::Docker(settings) => docker::start(&config, settings).map(Process::Container),
    };
    let mut process = match started {
        Ok(process) => process,
        Err(error) => {
            snapshot.observed = if disk.as_ref().is_some_and(DiskClaims::creation_uncertain) {
                ObservedState::Unknown {
                    reason: format!("runtime launch or termination is uncertain: {error}"),
                }
            } else {
                ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("runtime launch: {error}"),
                }
            };
            if !disk.as_ref().is_some_and(DiskClaims::creation_uncertain) {
                snapshot.runtime = ProcessState::Exited { code: None };
            }
            drop(publications);
            return host::atomic_json(&status_path, &snapshot);
        }
    };
    let serial = match &mut process {
        Process::Child(child) => {
            let stdout = child
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("missing VMM stdout"))?;
            let stderr = child
                .stderr
                .take()
                .ok_or_else(|| io::Error::other("missing VMM stderr"))?;
            Some(capture(stdout, stderr, directory.join("serial-log.json")))
        }
        Process::Container(_) => None,
    };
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
            .start(Channel::of(state, &config), attempt)
            .and_then(|()| {
                if let Purpose::Files { expires_ms, .. } = &config.purpose {
                    return supervise_files(
                        &mut process,
                        &config,
                        &directory,
                        &mut snapshot,
                        *expires_ms,
                    );
                }
                supervise(
                    &mut process,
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
    if process.try_wait()?.is_none() {
        process.kill()?;
    }
    let exit = process.wait()?;
    let disk_result = (|| {
        match &config.runtime {
            RuntimeConfig::Firecracker(_) => firecracker::flush(state, &config)?,
            RuntimeConfig::Docker(_) => {}
        }
        disk.as_mut().map_or(Ok(()), DiskClaims::release)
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
    snapshot.runtime = ProcessState::Exited {
        code: exit.exit_code(),
    };
    if let Err(error) = &result {
        snapshot.observed = ObservedState::Unknown {
            reason: format!("supervisor failed: {error}"),
        };
    }
    if let Some(serial) = serial {
        serial
            .join()
            .map_err(|_| io::Error::other("serial capture thread failed"))??;
    }
    host::atomic_json(&status_path, &snapshot)?;
    // Keep the lock until child termination and final publication are confirmed.
    drop(lock);
    result.and(network_result)
}

fn publish_observation(
    path: &Path,
    snapshot: &Snapshot,
    publications: &mut Publications,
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
