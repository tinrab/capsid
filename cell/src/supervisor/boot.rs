use std::{
    error::Error as StdError,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    os::{
        fd::AsFd,
        unix::{fs::PermissionsExt as _, net::UnixStream},
    },
    path::{Path, PathBuf},
    process::{self, Stdio},
    thread::JoinHandle,
};

use cell_model::{AttemptId, DiskStagingId, EgressPolicy, ObservedState, RuntimeMode, StartupStage};
use cell_protocol::ErrorReport;
use rustix::fs::MetadataExt as _;
use serde::{Deserialize, Serialize};

use super::{
    DiskClaimState, ProcessState, Snapshot, SupervisorConfig,
    monitor::{self, Monitor},
    startup,
};
use crate::{
    checkpoint,
    disk::{Disk, DiskClaims},
    egress::gateway::{self, Proxied},
    error::{Error, Result},
    fault,
    host::{
        self, AttemptDir, StateLayout,
        internal::{Invocation, Task},
    },
    image::{self, PreparedImage},
    logs::LogStream,
    netns::{NetworkLease, NetworkPlan, Uplink},
    publication::TcpPorts,
    reason,
    runtime::{
        self, BootFiles, Channel, Process, Purpose, RuntimeConfig, docker::Engine, firecracker,
    },
    secrets::{self, LaunchEnvironment},
    template::files,
    versions, volume,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NetworkCleanupFailure {
    version: u32,
    attempt: AttemptId,
    error: String,
}

pub fn supervise_attempt(state: &Path, attempt: AttemptId) -> Result<()> {
    let directory = state.attempt(attempt);
    let lock = lock(&directory)?;
    let config: SupervisorConfig = host::read_json(&directory.supervisor())?;
    validate(&config, attempt)?;
    if directory.status().exists() {
        return Err(Error::internal(
            "a boot attempt cannot be launched a second time",
        ));
    }

    let status = Status::create(&directory, attempt)?;
    let result = Attempt {
        state,
        directory: &directory,
        config: &config,
        status,
    }
    .run();
    // Keep the lock until child termination and final publication are confirmed.
    drop(lock);
    result
}

fn lock(directory: &AttemptDir) -> Result<File> {
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.lock())?;
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Error::busy("another supervisor owns this attempt"),
        TryLockError::Error(error) => error.into(),
    })?;
    Ok(lock)
}

fn validate(config: &SupervisorConfig, attempt: AttemptId) -> Result<()> {
    if config.attempt != attempt {
        return Err(Error::internal(
            "supervisor config has the wrong attempt identity",
        ));
    }

    let restricted = config.spec.egress.policy().is_some();
    let context_matches = config.restricted_context.as_ref().is_some_and(|context| {
        context.handle.scope.instance == config.instance
            && context.handle.scope.attempt == attempt
            && context.api_socket.is_absolute()
    });
    if (restricted && !context_matches) || (!restricted && config.restricted_context.is_some()) {
        return Err(Error::internal(
            "restricted supervisor context does not match execution",
        ));
    }

    if matches!(config.purpose, Purpose::Files { .. })
        && (!config.spec.published_ports.is_empty()
            || config.spec.egress != EgressPolicy::None
            || config.spec.private_network.is_some()
            || config.private_context.is_some())
    {
        return Err(Error::internal(
            "file management boots cannot publish ports or enable egress",
        ));
    }

    validate_private_attachment(config)
}

fn validate_private_attachment(config: &SupervisorConfig) -> Result<()> {
    match (&config.spec.private_network, &config.private_context) {
        (None, None) => Ok(()),
        (Some(attachment), Some(context))
            if context.instance == config.instance
                && context.attempt == config.attempt
                && &context.attachment == attachment =>
        {
            Ok(context.network.validate_attachment(attachment)?)
        }
        _ => Err(Error::internal(
            "private attachment does not match trusted launch context",
        )),
    }
}

fn boot_files(state: &Path, config: &SupervisorConfig) -> Result<BootFiles> {
    let image = PreparedImage::open(state, &config.spec.image)?;
    // A file-management boot runs its own kernel and runtime instead of the image's.
    let (kernel, runtime) = match &config.purpose {
        Purpose::Files {
            runtime: Some(management),
            ..
        } => {
            management.kernel.verify()?;
            management.runtime.verify()?;
            (management.kernel.clone(), management.runtime.clone())
        }
        _ => (image.kernel, image.runtime),
    };
    Ok(BootFiles {
        kernel,
        runtime,
        application: image.application,
        volumes: volume_backings(state, config),
    })
}

fn volume_backings(state: &Path, config: &SupervisorConfig) -> Vec<PathBuf> {
    config
        .spec
        .mounts
        .iter()
        .map(|mount| volume::directory(state, mount.volume).join("data.ext4"))
        .collect()
}

fn instance_directory(state: &Path, config: &SupervisorConfig) -> PathBuf {
    state.join("instances").join(config.instance.to_string())
}

fn format_private_disk(
    state: &Path,
    config: &SupervisorConfig,
    claims: &mut DiskClaims,
    private: &Path,
    disk: &Path,
) -> Result<()> {
    let size = u64::from(config.spec.resources.writable_mib) * 1024 * 1024;
    let staging_id = DiskStagingId::new();
    let staging = private.join(format!("private-{staging_id}.ext4.tmp"));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&staging)?;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, size)?;
    file.sync_all()?;
    let owner = host::process_identity(process::id())?;
    // Preserve the exact executable inode even during a developer rebuild.
    let mut command = Invocation::new(
        state,
        Task::FormatPrivateDisk {
            instance: config.instance,
            attempt: config.attempt,
            staging: staging_id,
            owner,
        },
    )
    .command("/proc/self/exe");
    claims.format(state, &mut command)?;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, size)?;
    if file.metadata()?.blocks().saturating_mul(512) < size {
        return Err(Error::internal(
            "private backing did not retain its full physical allocation",
        ));
    }

    if config.mode == RuntimeMode::Jailed {
        host::chown_nobody(&staging)?;
    }

    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))?;
    File::open(&staging)?.sync_all()?;
    host::rename_durable(&staging, disk)?;
    Ok(())
}

pub(crate) struct Status {
    path: PathBuf,
    pub(crate) snapshot: Snapshot,
}

impl Status {
    fn create(directory: &AttemptDir, attempt: AttemptId) -> Result<Self> {
        let status = Self {
            path: directory.status(),
            snapshot: Snapshot {
                schema_version: versions::STATE_RECORD,
                attempt,
                host_boot_id: host::boot_id()?,
                supervisor: host::process_identity(process::id())?,
                runtime: ProcessState::NotStarted,
                disk_claims: DiskClaimState::Unclaimed,
                observed: ObservedState::Pending {
                    stage: StartupStage::Preparation,
                    reason: None,
                },
            },
        };
        status.write()?;
        Ok(status)
    }

    pub(crate) fn write(&self) -> Result<()> {
        Ok(host::atomic_json(&self.path, &self.snapshot)?)
    }

    pub(crate) fn publish(&self, publications: &mut TcpPorts) -> Result<()> {
        if matches!(
            self.snapshot.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            publications.close();
        }
        self.write()
    }

    pub(crate) fn observe(&mut self, observed: ObservedState) {
        self.snapshot.observed = observed;
    }

    fn finish(&mut self, observed: ObservedState) -> Result<()> {
        self.snapshot.observed = observed;
        self.snapshot.runtime = ProcessState::Exited { code: None };
        self.write()
    }

    fn fail(&mut self, stage: StartupStage, error: &(impl StdError + ?Sized)) -> Result<()> {
        self.finish(ObservedState::Failed {
            code: None,
            stage,
            reason: error.report().to_string(),
        })
    }

    fn stopped(&mut self) -> Result<()> {
        self.finish(ObservedState::Stopped { outcome: None })
    }

    // When a disk writer may still be running, the runtime is not recorded
    // as exited so recovery keeps waiting for it.
    fn uncertain(&mut self, reason: String) -> Result<()> {
        self.snapshot.observed = ObservedState::Unknown { reason };
        self.write()
    }
}

pub(crate) struct Attempt<'a> {
    pub(crate) state: &'a Path,
    pub(crate) directory: &'a AttemptDir,
    pub(crate) config: &'a SupervisorConfig,
    pub(crate) status: Status,
}

struct Launched {
    process: Process,
    disk: Option<DiskClaims>,
    network: Option<NetworkLease>,
    publications: TcpPorts,
    serial: Option<JoinHandle<io::Result<()>>>,
}

impl Attempt<'_> {
    pub(crate) fn id(&self) -> AttemptId {
        self.config.attempt
    }

    pub(crate) fn stop_requested(&self) -> bool {
        self.directory.stop().exists()
    }

    fn run(mut self) -> Result<()> {
        if self.stop_requested() {
            return self.status.stopped();
        }

        if self.config.mode == RuntimeMode::DiagnosticUnjailed {
            // Secret bytes arrive only through the inherited anonymous socket.
            host::detach_supervisor_session()?;
        }

        let environment = match secret_environment(self.config) {
            Ok(environment) => environment,
            Err(error) => return self.status.fail(StartupStage::Application, &error),
        };
        let environment = proxy_environment(self.config, environment)?;
        let mut disk = match claim_disks(self.state, self.config) {
            Ok(disk) => disk,
            Err(error) => return self.status.fail(StartupStage::Preparation, &error),
        };
        if disk.is_some() {
            self.status.snapshot.disk_claims = DiskClaimState::Claimed;
        }

        self.status.write()?;
        let publications = match TcpPorts::bind(self.config.host_ports()) {
            Ok(publications) => publications,
            Err(error) => return self.status.fail(StartupStage::Preparation, &error),
        };
        fault::point(self.state, "supervisor_preparation", self.id())?;
        startup::record(self.directory, self.id(), startup::Boundary::Preparation)?;
        if let Err(error) = self.prepare(disk.as_mut()) {
            drop(publications);
            return self.preparation_failed(disk.as_ref(), &error);
        }

        if self.stop_requested() {
            drop(publications);
            return self.status.stopped();
        }

        self.status.observe(ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        });
        startup::record(self.directory, self.id(), startup::Boundary::FilesReady)?;
        self.status.write()?;
        let root = runtime::directory(self.state, &self.config.launch());
        let mut network = match self.start_network() {
            Ok(network) => network,
            Err(error) => {
                drop(publications);
                return self.status.fail(StartupStage::Preparation, &error);
            }
        };
        if self.stop_requested() {
            drop(publications);
            if let Some(network) = &mut network {
                network.close()?;
            }
            return self.status.stopped();
        }

        // No external runtime side effect precedes this durable transition. Readers
        // may collect NotStarted resources after their supervisor dies.
        self.status.snapshot.runtime = ProcessState::Starting;
        self.status.write()?;
        fault::point(self.state, "supervisor_vmm_starting", self.id())?;
        let mut process = match self.start_runtime(&root, disk.as_mut()) {
            Ok(process) => process,
            Err(error) => {
                drop(publications);
                return self.launch_failed(disk.as_ref(), &error);
            }
        };
        let serial = capture_serial(&mut process, self.directory)?;
        if let Some(network) = &mut network {
            network.vmm_started();
        }

        let mut launched = Launched {
            process,
            disk,
            network,
            publications,
            serial,
        };
        let result = self.monitor(&root, &mut launched, environment);
        self.shut_down(launched, result)
    }

    fn prepare(&self, disk: Option<&mut DiskClaims>) -> Result<()> {
        match &self.config.runtime {
            RuntimeConfig::Firecracker(_) => match disk {
                Some(disk) => self.prepare_vm(disk),
                None => Err(Error::internal("firecracker attempts claim their disks")),
            },
            RuntimeConfig::Docker(settings) => {
                let image = image::container_image(self.state, &self.config.spec.image)?;
                Engine::connect(&settings.socket)?.prepare(
                    self.state,
                    &self.config.launch(),
                    settings,
                    &image,
                )
            }
        }
    }

    fn prepare_vm(&self, claims: &mut DiskClaims) -> Result<()> {
        let launch = self.config.launch();
        let files = boot_files(self.state, self.config)?;
        let root = firecracker::stage(self.state, &launch, &files)?;
        let private = instance_directory(self.state, self.config);
        host::private_directory(&private)?;
        if self.config.restore.is_some() {
            checkpoint::restore::prepare(self.state, self.config, &root)?;
        }

        let disk = private.join("private.ext4");
        self.ensure_private_disk(claims, &private, &disk)?;
        firecracker::configure(&launch, &files, &root, &disk)
    }

    fn ensure_private_disk(
        &self,
        claims: &mut DiskClaims,
        private: &Path,
        disk: &Path,
    ) -> Result<()> {
        if disk.try_exists()? {
            return Ok(());
        }

        let config = self.config;
        if config.require_existing_disk || matches!(config.purpose, Purpose::Files { .. }) {
            return Err(Error::not_found(
                "retained instance writable disk is missing; refusing to create an empty replacement",
            ));
        }

        if let Some(template) = config.template {
            files::instantiate(self.state, template, &config.spec, disk)?;
            if config.mode == RuntimeMode::Jailed {
                host::chown_nobody(disk)?;
                File::open(disk)?.sync_all()?;
            }
            if disk.exists() {
                return Ok(());
            }
        }

        format_private_disk(self.state, config, claims, private, disk)
    }

    fn preparation_failed(&mut self, disk: Option<&DiskClaims>, error: &Error) -> Result<()> {
        if disk.is_some_and(DiskClaims::creation_uncertain) {
            return self.status.uncertain(format!(
                "private disk writer termination is uncertain: {}",
                error.report()
            ));
        }

        if self.directory.stop().try_exists()? {
            return self.status.stopped();
        }

        self.status.fail(StartupStage::Preparation, error)
    }

    fn start_network(&self) -> Result<Option<NetworkLease>> {
        let config = self.config;
        let public_egress = config.spec.egress.public();
        if !public_egress && config.private_context.is_none() && config.restricted_context.is_none()
        {
            return Ok(None);
        }

        let tap_uid = if config.mode == RuntimeMode::Jailed {
            host::NOBODY
        } else {
            rustix::process::geteuid().as_raw()
        };
        let container = matches!(config.runtime, RuntimeConfig::Docker(_));
        let plan = NetworkPlan {
            options: config.network.clone(),
            uplink: Uplink::create(public_egress, config.restricted_context.clone()),
            private: config.private_context.clone(),
            proxy_socket: container.then(|| {
                Channel::of(self.state, &config.launch()).listener(cell_protocol::ports::EGRESS)
            }),
        };
        NetworkLease::start(self.state, self.id(), tap_uid, plan).map(Some)
    }

    fn start_runtime(&self, root: &Path, disk: Option<&mut DiskClaims>) -> Result<Process> {
        match &self.config.runtime {
            RuntimeConfig::Firecracker(settings) => {
                let Some(disk) = disk else {
                    return Err(Error::internal("firecracker attempts claim their disks"));
                };
                let child = disk.spawn(
                    firecracker::command(self.state, &self.config.launch(), settings, root)
                        .stdin(Stdio::null())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped()),
                )?;
                Ok(Process::Child(child))
            }
            RuntimeConfig::Docker(settings) => Ok(Process::Container(
                Engine::connect(&settings.socket)?.start(self.config.instance)?,
            )),
        }
    }

    fn launch_failed(&mut self, disk: Option<&DiskClaims>, error: &Error) -> Result<()> {
        if disk.is_some_and(DiskClaims::creation_uncertain) {
            return self.status.uncertain(format!(
                "runtime launch or termination is uncertain: {}",
                error.report()
            ));
        }

        self.status.finish(ObservedState::Failed {
            code: None,
            stage: StartupStage::Boot,
            reason: format!("runtime launch: {}", error.report()),
        })
    }

    fn monitor(
        &mut self,
        root: &Path,
        launched: &mut Launched,
        environment: Option<LaunchEnvironment>,
    ) -> Result<()> {
        if self.config.restore.is_some() {
            checkpoint::restore::load(self.config, root)?;
        }

        launched
            .publications
            .start(Channel::of(self.state, &self.config.launch()), self.id())?;
        if let Purpose::Files { expires_ms, .. } = self.config.purpose {
            return monitor::supervise_files(self, &mut launched.process, expires_ms);
        }

        Monitor::create(
            self,
            root,
            &mut launched.process,
            &mut launched.publications,
            launched.network.as_mut(),
            environment,
        )?
        .run()
    }

    fn shut_down(mut self, mut launched: Launched, result: Result<()>) -> Result<()> {
        if launched.process.try_wait()?.is_none() {
            launched.process.kill()?;
        }

        let exit = launched.process.wait()?;
        let disk_result = self.release_disks(launched.disk.as_mut());
        let result = result.and(disk_result);
        let network_result = launched
            .network
            .as_mut()
            .map_or(Ok(()), NetworkLease::close);
        if let Err(error) = &network_result {
            host::atomic_json(
                &self.directory.network_cleanup_failure(),
                &NetworkCleanupFailure {
                    version: versions::STATE_RECORD,
                    attempt: self.id(),
                    error: reason::of(error),
                },
            )?;
        }

        drop(launched.publications);
        self.status.snapshot.runtime = ProcessState::Exited {
            code: exit.exit_code(),
        };
        if let Err(error) = &result {
            self.status.observe(ObservedState::Unknown {
                reason: format!("supervisor failed: {}", error.report()),
            });
        }

        if let Some(serial) = launched.serial {
            serial
                .join()
                .map_err(|_| Error::internal("serial capture thread failed"))??;
        }

        self.status.write()?;
        result.and(network_result)
    }

    fn release_disks(&self, disk: Option<&mut DiskClaims>) -> Result<()> {
        if let RuntimeConfig::Firecracker(_) = &self.config.runtime {
            firecracker::flush(
                &instance_directory(self.state, self.config).join("private.ext4"),
                &volume_backings(self.state, self.config),
            )?;
        }
        disk.map_or(Ok(()), DiskClaims::release)
    }
}

fn secret_environment(config: &SupervisorConfig) -> Result<Option<LaunchEnvironment>> {
    if !matches!(config.purpose, Purpose::Application) || config.spec.secret_environment.is_empty()
    {
        return Ok(None);
    }

    if config.mode != RuntimeMode::DiagnosticUnjailed {
        return Err(Error::unsupported(
            "private secret handoff requires a direct supervisor",
        ));
    }

    let input = io::stdin().as_fd().try_clone_to_owned()?;
    let mut reader = UnixStream::from(input);
    secrets::receive_launch_environment(&mut reader, config.instance, config.attempt, &config.spec)
        .map(Some)
}

fn proxy_environment(
    config: &SupervisorConfig,
    mut environment: Option<LaunchEnvironment>,
) -> Result<Option<LaunchEnvironment>> {
    let proxied = gateway::proxied(config.spec.runtime, config.spec.egress);
    if proxied == Proxied::Nothing {
        return Ok(environment);
    }

    let launch =
        environment.get_or_insert_with(|| LaunchEnvironment::new(&config.spec.environment));
    let address = gateway::proxy_address(config.spec.runtime);
    if proxied == Proxied::Brokers {
        launch.configure_broker(address);
    } else {
        launch.configure_proxy(address, config.spec.private_network.as_ref());
    }

    launch.validate_launch(
        &config.spec.argv,
        &config.spec.process,
        &config.startup_workspaces,
    )?;
    Ok(environment)
}

fn claim_disks(state: &Path, config: &SupervisorConfig) -> Result<Option<DiskClaims>> {
    match &config.runtime {
        RuntimeConfig::Firecracker(_) => {
            let disks = std::iter::once(Disk::Instance(config.instance))
                .chain(
                    config
                        .spec
                        .mounts
                        .iter()
                        .map(|mount| Disk::Volume(mount.volume)),
                )
                .collect();
            DiskClaims::acquire(state, disks, config.attempt).map(Some)
        }
        // A container has no host disk files, and its instance has one container.
        RuntimeConfig::Docker(_) => Ok(None),
    }
}

fn capture_serial(
    process: &mut Process,
    directory: &AttemptDir,
) -> Result<Option<JoinHandle<io::Result<()>>>> {
    let Process::Child(child) = process else {
        return Ok(None);
    };
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::internal("missing VMM stdout"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| Error::internal("missing VMM stderr"))?;
    Ok(Some(monitor::capture(
        stdout,
        stderr,
        directory.join(LogStream::Serial.file_name()),
    )))
}
