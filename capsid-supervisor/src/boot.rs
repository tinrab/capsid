use std::{
    error::Error as StdError,
    fs::{self, File},
    io, iter,
    os::{
        fd::AsFd,
        unix::{fs::PermissionsExt as _, net::UnixStream},
    },
    path::{Path, PathBuf},
    process::{self, Stdio},
    thread::JoinHandle,
};

use capsid_artifact::image::{self, PreparedImage};
use capsid_attempt::{DiskClaimState, ProcessState, Snapshot, SupervisorConfig};
use capsid_checkpoint as checkpoint;
use capsid_disk::{self as disk, Disk, DiskClaims};
use capsid_egress::gateway::{self, Proxied};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{
    AttemptDir, FileLock, InstanceDir, StateLayout,
    secret::{self, LaunchEnvironment},
};
use capsid_model::{
    AttemptId, DiskStagingId, EgressPolicy, ObservedState, RuntimeMode, StartupStage,
    logs::LogStream, mib, versions,
};
use capsid_network::{GuestLink, NetworkLease, NetworkPlan, Uplink};
use capsid_protocol::{ErrorReport, network::PROXY_ADDRESS, reason};
use capsid_publication::TcpPorts;
use capsid_runtime::{
    BootFiles, Channel, DiskSource, Process, Purpose, RuntimeConfig,
    docker::Engine,
    firecracker::{self, VmmFiles},
};
use capsid_task::{Invocation, Task};
use capsid_template::files;
use capsid_volume as volume;

use crate::{files as management, monitor::Monitor, snapshot, startup};

// Why an attempt ended before its runtime started. An `Error` is the
// supervisor's own failure; the others are the attempt's outcome.
enum Ending {
    Stopped,
    Failed(StartupStage, Error),
    PreparationFailed(Error),
    LaunchFailed(Error),
    Error(Error),
}

impl From<Error> for Ending {
    fn from(error: Error) -> Self {
        Self::Error(error)
    }
}

pub fn run(state: &Path, attempt: AttemptId) -> Result<()> {
    let directory = state.attempt(attempt);
    let lock = lock(&directory)?;
    let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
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
        engine: None,
        snapshot: None,
        clone: None,
    }
    .run();
    // Keep the lock until child termination and final publication are confirmed.
    drop(lock);
    result
}

fn lock(directory: &AttemptDir) -> Result<FileLock> {
    capsid_host::try_lock_file(&directory.lock())?
        .ok_or_else(|| Error::busy("another supervisor owns this attempt"))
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
            || !config.spec.exposed_ports.is_empty()
            || config.spec.script_host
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
        .map(|mount| volume::data_file(state, mount.volume))
        .collect()
}

fn format_private_disk(
    state: &Path,
    config: &SupervisorConfig,
    claims: &mut DiskClaims,
    private: &InstanceDir,
    backing: &Path,
) -> Result<()> {
    let size = mib(u64::from(config.spec.resources.writable_mib));
    let staging_id = DiskStagingId::new();
    let staging = private.private_staging(staging_id);
    let file = disk::allocate(&staging, size)?;
    let owner = capsid_host::process_identity(process::id())?;
    let mut command = Invocation::new(
        state,
        Task::FormatPrivateDisk {
            instance: config.instance,
            attempt: config.attempt,
            staging: staging_id,
            owner,
        },
    )
    .reexec();
    claims.format(state, &mut command)?;
    disk::reserve(&file, size, "private backing")?;
    if config.mode == RuntimeMode::Jailed {
        capsid_host::chown_nobody(&staging)?;
    }

    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))?;
    File::open(&staging)?.sync_all()?;
    capsid_host::rename_durable(&staging, backing)?;
    Ok(())
}

pub(crate) struct Status {
    path: PathBuf,
    pub snapshot: Snapshot,
}

impl Status {
    fn create(directory: &AttemptDir, attempt: AttemptId) -> Result<Self> {
        let status = Self {
            path: directory.status(),
            snapshot: Snapshot {
                schema_version: versions::STATE_RECORD,
                attempt,
                host_boot_id: capsid_host::boot_id()?,
                supervisor: capsid_host::process_identity(process::id())?,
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
        Ok(capsid_host::atomic_json(&self.path, &self.snapshot)?)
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
            category: None,
            stage,
            reason: reason::of(error),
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
    pub state: &'a Path,
    pub directory: &'a AttemptDir,
    pub config: &'a SupervisorConfig,
    pub status: Status,
    engine: Option<Engine>,
    pub snapshot: Option<snapshot::Plan>,
    clone: Option<snapshot::Restore>,
}

struct Launched {
    process: Process,
    disk: Option<DiskClaims>,
    network: Option<NetworkLease>,
    publications: TcpPorts,
    serial: Option<JoinHandle<capsid_host::Result<()>>>,
}

impl Attempt<'_> {
    pub(crate) fn id(&self) -> AttemptId {
        self.config.attempt
    }

    pub(crate) fn stop_requested(&self) -> Result<bool> {
        Ok(self.directory.stop().try_exists()?)
    }

    fn engine(&self) -> Result<&Engine> {
        self.engine
            .as_ref()
            .ok_or_else(|| Error::internal("docker attempt has no engine"))
    }

    fn run(mut self) -> Result<()> {
        if self.stop_requested()? {
            return self.status.stopped();
        }

        if self.config.mode == RuntimeMode::DiagnosticUnjailed {
            // Secret bytes arrive only through the inherited anonymous socket.
            capsid_host::detach_supervisor_session()?;
        }

        let environment = match secret_environment(self.config) {
            Ok(environment) => environment,
            Err(error) => return self.status.fail(StartupStage::Application, &error),
        };
        let environment = proxy_environment(self.config, environment)?;
        let mut disk = match self.claim_resources() {
            Ok(disk) => disk,
            Err(error) => return self.status.fail(StartupStage::Preparation, &error),
        };

        self.status.write()?;
        let publications = match TcpPorts::bind(self.config.host_ports()) {
            Ok(publications) => publications,
            Err(error) => return self.status.fail(StartupStage::Preparation, &error),
        };
        let root = capsid_runtime::directory(self.state, &self.config.launch());
        let (mut process, mut network) = match self.start(&root, &mut disk) {
            Ok(started) => started,
            Err(ending) => {
                // The ports close before the attempt reports how it ended,
                // so that the next attempt can bind them.
                drop(publications);
                return self.end(disk.as_ref(), ending);
            }
        };
        let serial = capture_serial(&mut process, self.directory)?;
        if let Some(network) = &mut network {
            network.runtime_started();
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

    // Prepares the attempt's files and network, then starts its runtime.
    fn start(
        &mut self,
        root: &Path,
        disk: &mut Option<DiskClaims>,
    ) -> Result<(Process, Option<NetworkLease>), Ending> {
        fault::point(self.state, "supervisor_preparation", self.id())?;
        startup::record(self.directory, self.id(), startup::Boundary::Preparation)?;
        self.prepare(disk.as_mut())
            .map_err(Ending::PreparationFailed)?;
        if self.stop_requested()? {
            return Err(Ending::Stopped);
        }

        self.status.observe(ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        });
        startup::record(self.directory, self.id(), startup::Boundary::FilesReady)?;
        self.status.write()?;
        // Network creation needs a single-threaded supervisor; the engine
        // reconnects when the runtime starts.
        if let Some(engine) = self.engine.take() {
            engine
                .close()
                .map_err(|error| Ending::PreparationFailed(error.into()))?;
        }

        let mut network = self
            .start_network()
            .map_err(|error| Ending::Failed(StartupStage::Preparation, error))?;
        if self.stop_requested()? {
            if let Some(network) = &mut network {
                network.close()?;
            }
            return Err(Ending::Stopped);
        }

        // No external runtime side effect precedes this durable transition. Readers
        // may collect NotStarted resources after their supervisor dies.
        self.status.snapshot.runtime = ProcessState::Starting;
        self.status.write()?;
        fault::point(self.state, "supervisor_runtime_starting", self.id())?;
        let process = self
            .start_runtime(root, disk.as_mut(), network.as_mut())
            .map_err(Ending::LaunchFailed)?;
        Ok((process, network))
    }

    fn end(&mut self, disk: Option<&DiskClaims>, ending: Ending) -> Result<()> {
        match ending {
            Ending::Stopped => self.status.stopped(),
            Ending::Failed(stage, error) => self.status.fail(stage, &error),
            Ending::PreparationFailed(error) => self.preparation_failed(disk, &error),
            Ending::LaunchFailed(error) => self.launch_failed(disk, &error),
            Ending::Error(error) => Err(error),
        }
    }

    fn claim_resources(&mut self) -> Result<Option<DiskClaims>> {
        if let RuntimeConfig::Docker(settings) = &self.config.runtime {
            self.engine = Some(Engine::connect(&settings.socket)?);
        }

        let disk = claim_disks(self.state, self.config)?;
        if disk.is_some() {
            self.status.snapshot.disk_claims = DiskClaimState::Claimed;
        }
        Ok(disk)
    }

    fn prepare(&mut self, disk: Option<&mut DiskClaims>) -> Result<()> {
        match &self.config.runtime {
            RuntimeConfig::Firecracker(_) => match disk {
                Some(disk) => self.prepare_vm(disk),
                None => Err(Error::internal("firecracker attempts claim their disks")),
            },
            RuntimeConfig::Docker(settings) => {
                let image = image::container_image(self.state, &self.config.spec.image)?;
                Ok(self
                    .engine()?
                    .prepare(self.state, &self.config.launch(), settings, &image)?)
            }
        }
    }

    fn prepare_vm(&mut self, claims: &mut DiskClaims) -> Result<()> {
        let (state, config) = (self.state, self.config);
        let launch = config.launch();
        let files = boot_files(state, config)?;
        let root = firecracker::stage(state, &launch, &files)?;
        let private = state.instance(config.instance);
        capsid_host::private_directory(&private)?;
        if config.restore.is_some() {
            checkpoint::restore::prepare(state, config, &root)?;
        }

        let disk = private.private_disk();
        self.snapshot = snapshot::plan(config, &files)?;
        if let Some(plan) = &mut self.snapshot
            && !disk.try_exists()?
        {
            match snapshot::claim(state, config, plan, &root, &disk) {
                Ok(clone) => self.clone = clone,
                Err(error) => {
                    plan.capture = false;
                    startup::snapshot(
                        self.directory,
                        config.attempt,
                        snapshot::Use::RestoreFailed {
                            reason: reason::of(&error),
                        },
                    )?;
                }
            }
        }

        self.ensure_private_disk(claims, &private, &disk)?;
        Ok(firecracker::configure(&launch, &files, &root, &disk)?)
    }

    fn ensure_private_disk(
        &self,
        claims: &mut DiskClaims,
        private: &InstanceDir,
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

        if let Some(template) = config.spec.template.as_ref().map(|disk| disk.id) {
            files::instantiate(self.state, template, &config.spec, disk)?;
            if config.mode == RuntimeMode::Jailed {
                capsid_host::chown_nobody(disk)?;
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

        if self.stop_requested()? {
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

        let link = match (&config.runtime, config.mode) {
            (RuntimeConfig::Docker(_), _) => GuestLink::Veth,
            (RuntimeConfig::Firecracker(_), RuntimeMode::Jailed) => GuestLink::Tap {
                owner: capsid_host::NOBODY,
            },
            (RuntimeConfig::Firecracker(_), _) => GuestLink::Tap {
                owner: rustix::process::geteuid().as_raw(),
            },
        };
        let plan = NetworkPlan {
            options: config.network.clone(),
            uplink: Uplink::new(public_egress, config.restricted_context.clone()),
            private: config.private_context.clone(),
            link,
        };
        NetworkLease::start(self.state, self.id(), plan).map(Some)
    }

    fn start_runtime(
        &self,
        root: &Path,
        disk: Option<&mut DiskClaims>,
        network: Option<&mut NetworkLease>,
    ) -> Result<Process> {
        match &self.config.runtime {
            RuntimeConfig::Firecracker(settings) => {
                let Some(disk) = disk else {
                    return Err(Error::internal("firecracker attempts claim their disks"));
                };
                let launch = self.config.launch();
                let files = VmmFiles {
                    api_socket: true,
                    config_file: launch.disk != DiskSource::Checkpoint && self.clone.is_none(),
                };
                let child = disk.spawn(
                    settings
                        .command(self.state, launch.mode, launch.attempt, root, files)
                        .stdin(Stdio::null())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped()),
                )?;
                Ok(Process::Child(child))
            }
            RuntimeConfig::Docker(settings) => {
                let engine = Engine::connect(&settings.socket)?;
                let instance = self.config.instance;
                let networked = network.is_some();
                if let Some(network) = network {
                    let holder = engine.start_holder(instance)?;
                    network.attach_container(holder, self.config.launch().network)?;
                }

                Ok(Process::Container(engine.start(instance, networked)?))
            }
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
            category: None,
            stage: StartupStage::Boot,
            reason: reason::truncate(&format!("runtime launch: {}", error.report())),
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

        if let Some(clone) = &self.clone {
            let key = self.snapshot.as_ref().map(|plan| plan.key().clone());
            if let Err(error) = snapshot::resume(self.config, root, clone) {
                // A snapshot that does not restore is not offered to the next attempt.
                if let Some(plan) = &self.snapshot {
                    snapshot::discard_plan(self.state, plan)?;
                }

                let reason = reason::truncate(&format!("snapshot restore: {}", error.report()));
                startup::snapshot(
                    self.directory,
                    self.id(),
                    snapshot::Use::RestoreFailed {
                        reason: reason.clone(),
                    },
                )?;
                self.status.observe(ObservedState::Failed {
                    category: None,
                    stage: StartupStage::Boot,
                    reason,
                });
                return Ok(());
            }

            if let Some(key) = key {
                startup::snapshot(self.directory, self.id(), snapshot::Use::Restored { key })?;
            }
        }

        launched
            .publications
            .start(Channel::of(self.state, &self.config.launch()), self.id())?;
        if let Purpose::Files { expires_at, .. } = self.config.purpose {
            return management::supervise(self, &mut launched.process, expires_at);
        }

        Monitor::new(
            self,
            root,
            &mut launched.process,
            &mut launched.publications,
            launched.network.as_mut(),
            environment,
        )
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
        drop(launched.publications);
        self.status.snapshot.runtime = ProcessState::Exited {
            code: exit.exit_code(),
        };
        if let Err(error) = &result {
            self.status.observe(ObservedState::Unknown {
                reason: reason::truncate(&format!("supervisor failed: {}", error.report())),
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
                &self.state.instance(self.config.instance).private_disk(),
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
    secret::receive_launch_environment(&mut reader, config.instance, config.attempt, &config.spec)
        .map(Some)
        .map_err(Into::into)
}

fn proxy_environment(
    config: &SupervisorConfig,
    mut environment: Option<LaunchEnvironment>,
) -> Result<Option<LaunchEnvironment>> {
    let proxied = gateway::proxied(config.spec.egress);
    if proxied == Proxied::Nothing {
        return Ok(environment);
    }

    let launch =
        environment.get_or_insert_with(|| LaunchEnvironment::new(&config.spec.environment));
    let address = PROXY_ADDRESS;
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
            let disks = iter::once(Disk::Instance(config.instance))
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
) -> Result<Option<JoinHandle<capsid_host::Result<()>>>> {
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
    Ok(Some(capsid_host::output::capture(
        stdout,
        stderr,
        directory.log(LogStream::Serial),
    )))
}
