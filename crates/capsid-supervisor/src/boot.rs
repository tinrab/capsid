use std::{
    error::Error as StdError,
    fs::{self, File},
    iter,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::{self, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
};

use capsid_attempt::{DiskClaimState, ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_checkpoint::{
    Baseline, Gate, LeaseWatch,
    firecracker::{
        LOAD_TIMEOUT,
        pages::{PageServer, Pieces},
    },
    restore,
};
use capsid_core::{ErrorReport, files, thread::JoinExt as _, units::mib};
use capsid_dataset as dataset;
use capsid_disk::{self as disk, Disk, DiskClaims};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{
    AttemptDir, FileLock, InstanceDir, ProcessOnBoot, StateRoot, output, secret::LaunchEnvironment,
};
use capsid_model::{
    AttemptId, DiskStagingId, EgressPolicy, ObservedState, RuntimeMode, StartupStage,
    logs::LogStream, standby::Standby, time::UnixMillis, versions,
};
use capsid_network::{GuestLink, NetworkLease, NetworkPlan, Uplink};
use capsid_protocol::reason;
use capsid_publication::TcpPorts;
use capsid_runtime::{
    BootFiles, Channel, DiskSource, Launcher, Process, Purpose, RuntimeConfig, Switchboard,
    docker::Engine,
    firecracker::{self, VmmFiles},
    gpu,
    gvisor::Writable,
};
use capsid_task::{Invocation, Task};
use signal_hook::{consts::SIGTERM, flag};

use crate::{
    files as management, gvisor, host,
    monitor::{Monitor, POLL_INTERVAL, Written},
    snapshot::{self, Programs},
    startup,
};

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

pub fn run(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let directory = state.attempt(attempt);
    let lock = lock(&directory)?;
    let configured = Written::of(&directory)?;
    let config = SupervisorConfig::load(state, attempt)?;
    validate(&config)?;
    if directory.status().try_exists()? {
        return Err(Error::internal(
            "a boot attempt cannot be launched a second time",
        ));
    }

    let host_stops = Arc::new(AtomicBool::new(false));
    flag::register(SIGTERM, Arc::clone(&host_stops))?;
    let status = Status::create(&directory, attempt)?;
    let result = Attempt {
        state,
        directory: &directory,
        config: Arc::new(config),
        configured,
        status,
        host_stops,
        engine: None,
        snapshot: None,
        setup: None,
        clone: None,
        served: None,
        baseline: None,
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

pub(crate) fn validate(config: &SupervisorConfig) -> Result<()> {
    let owned = match &config.egress {
        Some(context) => {
            config.spec.egress.is_governed()
                && context.owner.instance == config.instance
                && context.owner.attempt == config.attempt
                && context.api_socket.is_absolute()
        }
        None => !config.spec.egress.is_governed(),
    };
    if !owned {
        return Err(Error::internal(
            "the attempt and the context of its gateway don't match",
        ));
    }

    if matches!(config.purpose, Purpose::Files { .. })
        && (!config.spec.published_ports.is_empty()
            || !config.spec.exposed_ports.is_empty()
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

fn boot_files(state: &StateRoot, config: &SupervisorConfig) -> Result<BootFiles> {
    let vm = config.vm_files()?;
    vm.verify()?;
    Ok(BootFiles {
        vm: vm.clone(),
        volumes: volume_backings(state, config),
        datasets: dataset_disks(state, config),
    })
}

// The disks of the versions the instance reads, in the order of its datasets;
// a new version is written on the private disk and has none.
fn dataset_disks(state: &StateRoot, config: &SupervisorConfig) -> Vec<PathBuf> {
    config
        .spec
        .datasets
        .iter()
        .filter_map(dataset::Key::of)
        .map(|key| state.dataset_disk(key.project, &key.manifest))
        .collect()
}

fn volume_backings(state: &StateRoot, config: &SupervisorConfig) -> Vec<PathBuf> {
    config
        .spec
        .mounts
        .iter()
        .map(|mount| state.volume(mount.volume).data())
        .collect()
}

fn format_private_disk(
    state: &StateRoot,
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

    // Its host ends the attempt, so what stops from now on was interrupted.
    by_host: bool,
}

impl Status {
    fn create(directory: &AttemptDir, attempt: AttemptId) -> Result<Self> {
        let status = Self {
            path: directory.status(),
            snapshot: Snapshot {
                schema_version: versions::STATE_RECORD,
                attempt,
                supervisor: ProcessOnBoot::current()?,
                runtime: ProcessState::NotStarted,
                disk_claims: DiskClaimState::Unclaimed,
                observed: ObservedState::Pending {
                    stage: StartupStage::Preparation,
                    reason: None,
                },
            },
            by_host: false,
        };
        status.write()?;
        Ok(status)
    }

    pub(crate) fn write(&self) -> Result<()> {
        Ok(capsid_host::atomic_json(&self.path, &self.snapshot)?)
    }

    pub(crate) fn publish(&self, publications: &mut TcpPorts) -> Result<()> {
        if self.snapshot.observed.ended() {
            publications.close();
        }
        self.write()
    }

    pub(crate) fn observe(&mut self, observed: ObservedState) {
        self.snapshot.observed = match observed {
            ObservedState::Stopped { outcome }
                if self.by_host
                    && !matches!(self.snapshot.observed, ObservedState::Stopped { .. }) =>
            {
                ObservedState::Interrupted { outcome }
            }
            observed => observed,
        };
    }

    fn finish(&mut self, observed: ObservedState) -> Result<()> {
        self.observe(observed);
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
    pub state: &'a StateRoot,

    pub directory: &'a AttemptDir,

    pub config: Arc<SupervisorConfig>,

    // Which writing of the configuration that is.
    pub configured: Written,

    pub status: Status,

    // Set by SIGTERM, which the service manager sends when the host goes down.
    host_stops: Arc<AtomicBool>,

    engine: Option<Engine>,

    // Of a guest that has booted, and of one whose application is set up.
    pub snapshot: Option<snapshot::Plan>,

    pub setup: Option<snapshot::Plan>,

    pub clone: Option<snapshot::Restore>,

    // The memory of a restore that a page server will give to the VM.
    served: Option<Pieces>,

    // The checkpoint that the attempt was last captured into or restored from.
    pub baseline: Option<Baseline>,
}

struct Launched {
    process: Process,

    switchboard: Option<Switchboard>,

    disk: Option<DiskClaims>,

    network: Option<NetworkLease>,

    publications: TcpPorts,

    serial: Option<JoinHandle<capsid_host::Result<()>>>,

    pages: Option<PageServer>,
}

impl Attempt<'_> {
    pub(crate) fn id(&self) -> AttemptId {
        self.config.attempt
    }

    pub(crate) fn stop_requested(&mut self) -> Result<bool> {
        Ok(self.stop_intent()?.is_some())
    }

    pub(crate) fn stop_intent(&mut self) -> Result<Option<StopIntent>> {
        let path = self.directory.stop();
        let mut intent = capsid_host::read_json_optional::<StopIntent>(&path)?;
        if intent.is_none() && self.host_stops.load(Ordering::Relaxed) {
            let stop = intent.insert(StopIntent {
                requested_at: UnixMillis::now(),
                grace_ms: self.config.spec.process.stop_grace_ms,
                by_host: true,
            });
            capsid_host::atomic_json(&path, stop)?;
        }

        self.status.by_host = intent.as_ref().is_some_and(|intent| intent.by_host);
        Ok(intent)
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

        capsid_host::detach_supervisor_session()?;

        let environment = launch_environment(&self.config)?;
        let mut disk = match self.claim_resources() {
            Ok(disk) => disk,
            Err(error) => return self.status.fail(StartupStage::Preparation, &error),
        };

        self.status.write()?;
        // On the host runtime the application binds its published ports itself.
        let host_ports = match self.config.runtime {
            RuntimeConfig::Host(_) => &[],
            RuntimeConfig::Firecracker(_) | RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_) => {
                self.config.host_ports()
            }
        };
        let publications = match TcpPorts::bind(host_ports) {
            Ok(publications) => publications,
            Err(error) => return self.status.fail(StartupStage::Preparation, &error),
        };
        let root = capsid_runtime::directory(self.state, &self.config.launch());
        let (mut process, mut network, switchboard) = match self.start(&root, &mut disk) {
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
            switchboard,
            disk,
            network,
            publications,
            serial,
            pages: None,
        };
        let result = self.monitor(&root, &mut launched, environment);
        self.shut_down(launched, result)
    }

    // Prepares the attempt's files and network, then starts its runtime.
    fn start(
        &mut self,
        root: &Path,
        disk: &mut Option<DiskClaims>,
    ) -> Result<(Process, Option<NetworkLease>, Option<Switchboard>), Ending> {
        fault::point(self.state, "supervisor_preparation", self.id())?;
        startup::record(self.directory, self.id(), startup::Boundary::Preparation)?;
        self.prepare(disk.as_mut())
            .and_then(|()| self.mark_stored())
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
        let switchboard = Switchboard::start(self.state, &self.config.launch())
            .map_err(|error| Ending::LaunchFailed(error.into()))?;
        let process = self
            .start_runtime(root, disk.as_mut(), network.as_mut())
            .map_err(Ending::LaunchFailed)?;
        Ok((process, network, switchboard))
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

        let disk = claim_disks(self.state, &self.config)?;
        if disk.is_some() {
            self.status.snapshot.disk_claims = DiskClaimState::Claimed;
            // The memory of a restored guest knows the disk as it was.
            if self.config.restore.is_none() {
                for (volume, size_mib) in &self.config.growing {
                    capsid_volume::grow(self.state, *volume, self.config.attempt, *size_mib)?;
                }
            }
        }
        Ok(disk)
    }

    fn prepare(&mut self, disk: Option<&mut DiskClaims>) -> Result<()> {
        let config = Arc::clone(&self.config);
        match &config.runtime {
            RuntimeConfig::Firecracker(_) => match disk {
                Some(disk) => self.prepare_vm(disk),
                None => Err(Error::internal("firecracker attempts claim their disks")),
            },
            RuntimeConfig::Gvisor(settings) => {
                let private = self.state.instance(config.instance);
                files::private_directory(&private)?;
                self.prepare_restore()?;
                // What an instance keeps between its attempts.
                let kept = match Writable::of(self.state, config.instance, config.mode) {
                    Writable::Disk(path) | Writable::Directory(path) => path,
                };
                self.claim_snapshot(&Programs::gvisor(&config, settings), &kept)?;
                if let Some(disk) = disk {
                    self.ensure_private_disk(disk, &private, &private.private_disk())?;
                }

                gvisor::prepare(self.state, &config, &config.launch())
            }
            RuntimeConfig::Docker(settings) => {
                let launch = config.launch();
                Ok(self.engine()?.prepare(self.state, &launch, settings)?)
            }
            RuntimeConfig::Host(_) => host::prepare(self.state, &config, &config.launch()),
        }
    }

    fn mark_stored(&self) -> Result<()> {
        let mark = self.state.stored_instance(self.config.instance);
        if !mark.try_exists()? {
            files::private_directory(&self.state.stored_instances())?;
            File::create(&mark)?.sync_all()?;
            capsid_host::sync_directory(self.state.stored_instances())?;
        }
        Ok(())
    }

    fn prepare_vm(&mut self, claims: &mut DiskClaims) -> Result<()> {
        let (state, config) = (self.state, Arc::clone(&self.config));
        let launch = config.launch();
        let files = boot_files(state, &config)?;
        let root = firecracker::stage(state, &launch, &files)?;
        let private = state.instance(config.instance);
        files::private_directory(&private)?;
        self.prepare_restore()?;
        let disk = private.private_disk();
        self.snapshot = snapshot::plan(&config, &files)?;
        self.claim_snapshot(&Programs::of(&files), &disk)?;
        self.ensure_private_disk(claims, &private, &disk)?;
        Ok(firecracker::configure(&launch, &files, &root, &disk)?)
    }

    // Puts the checkpoint in place that the attempt starts from, if any.
    fn prepare_restore(&mut self) -> Result<()> {
        if self.config.restore.is_some() {
            let prepared = restore::prepare(self.state, &self.config)?;
            self.served = prepared.served;
            self.baseline = prepared.baseline;
        }
        Ok(())
    }

    // Uses a snapshot for a new instance, if this worker has one.
    fn claim_snapshot(&mut self, programs: &Programs<'_>, disk: &Path) -> Result<()> {
        let (state, config) = (self.state, Arc::clone(&self.config));
        let environment = launch_environment(&config)?;
        let environment = environment
            .as_ref()
            .map_or(&config.spec.environment, LaunchEnvironment::expose);
        self.setup = snapshot::plan_setup(&config, programs, environment)?;
        // A guest after its setup saves more than one that has only booted.
        for plan in [&mut self.setup, &mut self.snapshot].into_iter().flatten() {
            if self.clone.is_some() || disk.try_exists()? {
                break;
            }

            match snapshot::claim(state, &config, plan, disk) {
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
        Ok(())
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

        let config = &self.config;
        if config.require_existing_disk || matches!(config.purpose, Purpose::Files { .. }) {
            return Err(Error::not_found(
                "retained instance writable disk is missing; refusing to create an empty replacement",
            ));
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
        let config = &self.config;
        let public_egress = config.spec.egress.public();
        if !public_egress && config.private_context.is_none() && config.egress.is_none() {
            return Ok(None);
        }

        let link = match (&config.runtime, config.mode) {
            // The host runtime shares the host's network.
            (RuntimeConfig::Host(_), _) => return Ok(None),
            (RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_), _) => GuestLink::Veth,
            (RuntimeConfig::Firecracker(_), RuntimeMode::Jailed) => GuestLink::Tap {
                owner: capsid_host::NOBODY,
            },
            // The lease makes the supervisor's user root in the attempt's user
            // namespace, and the confined VMM keeps that user.
            (RuntimeConfig::Firecracker(_), RuntimeMode::Confined) => GuestLink::Tap { owner: 0 },
        };
        let plan = NetworkPlan {
            mode: config.mode,
            options: config.network.clone(),
            mib_per_second: config.network_mib,
            uplink: Uplink::new(public_egress, config.egress.clone()),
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
                    tap: network.is_some(),
                };
                let child = disk.spawn(
                    settings
                        .command(self.state, launch.mode, launch.attempt, root, files)?
                        .stdin(Stdio::null())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped()),
                )?;
                Ok(Process::Child(child))
            }
            RuntimeConfig::Gvisor(_) => {
                let mut command = gvisor::command(self.state, self.id());
                let child = match disk {
                    Some(disk) => disk.spawn(&mut command)?,
                    None => command.spawn()?,
                };
                let launcher = gvisor::start(Launcher::new(child), &self.config.launch(), network)?;
                Ok(Process::Launcher(launcher))
            }
            RuntimeConfig::Docker(settings) => {
                let engine = Engine::connect(&settings.socket)?;
                let instance = self.config.instance;
                let networked = network.is_some();
                if let Some(network) = network {
                    let holder = engine.start_holder(instance)?;
                    network.attach_container(holder, self.config.launch().network)?;
                }

                let container = engine.start(instance, networked)?;
                if let Some(disk) = disk {
                    disk.adopt(container.id())?;
                }
                Ok(Process::Container(container))
            }
            RuntimeConfig::Host(_) => Ok(Process::Child(
                host::command(self.state, self.id()).spawn()?,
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
        let leased = self.config.spec.standby == Standby::Always;
        let gate = Arc::new(Gate::new(
            self.state,
            root,
            capsid_host::process_identity(launched.process.id()).ok(),
            leased.then(|| self.id()),
        ));
        if !self.wait_for_lease(&gate, &mut launched.process)? {
            return Ok(());
        }

        let lease = LeaseWatch::start(&gate)?;
        let result = self.run_guest(launched, environment, &gate);
        let followed = lease.join();
        result.and(followed)
    }

    // Waits until the attempt may run for long enough to start, and answers
    // whether it is to start.
    fn wait_for_lease(&mut self, gate: &Gate, process: &mut Process) -> Result<bool> {
        while !gate.allows(LOAD_TIMEOUT)? {
            if self.stop_requested()? {
                self.status
                    .observe(ObservedState::Stopped { outcome: None });
                return Ok(false);
            }

            // The monitor tells how the runtime ended.
            if process.try_wait()?.is_some() {
                return Ok(true);
            }

            thread::sleep(POLL_INTERVAL);
        }
        Ok(true)
    }

    fn run_guest(
        &mut self,
        launched: &mut Launched,
        environment: Option<LaunchEnvironment>,
        gate: &Gate,
    ) -> Result<()> {
        if let Some(source) = &self.config.restore {
            let served = self.served.take();
            launched.pages = restore::load(self.state, &self.config, source, served, gate)?;
        }

        if let Some(clone) = &mut self.clone {
            let resumed = snapshot::resume(self.state, &self.config, clone, gate);
            clone.release();
            if let Err(error) = resumed {
                // A snapshot that does not restore is not offered to the next attempt.
                let reason = reason::truncate(&format!("snapshot restore: {}", error.report()));
                snapshot::fail(self.state, clone, &reason)?;
                startup::snapshot(
                    self.directory,
                    self.config.attempt,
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

            startup::snapshot(
                self.directory,
                self.config.attempt,
                snapshot::Use::Restored {
                    key: clone.key().clone(),
                },
            )?;
        }

        launched
            .publications
            .start(Channel::of(self.state, &self.config.launch()), self.id())?;
        if let Purpose::Files { expires_at, .. } = self.config.purpose {
            return management::supervise(self, &mut launched.process, expires_at);
        }

        Monitor::new(
            self,
            &mut launched.process,
            &mut launched.publications,
            launched.network.as_mut(),
            environment,
            gate,
        )
        .run()
    }

    fn shut_down(mut self, mut launched: Launched, result: Result<()>) -> Result<()> {
        if launched.process.try_wait()?.is_none() {
            launched.process.kill()?;
        }

        let exit = launched.process.wait()?;
        drop(launched.switchboard);
        // A page server that failed killed the VMM, and says why.
        let pages_result = launched.pages.map_or(Ok(()), PageServer::join);
        let disk_result = self.release_disks(launched.disk.as_mut());
        let result = result.and(pages_result).and(disk_result);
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
            serial.join_named("serial capture thread")??;
        }

        self.status.write()?;
        result.and(network_result)
    }

    fn release_disks(&self, disk: Option<&mut DiskClaims>) -> Result<()> {
        if disk.is_some() && !matches!(self.config.runtime, RuntimeConfig::Docker(_)) {
            firecracker::flush(
                &self.state.instance(self.config.instance).private_disk(),
                &volume_backings(self.state, &self.config),
            )?;
        }
        disk.map_or(Ok(()), DiskClaims::release)
    }
}

// What the host adds to the application's environment.
fn launch_environment(config: &SupervisorConfig) -> Result<Option<LaunchEnvironment>> {
    let Some(gpus) = &config.gpus else {
        return Ok(None);
    };
    let mut launch = LaunchEnvironment::new(&config.spec.environment);
    launch.configure_gpus(&gpus.uuids(), gpu::library_path(config.spec.runtime));
    launch.validate_launch(
        &config.spec.argv,
        &config.spec.process,
        &config.startup_workspaces,
    )?;
    Ok(Some(launch))
}

fn claim_disks(state: &StateRoot, config: &SupervisorConfig) -> Result<Option<DiskClaims>> {
    match (&config.runtime, config.mode) {
        (RuntimeConfig::Firecracker(_), _) | (RuntimeConfig::Gvisor(_), RuntimeMode::Jailed) => {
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
        // Docker would let two containers write to one volume. They may read it
        // together.
        (RuntimeConfig::Docker(_), _) => {
            let mut written = config
                .spec
                .mounts
                .iter()
                .filter(|mount| !mount.read_only)
                .map(|mount| Disk::Volume(mount.volume))
                .peekable();
            if written.peek().is_none() {
                return Ok(None);
            }

            // Recovery finds an attempt's claims by its instance's disk.
            let disks = iter::once(Disk::Instance(config.instance))
                .chain(written)
                .collect();
            DiskClaims::acquire(state, disks, config.attempt).map(Some)
        }
        // The instance has one directory of its own and no volumes.
        (RuntimeConfig::Gvisor(_) | RuntimeConfig::Host(_), _) => Ok(None),
    }
}

fn capture_serial(
    process: &mut Process,
    directory: &AttemptDir,
) -> Result<Option<JoinHandle<capsid_host::Result<()>>>> {
    let Some((stdout, stderr)) = process.take_output() else {
        return match process {
            Process::Container(_) => Ok(None),
            Process::Child(_) | Process::Launcher(_) => {
                Err(Error::internal("missing runtime output"))
            }
        };
    };
    Ok(Some(output::capture(
        stdout,
        stderr,
        directory.log(LogStream::Serial),
    )))
}
