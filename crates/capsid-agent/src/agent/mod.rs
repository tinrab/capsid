mod actions;
mod checkpoint;
mod clock;

use std::{
    collections::BTreeMap,
    mem,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{diagnostic, procfs, sync::lock};
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    AttemptId, ExecOverrides, ExitOutcome, GuestAction, GuestRequest, GuestResult, GuestState,
    Probe, ProcessSettings,
    boot::{BootConfig, Purpose},
    check,
    checkpoint::Status,
    claim,
    identity::Delivery,
    lifecycle::Phase,
    reason, secrets,
    session::Options,
    workspace::RequiredMount,
};
use rustix::{
    io::Errno,
    process::{Pid, Signal, WaitOptions, WaitStatus, kill_process, kill_process_group, wait},
};

use crate::{
    barrier::Barrier,
    checks::Check,
    connections::Connections,
    credentials::{Issued, Renewal, Secrets},
    identity::ApplicationRoot,
    lifecycle::{Init, Progress, Restart, Sidecars},
    process::{
        LaunchContext, LogBuffer, Process, Sink, kill_all, spawn, to_signal, validate_command,
    },
    sessions,
    storage::Storage,
    trust::Trust,
    volumes,
    wakefulness::Wakefulness,
    workspaces,
};

const MAX_REQUEST_ID_BYTES: usize = 128;

const EXIT_RETENTION_TIMEOUT: Duration = Duration::from_secs(30);

// The name the pre-stop hook's output goes by in the log.
const PRE_STOP: &str = "pre-stop";

pub(crate) enum MainProcess {
    Ready,
    // The launch is accepted, and init steps or sidecars hold the
    // application back.
    Starting {
        argv: Vec<String>,
        context: Box<LaunchContext>,
        init: Init,
        sidecars_started: bool,
        phase: Phase,
    },
    Failed(String),
    InitFailed(String),
    Started {
        process: Process,
        context: Box<LaunchContext>,
    },
}

impl MainProcess {
    pub(crate) fn running(&self) -> Option<&Process> {
        match self {
            Self::Started { process, .. } if process.is_running() => Some(process),
            _ => None,
        }
    }
}

#[derive(Clone, PartialEq)]
pub(crate) struct Launch {
    workspaces: Vec<RequiredMount>,

    argv: Vec<String>,

    env: BTreeMap<String, String>,

    settings: ProcessSettings,

    identity: Delivery,

    secrets: secrets::Delivery,
}

// The claim that a pool's member was given to.
pub(crate) struct Claim {
    request_id: String,

    settings: claim::Settings,

    armed: bool,
}

struct RetainedCommand {
    argv: Vec<String>,

    overrides: ExecOverrides,

    options: Options,

    session: sessions::Session,
}

pub(crate) struct ManagementOwner {
    user: String,

    owner: capsid_file::Owner,
}

pub(crate) struct AcceptedLaunch {
    request_id: String,

    launch: Launch,
}

pub(crate) enum BootMode {
    Application { launch: Option<Box<AcceptedLaunch>> },
    Management { owner: Option<ManagementOwner> },
}

impl BootMode {
    pub(crate) fn is_management(&self) -> bool {
        matches!(self, Self::Management { .. })
    }

    fn file_owner(&self) -> Option<&ManagementOwner> {
        match self {
            Self::Management { owner } => owner.as_ref(),
            Self::Application { .. } => None,
        }
    }

    fn launch(&self) -> Option<&AcceptedLaunch> {
        match self {
            Self::Application { launch } => launch.as_deref(),
            Self::Management { .. } => None,
        }
    }
}

// After the application reaches a terminal state, the agent keeps its result
// until the host acknowledges it or the retention window ends.
enum Exit {
    Pending,

    Retained { until: Instant },

    Acknowledged,
}

pub(crate) struct Agent {
    checkpoint: Option<Barrier>,

    checkpoint_receipt: Option<Status>,

    // The application went on after its setup.
    continued: bool,

    workspaces: Option<workspaces::Mounts>,

    readiness: Option<Check>,

    // Starts once the application is first ready.
    liveness: Option<Check>,

    // The agent stopped the application because its liveness check failed.
    unhealthy: bool,

    volumes: Option<volumes::Mounted>,

    mount_failure: Option<Arc<Error>>,

    boot: BootMode,

    // Owns files the host uploads after StageFiles and before launch.
    staging: Option<capsid_file::Owner>,

    root: ApplicationRoot,

    transport: Transport,

    // The storage of the durable sandbox it may be.
    storage: Arc<Storage>,

    wakefulness: Arc<Wakefulness>,

    credentials: Option<Renewal>,

    secrets: Option<Secrets>,

    issued: Option<Issued>,

    claim: Option<Claim>,

    trust: Option<Trust>,

    attempt: AttemptId,

    main: MainProcess,

    sidecars: Sidecars,

    pre_stop: Option<Process>,

    commands: BTreeMap<String, RetainedCommand>,

    session_registry: sessions::Registry,

    // The connections from outside the guest: through a published port, a
    // private service, an edge, a port forward, or an SSH tunnel. Those between
    // the guest's own programs, its health checks included, never count here.
    carried: Connections,

    logs: Arc<Mutex<LogBuffer>>,

    stop_deadline: Option<Instant>,

    exit: Exit,
}

impl Agent {
    pub(crate) fn create(
        boot: &BootConfig,
        root: ApplicationRoot,
        transport: Transport,
        storage: Arc<Storage>,
        wakefulness: Arc<Wakefulness>,
    ) -> Result<Self> {
        Ok(Self {
            checkpoint: None,
            checkpoint_receipt: None,
            continued: false,
            workspaces: if workspaces::available() {
                Some(workspaces::Mounts::prepare()?)
            } else {
                None
            },
            readiness: None,
            liveness: None,
            unhealthy: false,
            volumes: None,
            mount_failure: None,
            boot: match boot.purpose {
                Purpose::Files => BootMode::Management { owner: None },
                Purpose::Application => BootMode::Application { launch: None },
            },
            staging: None,
            root,
            transport,
            storage,
            wakefulness,
            credentials: None,
            secrets: None,
            issued: None,
            claim: None,
            trust: None,
            attempt: boot.attempt,
            main: MainProcess::Ready,
            sidecars: Sidecars::default(),
            pre_stop: None,
            commands: BTreeMap::new(),
            session_registry: sessions::Registry::default(),
            carried: Connections::default(),
            logs: Arc::new(Mutex::new(LogBuffer::default())),
            stop_deadline: None,
            exit: Exit::Pending,
        })
    }

    pub(crate) fn attempt(&self) -> AttemptId {
        self.attempt
    }

    pub(crate) fn session_registry(&self) -> &sessions::Registry {
        &self.session_registry
    }

    pub(crate) fn carried(&self) -> &Connections {
        &self.carried
    }

    // Whether the application stopped itself, as one does that can be saved after
    // its setup, and did not go on yet.
    fn is_set_up(&self) -> bool {
        match &self.main {
            MainProcess::Started { process, context } => {
                context.settings.snapshot
                    && !self.continued
                    && procfs::stat(process.pid.as_raw_pid().unsigned_abs())
                        .is_ok_and(|task| task.stopped())
            }
            _ => false,
        }
    }

    fn continue_application(&mut self) -> Result<GuestResult> {
        if self.is_set_up()
            && let Some(process) = self.main.running()
        {
            kill_process(process.pid, Signal::CONT)?;
            self.continued = true;
        }
        Ok(self.state_result())
    }

    pub(crate) fn is_checkpointing(&self) -> bool {
        self.checkpoint.is_some()
    }

    pub(crate) fn unmount_volumes(&mut self) -> Result<()> {
        match &mut self.volumes {
            Some(volumes) => volumes.unmount(),
            None => Ok(()),
        }
    }

    pub(crate) fn copy_owner(&self) -> Result<Option<capsid_file::Owner>> {
        if self.boot.is_management() && self.stop_deadline.is_none() {
            return Ok(self.boot.file_owner().map(|record| record.owner));
        }

        if self.boot.launch().is_none() && self.stop_deadline.is_none() {
            return Ok(self.staging);
        }

        match &self.main {
            MainProcess::Started { context, .. } if self.forwarding_active() => {
                Ok(Some(capsid_file::Owner::create(
                    context.identity.uid.as_raw(),
                    context.identity.gid.as_raw(),
                )?))
            }
            _ => Ok(None),
        }
    }

    // The directories whose trees may leave as new versions of datasets: the
    // outputs, once the application has exited 0.
    pub(crate) fn finished_outputs(&self) -> Vec<String> {
        match (self.state(), &self.volumes) {
            (GuestState::Exited { outcome }, Some(volumes)) if outcome.succeeded() => {
                volumes.layout.outputs.clone()
            }
            _ => Vec::new(),
        }
    }

    pub(crate) fn forwarding_active(&self) -> bool {
        self.main.running().is_some() && self.stop_deadline.is_none()
    }

    fn readiness_status(&self) -> Option<check::Status> {
        if !matches!(self.main, MainProcess::Started { .. }) {
            return None;
        }

        let mut status = self.readiness.as_ref()?.status(&self.root);
        status.ready &= self.forwarding_active();
        Some(status)
    }

    // Runs the application's checks, and stops an application that failed
    // its liveness check so that its restart policy replaces it.
    fn check_application(&mut self) -> Result<()> {
        let (failure, grace_ms) = {
            let MainProcess::Started { process, context } = &self.main else {
                return Ok(());
            };
            if !process.is_running() || self.stop_deadline.is_some() {
                return Ok(());
            }

            if let Some(readiness) = &mut self.readiness {
                readiness.tick(context);
            }

            if self.liveness.is_none()
                && let Some(probe) = &context.settings.liveness
                && self
                    .readiness
                    .as_ref()
                    .is_none_or(|readiness| readiness.status(&self.root).ready)
            {
                self.liveness = Some(Check::start(probe)?);
            }

            let (Some(liveness), Some(timing)) = (
                &mut self.liveness,
                context.settings.liveness.as_ref().and_then(Probe::timing),
            ) else {
                return Ok(());
            };
            liveness.tick(context);
            let status = liveness.status(&self.root);
            if !status.failed(timing.failure_threshold) {
                return Ok(());
            }

            (status.last_result, context.settings.stop_grace_ms)
        };
        match failure {
            Some(result) => {
                diagnostic::warning!("liveness check failed: {result}; stopping the application");
            }
            None => diagnostic::warning!("liveness check failed; stopping the application"),
        }

        self.unhealthy = true;
        self.stop(grace_ms)?;
        Ok(())
    }

    pub(crate) fn publication_ready(&self) -> bool {
        self.readiness_status().is_none_or(|status| status.ready)
    }

    fn state(&self) -> GuestState {
        if self.boot.file_owner().is_some() {
            return GuestState::FilesReady;
        }
        match &self.main {
            MainProcess::Ready => GuestState::Ready,
            MainProcess::Starting { phase, .. } => GuestState::Starting { phase: *phase },
            MainProcess::Failed(message) => GuestState::LaunchFailed {
                message: reason::truncate(message),
            },
            MainProcess::InitFailed(message) => GuestState::InitFailed {
                message: reason::truncate(message),
            },
            MainProcess::Started { process, .. } => match process.finished() {
                // Sidecars that outlive the application during a stop keep
                // the attempt running until they exit or the grace ends.
                Some(outcome) if !self.sidecars.running() => GuestState::Exited { outcome },
                _ => {
                    let readiness = self.readiness_status();
                    GuestState::Running {
                        pid: process.pid.as_raw_pid().unsigned_abs(),
                        application_ready: readiness.as_ref().is_some_and(|status| status.ready),
                        readiness,
                        sidecars: self
                            .sidecars
                            .statuses(|check| check.status(&self.root).ready),
                        set_up: self.is_set_up(),
                    }
                }
            },
        }
    }

    fn state_result(&self) -> GuestResult {
        GuestResult::State {
            state: self.state(),
        }
    }

    fn is_terminal(&self) -> bool {
        matches!(
            self.state(),
            GuestState::Exited { .. }
                | GuestState::LaunchFailed { .. }
                | GuestState::InitFailed { .. }
        )
    }

    pub(crate) fn handle(&mut self, request: GuestRequest) -> GuestResult {
        self.dispatch(request)
            .unwrap_or_else(|error| GuestResult::Error {
                category: error.category(),
                message: reason::of(&error),
            })
    }

    // Control::respond has already rejected a request in another protocol version.
    fn dispatch(&mut self, request: GuestRequest) -> Result<GuestResult> {
        if request.request_id.is_empty() || request.request_id.len() > MAX_REQUEST_ID_BYTES {
            return Err(Error::invalid(format!(
                "a request ID holds 1 to {MAX_REQUEST_ID_BYTES} bytes"
            )));
        }

        // A checkpoint names its own attempts and runs while the application is quiesced.
        if !matches!(request.action, GuestAction::Checkpoint { .. }) {
            if request.attempt_id != self.attempt {
                return Err(Error::conflict("run attempt does not match"));
            }

            if self.checkpoint.is_some()
                && !matches!(
                    request.action,
                    GuestAction::Status | GuestAction::Hello | GuestAction::Capabilities
                )
            {
                return Err(Error::busy("the sandbox stands still while it is saved"));
            }
        }

        let id = request.request_id;
        match request.action {
            GuestAction::Checkpoint { version, action } => {
                let status = self.checkpoint_action(request.attempt_id, version, action)?;
                Ok(GuestResult::Checkpoint { status })
            }
            GuestAction::WorkspaceMount { binding } => self.mount_workspace(binding),
            GuestAction::WorkspaceMountStatus { grant } => self.workspace_status(grant),
            GuestAction::WorkspaceUnmount { grant, force } => self.unmount_workspace(grant, force),
            GuestAction::Hello | GuestAction::Status => Ok(self.state_result()),
            GuestAction::Capabilities => Ok(GuestResult::Capabilities {
                workspace_mounts: self.workspaces.is_some(),
            }),
            GuestAction::ManageFiles { user } => self.manage_files(user),
            GuestAction::StageFiles { user } => self.stage_files(user),
            GuestAction::MountVolumes { layout } => self.mount_volumes(layout),
            GuestAction::FreezeVolume {
                device,
                thaw_after_ms,
            } => self.freeze_volume(device, thaw_after_ms),
            GuestAction::ThawVolume { device } => self.thaw_volume(device),
            GuestAction::Launch {
                workspaces,
                argv,
                env,
                settings,
                identity,
                secrets,
            } => self.launch(
                id,
                Launch {
                    workspaces,
                    argv,
                    env,
                    settings: *settings,
                    identity,
                    secrets,
                },
            ),
            GuestAction::Trust { certificate } => self.trust(&certificate),
            GuestAction::Arm { settings } => self.arm(id, *settings),
            GuestAction::Exec {
                argv,
                overrides,
                options,
                initial_size,
            } => self.exec(id, argv, overrides, options, initial_size),
            GuestAction::ExecRead { exec_id, offset } => self.exec_read(&exec_id, offset),
            GuestAction::ExecSignal { exec_id, signal } => {
                self.command(&exec_id)?.signal(to_signal(signal)?);
                Ok(GuestResult::Accepted)
            }
            GuestAction::Activity => Ok(self.activity()),
            GuestAction::VolumeUse => self.volume_use(),
            GuestAction::Logs { offset } => lock(&self.logs).read(offset),
            GuestAction::Stop { grace_ms } => self.stop(grace_ms),
            GuestAction::Stopping {
                reason,
                deadline_at,
            } => {
                self.wakefulness.record_stopping(reason, deadline_at);
                Ok(self.state_result())
            }
            GuestAction::AckExit => self.acknowledge_exit(),
            GuestAction::Continue => self.continue_application(),
            GuestAction::DropCache => {
                checkpoint::return_cache()?;
                Ok(self.state_result())
            }
            GuestAction::StepClock { offset_ms } => {
                clock::step(offset_ms)?;
                Ok(self.state_result())
            }
            GuestAction::FaultDisk { fault } => {
                volumes::faults::apply(self.volumes.as_mut(), fault)?;
                Ok(self.state_result())
            }
        }
    }

    pub(crate) fn tick(&mut self) -> Result<bool> {
        if self.checkpoint.is_some() {
            return Ok(false);
        }

        let now = Instant::now();
        self.reap()?;
        self.tick_sidecars(now);
        self.advance_startup(now);
        self.advance_stop()?;
        self.check_application()?;
        if let Some(mounts) = &mut self.workspaces {
            mounts.tick()?;
        }

        for record in self.commands.values_mut() {
            record.session.tick();
        }

        if self.stop_deadline.is_some_and(|deadline| now >= deadline) {
            kill_all();
        }

        if matches!(self.exit, Exit::Pending) && self.is_terminal() {
            self.exit = Exit::Retained {
                until: now + EXIT_RETENTION_TIMEOUT,
            };
        }
        Ok(match self.exit {
            Exit::Pending => false,
            Exit::Retained { until } => now >= until,
            Exit::Acknowledged => true,
        })
    }

    // Whether the application runs and nothing else goes on, so nothing is lost
    // if the next tick comes later.
    pub(crate) fn at_rest(&self) -> bool {
        self.main.running().is_some()
            && self.stop_deadline.is_none()
            && self.checkpoint.is_none()
            && !self.commands.values().any(|record| record.session.active())
    }

    fn reap(&mut self) -> Result<()> {
        loop {
            match wait(WaitOptions::NOHANG) {
                Ok(Some((pid, status))) => {
                    if let Some(outcome) = outcome(status) {
                        self.record_exit(pid, outcome);
                    }
                }
                Ok(None) | Err(Errno::CHILD) => return Ok(()),
                Err(Errno::INTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn record_exit(&mut self, pid: Pid, outcome: ExitOutcome) {
        if self
            .workspaces
            .as_mut()
            .is_some_and(|mounts| mounts.exited(pid, outcome))
        {
            return;
        }

        for check in [&mut self.readiness, &mut self.liveness]
            .into_iter()
            .flatten()
        {
            if check.exited(pid, outcome) {
                return;
            }
        }

        if self.sidecars.exited(pid, outcome) {
            return;
        }

        if let Some(hook) = &mut self.pre_stop
            && hook.pid == pid
        {
            hook.outcome = Some(outcome);
            return;
        }

        let unhealthy = self.unhealthy;
        match &mut self.main {
            MainProcess::Starting { init, .. } => {
                if init.exited(pid, outcome) {
                    return;
                }
            }
            MainProcess::Started { process, .. } if process.pid == pid => {
                process.outcome = Some(if unhealthy {
                    ExitOutcome::Unhealthy
                } else {
                    outcome
                });
                // In a stop, sidecars get the rest of the grace to finish,
                // as a log shipper needs to send the application's last
                // lines; otherwise the attempt is over.
                if self.stop_deadline.is_some() && self.sidecars.running() {
                    self.sidecars.stop(Signal::TERM);
                } else {
                    self.sidecars.stop(Signal::KILL);
                    kill_all();
                }
                return;
            }
            _ => {}
        }

        for record in self.commands.values() {
            let session = &record.session;
            if session.pid == pid && session.exited(outcome) {
                return;
            }
        }
        // Reap orphaned application descendants even when no exec tracks them.
    }

    fn exec_context(&self, argv: &[String], overrides: &ExecOverrides) -> Result<LaunchContext> {
        let MainProcess::Started { context, .. } = &self.main else {
            return Err(Error::conflict("exec requires a running application"));
        };
        if !self.forwarding_active() {
            return Err(Error::conflict("exec requires a running application"));
        }

        derive(&self.root, context, argv, overrides)
    }

    // Runs the sidecars' readiness checks and starts the ones whose backoff
    // is over, and notes in the log each one that exited and when it starts
    // again.
    fn tick_sidecars(&mut self, now: Instant) {
        let root = &self.root;
        let logs = &self.logs;
        let restarts = self.sidecars.tick(
            now,
            |check, context| {
                check.tick(context);
                check.status(root).ready
            },
            |sidecar, context| {
                spawn(
                    &sidecar.command.argv,
                    context,
                    Some(Sink::named(logs, &sidecar.name)),
                )
            },
        );
        for Restart {
            name,
            reason,
            delay,
        } in restarts
        {
            Sink::named(logs, &name).note(&format!(
                "{reason}; starting again in {} s",
                delay.as_secs()
            ));
        }
    }

    // Moves an accepted launch through its init steps and sidecars to the
    // application.
    fn advance_startup(&mut self, now: Instant) {
        if self.stop_deadline.is_some() {
            return;
        }

        let MainProcess::Starting {
            context,
            init,
            sidecars_started,
            phase,
            ..
        } = &mut self.main
        else {
            return;
        };
        let root = &self.root;
        let logs = &self.logs;
        match init.advance(now, |step| {
            let context = derive(root, context, &step.command.argv, &step.command.overrides())?;
            spawn(
                &step.command.argv,
                &context,
                Some(Sink::named(logs, &step.name)),
            )
        }) {
            Progress::Running => {
                *phase = Phase::Init;
                return;
            }
            Progress::Failed { step, reason } => {
                Sink::named(logs, &step).note(&reason);
                self.main = MainProcess::InitFailed(format!("init step {step} {reason}"));
                kill_all();
                return;
            }
            Progress::Done => {}
        }

        if !*sidecars_started {
            *sidecars_started = true;
            match start_sidecars(root, logs, context, now) {
                Ok(sidecars) => self.sidecars = sidecars,
                Err(error) => {
                    self.main = MainProcess::Failed(reason::of(&error));
                    kill_all();
                    return;
                }
            }
        }

        if !self.sidecars.ready() {
            if let MainProcess::Starting { phase, .. } = &mut self.main {
                *phase = Phase::Sidecars;
            }
            return;
        }

        let MainProcess::Starting { argv, context, .. } =
            mem::replace(&mut self.main, MainProcess::Ready)
        else {
            return;
        };
        self.main = match self.start_main(&argv, *context) {
            Ok(main) => main,
            Err(error) => MainProcess::Failed(reason::of(&error)),
        };
    }

    // Signals the application once its pre-stop hook is done.
    fn advance_stop(&mut self) -> Result<()> {
        let Some(outcome) = self.pre_stop.as_ref().and_then(|hook| hook.outcome) else {
            return Ok(());
        };
        self.pre_stop = None;
        if outcome != ExitOutcome::Code(0) {
            Sink::named(&self.logs, PRE_STOP).note(&format!("ended with {outcome}"));
        }
        self.signal_application()
    }

    fn signal_application(&self) -> Result<()> {
        if let MainProcess::Started { process, context } = &self.main
            && process.is_running()
        {
            let signal = to_signal(context.settings.stop_signal)?;
            let _ = kill_process_group(process.pid, signal);
        }
        Ok(())
    }
}

// How a reaped child ended; one that only stopped or went on has not.
fn outcome(status: WaitStatus) -> Option<ExitOutcome> {
    status
        .exit_status()
        .map(ExitOutcome::Code)
        .or_else(|| status.terminating_signal().map(ExitOutcome::Signal))
}

// Starts every sidecar of the launch, each with the context it derives from
// the application's.
fn start_sidecars(
    root: &ApplicationRoot,
    logs: &Arc<Mutex<LogBuffer>>,
    context: &LaunchContext,
    now: Instant,
) -> Result<Sidecars> {
    let mut sidecars = Vec::with_capacity(context.settings.sidecars.len());
    for sidecar in &context.settings.sidecars {
        let derived = derive(
            root,
            context,
            &sidecar.command.argv,
            &sidecar.command.overrides(),
        )?;
        sidecars.push((sidecar.clone(), derived));
    }
    Sidecars::start(sidecars, now, |sidecar, context| {
        spawn(
            &sidecar.command.argv,
            context,
            Some(Sink::named(logs, &sidecar.name)),
        )
    })
}

// The context of a command that runs beside the application: the
// application's own, with what the command sets itself.
fn derive(
    root: &ApplicationRoot,
    context: &LaunchContext,
    argv: &[String],
    overrides: &ExecOverrides,
) -> Result<LaunchContext> {
    overrides.validate()?;
    let mut env = context.env.clone();
    env.extend(overrides.environment.clone());
    validate_command(argv, &env)?;
    let identity = match &overrides.user {
        Some(user) => root.resolve(user)?,
        None => context.identity.clone(),
    };
    let mut settings = context.settings.clone();
    if let Some(directory) = &overrides.working_directory {
        settings.working_directory.clone_from(directory);
    }
    Ok(LaunchContext {
        identity,
        settings,
        env,
    })
}
