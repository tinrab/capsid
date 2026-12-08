mod actions;
mod checkpoint;

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    AttemptId, ExecOverrides, ExecState, ExitOutcome, GuestAction, GuestRequest, GuestResult,
    GuestState, Probe, ProcessSettings,
    boot::{BootConfig, Purpose},
    check,
    checkpoint::Status,
    identity::Delivery,
    secrets,
    session::Options,
    workspace::RequiredMount,
};
use nix::{
    errno::Errno,
    sys::{
        signal::{Signal, kill},
        wait::{WaitPidFlag, WaitStatus, waitpid},
    },
    unistd::Pid,
};

use crate::{
    barrier::Barrier,
    checks::Check,
    credentials::{Issued, Renewal, Secrets},
    identity::ApplicationRoot,
    process::{LaunchContext, LogBuffer, Process, validate_command},
    sessions, volumes, workspaces,
};

const MAX_REQUEST_ID_BYTES: usize = 128;

const EXIT_RETENTION: Duration = Duration::from_secs(30);

const LIVENESS_STOP_GRACE_MS: u64 = 10_000;

pub(crate) enum MainProcess {
    Ready,
    Failed(String),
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

struct RetainedExec {
    argv: Vec<String>,
    overrides: ExecOverrides,
    process: Process,
}

struct RetainedSession {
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
    credentials: Option<Renewal>,
    secrets: Option<Secrets>,
    issued: Option<Issued>,
    attempt: AttemptId,
    fresh_template: bool,
    main: MainProcess,
    execs: BTreeMap<String, RetainedExec>,
    sessions: BTreeMap<String, RetainedSession>,
    session_registry: sessions::Registry,
    logs: Arc<Mutex<LogBuffer>>,
    stop_deadline: Option<Instant>,
    exit: Exit,
}

impl Agent {
    pub(crate) fn create(
        boot: &BootConfig,
        root: ApplicationRoot,
        transport: Transport,
    ) -> Result<Self> {
        Ok(Self {
            checkpoint: None,
            checkpoint_receipt: None,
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
            credentials: None,
            secrets: None,
            issued: None,
            attempt: boot.attempt,
            fresh_template: boot.fresh_template,
            main: MainProcess::Ready,
            execs: BTreeMap::new(),
            sessions: BTreeMap::new(),
            session_registry: sessions::Registry::default(),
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

    pub(crate) fn forwarding_active(&self) -> bool {
        self.main.running().is_some() && self.stop_deadline.is_none() && self.checkpoint.is_none()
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
        let failure = {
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

            status.last_result
        };
        match failure {
            Some(result) => eprintln!("liveness check failed: {result}; stopping the application"),
            None => eprintln!("liveness check failed; stopping the application"),
        }

        self.unhealthy = true;
        self.stop(LIVENESS_STOP_GRACE_MS)?;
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
            MainProcess::Failed(message) => GuestState::LaunchFailed {
                message: message.clone(),
            },
            MainProcess::Started { process, .. } => match process.state() {
                ExecState::Exited { outcome, .. } => GuestState::Exited { outcome },
                _ => {
                    let readiness = self.readiness_status();
                    GuestState::Running {
                        pid: process.pid.as_raw() as u32,
                        application_ready: readiness.as_ref().is_some_and(|status| status.ready),
                        readiness,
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
            GuestState::Exited { .. } | GuestState::LaunchFailed { .. }
        )
    }

    pub(crate) fn handle(&mut self, request: GuestRequest) -> GuestResult {
        self.dispatch(request)
            .unwrap_or_else(|error| GuestResult::Error {
                message: capsid_guest::diagnostic(&error),
            })
    }

    // Control::respond has already rejected a request in another protocol version.
    fn dispatch(&mut self, request: GuestRequest) -> Result<GuestResult> {
        if request.request_id.is_empty() || request.request_id.len() > MAX_REQUEST_ID_BYTES {
            return Err(Error::Invalid("request_id must contain 1 to 128 bytes"));
        }

        // A checkpoint names its own attempts and runs while the application is quiesced.
        if !matches!(request.action, GuestAction::Checkpoint { .. }) {
            if request.attempt_id != self.attempt {
                return Err(Error::Conflict("run attempt does not match"));
            }

            if self.checkpoint.is_some()
                && !matches!(
                    request.action,
                    GuestAction::Status | GuestAction::Hello | GuestAction::Capabilities
                )
            {
                return Err(Error::Conflict("application is quiesced for checkpoint"));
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
            GuestAction::MountVolumes { mounts } => self.mount_volumes(mounts),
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
            GuestAction::ExecSession {
                argv,
                overrides,
                options,
                initial_size,
            } => self.exec_session(id, argv, overrides, options, initial_size),
            GuestAction::Exec { argv, overrides } => self.exec(id, argv, overrides),
            GuestAction::ExecStatus { exec_id } => self.exec_status(&exec_id),
            GuestAction::Logs { offset } => Ok(capsid_guest::lock(&self.logs).read(offset)),
            GuestAction::Stop { grace_ms } => self.stop(grace_ms),
            GuestAction::AckExit => self.acknowledge_exit(),
        }
    }

    pub(crate) fn tick(&mut self) -> Result<bool> {
        if self.checkpoint.is_some() {
            return Ok(false);
        }

        self.reap()?;
        self.check_application()?;
        if let Some(mounts) = &mut self.workspaces {
            mounts.tick()?;
        }

        for record in self.sessions.values_mut() {
            record.session.tick();
        }

        let now = Instant::now();
        if self.stop_deadline.is_some_and(|deadline| now >= deadline) {
            // PID 1 and the caller are excluded by kill(-1). The PID-1 guard in
            // main prevents this operation from ever being used on the host.
            let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
        }

        if matches!(self.exit, Exit::Pending) && self.is_terminal() {
            self.exit = Exit::Retained {
                until: now + EXIT_RETENTION,
            };
        }
        Ok(match self.exit {
            Exit::Pending => false,
            Exit::Retained { until } => now >= until,
            Exit::Acknowledged => true,
        })
    }

    fn reap(&mut self) -> Result<()> {
        loop {
            match waitpid(Pid::from_raw(-1), Some(WaitPidFlag::WNOHANG)) {
                Ok(WaitStatus::Exited(pid, code)) => self.record_exit(pid, ExitOutcome::Code(code)),
                Ok(WaitStatus::Signaled(pid, signal, _)) => {
                    self.record_exit(pid, ExitOutcome::Signal(signal as i32))
                }
                Ok(WaitStatus::StillAlive) | Err(Errno::ECHILD) => return Ok(()),
                Err(Errno::EINTR) | Ok(_) => {}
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

        let unhealthy = self.unhealthy;
        if let MainProcess::Started { process, .. } = &mut self.main
            && process.pid == pid
        {
            process.outcome = Some(if unhealthy {
                ExitOutcome::Unhealthy
            } else {
                outcome
            });
            let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
            return;
        }

        for record in self.execs.values_mut() {
            let process = &mut record.process;
            if process.pid == pid && process.is_running() {
                process.outcome = Some(outcome);
                return;
            }
        }
        for record in self.sessions.values_mut() {
            let session = &mut record.session;
            if session.pid == pid && session.exited(outcome) {
                return;
            }
        }
        // Reap orphaned application descendants even when no exec tracks them.
    }

    fn exec_context(&self, argv: &[String], overrides: &ExecOverrides) -> Result<LaunchContext> {
        let MainProcess::Started { context, .. } = &self.main else {
            return Err(Error::Conflict("exec requires a running application"));
        };
        if !self.forwarding_active() {
            return Err(Error::Conflict("exec requires a running application"));
        }

        overrides.validate()?;
        let mut env = context.env.clone();
        env.extend(overrides.environment.clone());
        validate_command(argv, &env)?;
        let identity = match &overrides.user {
            Some(user) => self.root.resolve(user)?,
            None => context.identity.clone(),
        };
        let mut settings = context.settings.clone();
        if let Some(directory) = &overrides.working_directory {
            settings.working_directory = directory.clone();
        }
        Ok(LaunchContext {
            identity,
            settings,
            env,
        })
    }
}
