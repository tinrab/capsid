//! Minimal guest init and application supervisor. This executable runs as guest PID 1.

use std::{
    collections::{BTreeMap, VecDeque},
    ffi::CString,
    fs,
    io::{self, Read},
    os::unix::process::CommandExt,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use cell_protocol::{
    ExecOverrides, ExecState, ExitOutcome, GUEST_PORT, GuestAction, GuestRequest, GuestResponse,
    GuestResult, GuestState, MAX_EXEC_OUTPUT, MAX_LOG_CHUNK, ProcessSettings, ReadinessProbe,
    VERSION, read_frame, write_frame,
};
use nix::{
    errno::Errno,
    sys::{
        reboot::{RebootMode, reboot},
        signal::{Signal, kill, killpg},
        wait::{WaitPidFlag, WaitStatus, waitpid},
    },
    unistd::{Pid, chdir, chroot, setgid, setgroups, setuid},
};
use vsock::{VMADDR_CID_ANY, VsockListener};

mod checkpoint;
mod copy;
mod forwarding;
mod identity;
mod readiness;
mod sessions;
mod volumes;
mod workspaces;
use identity::{ApplicationRoot, Identity};

const LOG_CAPACITY: usize = cell_protocol::LOG_RETENTION_BYTES;
const MAX_EXECS: usize = 256;

#[derive(Default)]
struct Output {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    truncated: bool,
    drained: usize,
}

struct Process {
    pid: Pid,
    outcome: Option<ExitOutcome>,
    output: Arc<Mutex<Output>>,
}

impl Process {
    fn state(&self) -> io::Result<ExecState> {
        let output = self
            .output
            .lock()
            .map_err(|_| io::Error::other("output reader failed"))?;
        match (self.outcome, output.drained) {
            (Some(outcome), 2) => Ok(ExecState::Exited {
                outcome,
                stdout: output.stdout.clone(),
                stderr: output.stderr.clone(),
                truncated: output.truncated,
            }),
            _ => Ok(ExecState::Running),
        }
    }
}

#[derive(Default)]
struct LogBuffer {
    bytes: VecDeque<u8>,
    end: u64,
}

impl LogBuffer {
    fn append(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.bytes.len() == LOG_CAPACITY {
                self.bytes.pop_front();
            }
            self.bytes.push_back(byte);
        }
        self.end += bytes.len() as u64;
    }

    fn read(&self, requested: u64) -> GuestResult {
        let start = self.end - self.bytes.len() as u64;
        let offset = requested.clamp(start, self.end);
        let bytes: Vec<_> = self
            .bytes
            .iter()
            .skip((offset - start) as usize)
            .take(MAX_LOG_CHUNK)
            .copied()
            .collect();
        GuestResult::Logs {
            offset,
            next_offset: offset + bytes.len() as u64,
            truncated: requested < start,
            bytes,
        }
    }
}

enum MainProcess {
    Ready,
    Failed(String),
    Started {
        process: Process,
        context: LaunchContext,
    },
}

struct LaunchContext {
    identity: Identity,
    settings: ProcessSettings,
    env: BTreeMap<String, String>,
}

struct RetainedExec {
    argv: Vec<String>,
    overrides: ExecOverrides,
    process: Process,
}

struct RetainedSession {
    argv: Vec<String>,
    overrides: ExecOverrides,
    options: cell_protocol::session::Options,
    session: sessions::Session,
}

struct ManagementOwner {
    user: String,
    owner: cell_files::Owner,
}

struct AcceptedLaunch {
    request_id: String,
    action: GuestAction,
}

enum BootMode {
    Application { launch: Option<AcceptedLaunch> },
    Management { owner: Option<ManagementOwner> },
}

impl BootMode {
    fn is_management(&self) -> bool {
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
            Self::Application { launch } => launch.as_ref(),
            Self::Management { .. } => None,
        }
    }
}

struct Agent {
    checkpoint: Option<checkpoint::Barrier>,
    checkpoint_receipt: Option<cell_protocol::checkpoint::Status>,
    workspaces: Option<workspaces::Mounts>,
    readiness: Option<readiness::Monitor>,
    volumes: Option<volumes::Mounted>,
    mount_failure: Option<String>,
    boot: BootMode,
    root: ApplicationRoot,
    attempt: String,
    main: MainProcess,
    execs: BTreeMap<String, RetainedExec>,
    sessions: BTreeMap<String, RetainedSession>,
    session_registry: sessions::Registry,
    logs: Arc<Mutex<LogBuffer>>,
    stop_deadline: Option<Instant>,
    exit_deadline: Option<Instant>,
    exit_acknowledged: bool,
}

impl Agent {
    fn copy_owner(&self) -> io::Result<Option<cell_files::Owner>> {
        if self.boot.is_management() && self.stop_deadline.is_none() {
            return Ok(self.boot.file_owner().map(|record| record.owner));
        }
        match &self.main {
            MainProcess::Started { context, .. } if self.forwarding_active() => {
                Ok(Some(cell_files::Owner::new(
                    context.identity.uid.as_raw(),
                    context.identity.gid.as_raw(),
                )?))
            }
            _ => Ok(None),
        }
    }
    fn forwarding_active(&self) -> bool {
        matches!(&self.main, MainProcess::Started { process, .. } if process.outcome.is_none())
            && self.stop_deadline.is_none()
            && self.checkpoint.is_none()
    }
    fn readiness_status(&self) -> Option<cell_protocol::readiness::Status> {
        let MainProcess::Started { context, .. } = &self.main else {
            return None;
        };
        let mut status = match &context.settings.readiness {
            Some(ReadinessProbe::File { path }) => {
                cell_protocol::readiness::Status::file(self.root.ready_file(path))
            }
            Some(ReadinessProbe::Http { .. }) => self
                .readiness
                .as_ref()
                .map(readiness::Monitor::status)
                .unwrap_or_default(),
            None => return None,
        };
        status.ready &= self.forwarding_active();
        Some(status)
    }
    fn publication_ready(&self) -> bool {
        self.readiness_status().is_none_or(|status| status.ready)
    }
    fn state(&self) -> io::Result<GuestState> {
        if self.boot.file_owner().is_some() {
            return Ok(GuestState::FilesReady);
        }
        match &self.main {
            MainProcess::Ready => Ok(GuestState::Ready),
            MainProcess::Failed(message) => Ok(GuestState::LaunchFailed {
                message: message.clone(),
            }),
            MainProcess::Started { process, .. } => match process.state()? {
                ExecState::Exited { outcome, .. } => Ok(GuestState::Exited { outcome }),
                _ => {
                    let readiness = self.readiness_status();
                    Ok(GuestState::Running {
                        pid: process.pid.as_raw() as u32,
                        application_ready: readiness.as_ref().is_some_and(|status| status.ready),
                        readiness,
                    })
                }
            },
        }
    }

    fn handle(&mut self, request: GuestRequest) -> io::Result<GuestResult> {
        if request.version != VERSION {
            return Ok(error("protocol version or run attempt does not match"));
        }
        if request.request_id.is_empty() || request.request_id.len() > 128 {
            return Ok(error("request_id must contain 1 to 128 bytes"));
        }
        if let GuestAction::Checkpoint { version, action } = request.action {
            return Ok(checkpoint::handle(
                self,
                &request.attempt_id,
                version,
                action,
            ));
        }
        if request.attempt_id != self.attempt {
            return Ok(error("run attempt does not match"));
        }
        if self.checkpoint.is_some()
            && !matches!(
                request.action,
                GuestAction::Status | GuestAction::Hello | GuestAction::Capabilities
            )
        {
            return Ok(error("application is quiesced for checkpoint"));
        }
        match request.action {
            GuestAction::Checkpoint { .. } => Ok(error("checkpoint dispatch failed")),
            GuestAction::WorkspaceMount { binding } => {
                if self.boot.is_management()
                    || self.stop_deadline.is_some()
                    || !matches!(
                        self.state()?,
                        GuestState::Ready | GuestState::Running { .. }
                    )
                {
                    return Ok(error("workspace mounts require an active application boot"));
                }
                let identity = match self.root.resolve(&binding.user) {
                    Ok(identity) => identity,
                    Err(error) => return Ok(error_result(error)),
                };
                let Some(mounts) = &mut self.workspaces else {
                    return Ok(error("guest runtime has no workspace client"));
                };
                Ok(match mounts.mount(binding, &self.attempt, &identity) {
                    Ok(status) => GuestResult::WorkspaceMount {
                        version: cell_protocol::workspace::MOUNT_VERSION,
                        status,
                    },
                    Err(error) => error_result(error),
                })
            }
            GuestAction::WorkspaceMountStatus { grant } => {
                let Some(mounts) = &self.workspaces else {
                    return Ok(error("guest runtime has no workspace client"));
                };
                Ok(match mounts.status(&grant) {
                    Ok(status) => GuestResult::WorkspaceMount {
                        version: cell_protocol::workspace::MOUNT_VERSION,
                        status,
                    },
                    Err(error) => error_result(error),
                })
            }
            GuestAction::WorkspaceUnmount { grant, force } => {
                let Some(mounts) = &mut self.workspaces else {
                    return Ok(error("guest runtime has no workspace client"));
                };
                Ok(match mounts.unmount(&grant, force) {
                    Ok(status) => GuestResult::WorkspaceMount {
                        version: cell_protocol::workspace::MOUNT_VERSION,
                        status,
                    },
                    Err(error) => error_result(error),
                })
            }
            GuestAction::Hello | GuestAction::Status => Ok(GuestResult::State {
                state: self.state()?,
            }),
            GuestAction::ManageFiles { user } => {
                if let Some(message) = &self.mount_failure {
                    return Ok(error(message));
                }
                if !self.boot.is_management() || self.stop_deadline.is_some() {
                    return Ok(error(
                        "file management requires a dedicated active management boot",
                    ));
                }
                if self
                    .boot
                    .file_owner()
                    .is_some_and(|record| record.user != user)
                {
                    return Ok(error("file management user is immutable within a boot"));
                }
                let owner = identity::management_owner(&user)?;
                self.boot = BootMode::Management {
                    owner: Some(ManagementOwner { user, owner }),
                };
                Ok(GuestResult::State {
                    state: GuestState::FilesReady,
                })
            }
            GuestAction::MountVolumes { mounts } => {
                if self.workspaces.is_some()
                    && mounts.iter().any(|mount| {
                        cell_protocol::workspace::targets_overlap(&mount.target, "/workspaces")
                    })
                {
                    return Ok(error(
                        "block volume target overlaps the reserved workspace tree",
                    ));
                }
                if let Some(old) = &self.volumes {
                    return Ok(if old.bindings == mounts {
                        GuestResult::State {
                            state: self.state()?,
                        }
                    } else {
                        error("volume bindings are immutable within a boot")
                    });
                }
                if !matches!(self.main, MainProcess::Ready)
                    || self.boot.file_owner().is_some()
                    || self.stop_deadline.is_some()
                    || self.mount_failure.is_some()
                {
                    return Ok(error(
                        "volumes must be mounted before application launch or file management",
                    ));
                }
                match volumes::configure(mounts) {
                    Ok(mounted) => {
                        self.volumes = Some(mounted);
                        Ok(GuestResult::State {
                            state: GuestState::Ready,
                        })
                    }
                    Err(failure) => {
                        let message = format!("volume mounting failed: {failure}");
                        self.mount_failure = Some(message.clone());
                        self.main = MainProcess::Failed(message.clone());
                        Ok(error(&message))
                    }
                }
            }
            action @ GuestAction::Launch { .. } => {
                if let Some(message) = &self.mount_failure {
                    return Ok(error(message));
                }
                if self.boot.is_management() {
                    return Ok(error(
                        "application launch is forbidden in a file-management boot",
                    ));
                }
                if let Some(launch) = self.boot.launch() {
                    return Ok(
                        if launch.request_id == request.request_id && launch.action == action {
                            GuestResult::State {
                                state: self.state()?,
                            }
                        } else {
                            error(
                                "main application has already received a different launch request",
                            )
                        },
                    );
                }
                if self.stop_deadline.is_some() {
                    return Ok(error("application launch is forbidden after stop"));
                }
                let GuestAction::Launch {
                    workspaces,
                    argv,
                    env,
                    settings,
                } = &action
                else {
                    unreachable!()
                };
                if let Err(message) = validate_command(argv, env) {
                    return Ok(error(&message));
                }
                if let Err(error) = settings.validate() {
                    return Ok(error_result(error));
                }
                if !workspaces.is_empty() {
                    let Some(mounts) = &self.workspaces else {
                        return Ok(error("guest runtime has no workspace client"));
                    };
                    match mounts.required(workspaces, &settings.user) {
                        Ok(Some(message)) => {
                            return Ok(GuestResult::WorkspacesPending {
                                version: cell_protocol::workspace::MOUNT_VERSION,
                                message,
                            });
                        }
                        Ok(None) => {}
                        Err(failure) => return Ok(error_result(failure)),
                    }
                }
                self.boot = BootMode::Application {
                    launch: Some(AcceptedLaunch {
                        request_id: request.request_id,
                        action: action.clone(),
                    }),
                };
                let creation = (|| {
                    let context = LaunchContext {
                        identity: self.root.resolve(&settings.user)?,
                        settings: settings.clone(),
                        env: env.clone(),
                    };
                    identity::remember_owner(&settings.user, &context.identity)?;
                    let monitor = settings
                        .readiness
                        .as_ref()
                        .map(readiness::Monitor::start)
                        .transpose()?
                        .flatten();
                    let process = spawn(argv, &context, Some(Arc::clone(&self.logs)))?;
                    self.readiness = monitor;
                    Ok::<_, io::Error>(MainProcess::Started { process, context })
                })();
                self.main = match creation {
                    Ok(main) => main,
                    Err(e) => MainProcess::Failed(e.to_string()),
                };
                Ok(GuestResult::State {
                    state: self.state()?,
                })
            }
            GuestAction::Capabilities => Ok(GuestResult::Capabilities {
                filesystem_template_version: Some(cell_protocol::FILESYSTEM_TEMPLATE_VERSION),
                checkpoint_version: Some(cell_protocol::checkpoint::VERSION),
                exec_session_version: cell_protocol::session::VERSION,
                file_copy_version: Some(cell_protocol::copy::VERSION),
                file_management_version: Some(1),
                volume_mount_version: Some(cell_protocol::volume::VERSION),
                readiness_version: Some(cell_protocol::readiness::VERSION),
                workspace_mount_version: self
                    .workspaces
                    .as_ref()
                    .map(|_| cell_protocol::workspace::MOUNT_VERSION),
            }),
            GuestAction::ExecSession {
                argv,
                overrides,
                options,
                initial_size,
            } => {
                if self.execs.contains_key(&request.request_id) {
                    return Ok(error(
                        "exec request_id was already used for a noninteractive command",
                    ));
                }
                if let Some(record) = self.sessions.get(&request.request_id) {
                    return Ok(
                        if record.argv == argv
                            && record.overrides == overrides
                            && record.options == options
                        {
                            GuestResult::ExecSession {
                                version: cell_protocol::session::VERSION,
                            }
                        } else {
                            error(
                                "exec request_id was already used with different command settings",
                            )
                        },
                    );
                }
                if self.execs.len() + self.sessions.len() >= MAX_EXECS {
                    return Ok(error("exec history limit reached for this boot"));
                }
                let active = self.sessions.values().try_fold(0, |count, record| {
                    record
                        .session
                        .active()
                        .map(|active| count + usize::from(active))
                })?;
                if active >= cell_protocol::session::MAX_ACTIVE {
                    return Ok(error("streaming exec concurrency limit reached"));
                }
                let context = match self.exec_context(&argv, &overrides) {
                    Ok(context) => context,
                    Err(error) => return Ok(error_result(error)),
                };
                let mut registry = self
                    .session_registry
                    .lock()
                    .map_err(|_| io::Error::other("session registry lock poisoned"))?;
                match sessions::spawn(&argv, &context, options, initial_size) {
                    Ok(session) => {
                        registry.insert(request.request_id.clone(), session.shared());
                        self.sessions.insert(
                            request.request_id,
                            RetainedSession {
                                argv,
                                overrides,
                                options,
                                session,
                            },
                        );
                        Ok(GuestResult::ExecSession {
                            version: cell_protocol::session::VERSION,
                        })
                    }
                    Err(error) => Ok(error_result(error)),
                }
            }
            GuestAction::Exec { argv, overrides } => {
                if self.sessions.contains_key(&request.request_id) {
                    return Ok(error(
                        "exec request_id was already used for a streaming command",
                    ));
                }
                if let Some(record) = self.execs.get(&request.request_id) {
                    return Ok(if record.argv == argv && record.overrides == overrides {
                        GuestResult::Exec {
                            state: record.process.state()?,
                        }
                    } else {
                        error(
                            "exec request_id was already used with different arguments or process overrides",
                        )
                    });
                }
                if self.stop_deadline.is_some()
                    || !matches!(&self.main, MainProcess::Started { process, .. } if process.outcome.is_none())
                {
                    return Ok(error("exec requires a running application"));
                }
                if self.execs.len() + self.sessions.len() >= MAX_EXECS {
                    return Ok(error(
                        "exec history limit reached for this boot; entries cannot be evicted safely",
                    ));
                }
                let context = match self.exec_context(&argv, &overrides) {
                    Ok(context) => context,
                    Err(error) => return Ok(error_result(error)),
                };
                match spawn(&argv, &context, None) {
                    Ok(process) => {
                        self.execs.insert(
                            request.request_id,
                            RetainedExec {
                                argv,
                                overrides,
                                process,
                            },
                        );
                        Ok(GuestResult::Exec {
                            state: ExecState::Running,
                        })
                    }
                    Err(e) => Ok(error(&format!("exec launch failed: {e}"))),
                }
            }
            GuestAction::ExecStatus { exec_id } => Ok(GuestResult::Exec {
                state: match self.execs.get(&exec_id) {
                    Some(record) => record.process.state()?,
                    None => ExecState::Unknown,
                },
            }),
            GuestAction::Logs { offset } => Ok(self
                .logs
                .lock()
                .map_err(|_| io::Error::other("log reader failed"))?
                .read(offset)),
            GuestAction::Stop { grace_ms } => {
                if self.stop_deadline.is_none() {
                    self.stop_deadline =
                        Some(Instant::now() + Duration::from_millis(grace_ms.min(30_000)));
                    if let MainProcess::Started { process, context } = &self.main {
                        if process.outcome.is_none() {
                            let signal = Signal::try_from(context.settings.stop_signal.number())?;
                            let _ = killpg(process.pid, signal);
                        }
                    } else {
                        self.exit_acknowledged = true;
                    }
                }
                Ok(GuestResult::Accepted)
            }
            GuestAction::AckExit => {
                if matches!(
                    self.state()?,
                    GuestState::Exited { .. } | GuestState::LaunchFailed { .. }
                ) {
                    self.exit_acknowledged = true;
                    Ok(GuestResult::Accepted)
                } else {
                    Ok(error("application has no terminal result to acknowledge"))
                }
            }
        }
    }

    fn tick(&mut self) -> io::Result<bool> {
        if self.checkpoint.is_some() {
            return Ok(false);
        }
        loop {
            match waitpid(Pid::from_raw(-1), Some(WaitPidFlag::WNOHANG)) {
                Ok(WaitStatus::Exited(pid, code)) => self.record_exit(pid, ExitOutcome::Code(code)),
                Ok(WaitStatus::Signaled(pid, signal, _)) => {
                    self.record_exit(pid, ExitOutcome::Signal(signal as i32))
                }
                Ok(WaitStatus::StillAlive) | Err(Errno::ECHILD) => break,
                Err(Errno::EINTR) => continue,
                Ok(_) => {}
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(mounts) = &mut self.workspaces {
            mounts.tick()?;
        }
        for record in self.sessions.values_mut() {
            let session = &mut record.session;
            session.tick()?;
        }
        let now = Instant::now();
        if self.stop_deadline.is_some_and(|deadline| now >= deadline) {
            // PID 1 and the caller are excluded by kill(-1). The PID-1 guard in
            // main prevents this operation from ever being used on the host.
            let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
        }
        if matches!(
            self.state()?,
            GuestState::Exited { .. } | GuestState::LaunchFailed { .. }
        ) {
            self.exit_deadline
                .get_or_insert(now + Duration::from_secs(30));
        }
        Ok(self.exit_acknowledged || self.exit_deadline.is_some_and(|deadline| now >= deadline))
    }

    fn record_exit(&mut self, pid: Pid, outcome: ExitOutcome) {
        if self
            .workspaces
            .as_mut()
            .is_some_and(|mounts| mounts.exited(pid, outcome))
        {
            return;
        }
        if let MainProcess::Started { process, .. } = &mut self.main
            && process.pid == pid
        {
            process.outcome = Some(outcome);
            let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
            return;
        }
        for record in self.execs.values_mut() {
            let process = &mut record.process;
            if process.pid == pid && process.outcome.is_none() {
                process.outcome = Some(outcome);
                return;
            }
        }
        for record in self.sessions.values_mut() {
            let session = &mut record.session;
            if session.pid == pid {
                // A poisoned buffer fails the next tick instead of losing PID ownership.
                match session.exited(outcome) {
                    Ok(true) => return,
                    Ok(false) => continue,
                    Err(error) => eprintln!("session exit recording failed: {error}"),
                }
                return;
            }
        }
        // Reap orphaned application descendants even when no exec tracks them.
    }

    fn exec_context(
        &self,
        argv: &[String],
        overrides: &ExecOverrides,
    ) -> io::Result<LaunchContext> {
        if !self.forwarding_active() || self.stop_deadline.is_some() {
            return Err(io::Error::other("exec requires a running application"));
        }
        overrides.validate()?;
        let MainProcess::Started { context, .. } = &self.main else {
            unreachable!()
        };
        let mut env = context.env.clone();
        env.extend(overrides.environment.clone());
        validate_command(argv, &env).map_err(io::Error::other)?;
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

fn error(message: &str) -> GuestResult {
    GuestResult::Error {
        message: message.to_owned(),
    }
}

fn error_result(error: io::Error) -> GuestResult {
    GuestResult::Error {
        message: error.to_string(),
    }
}

fn validate_command(argv: &[String], env: &BTreeMap<String, String>) -> Result<(), String> {
    if argv.is_empty() || argv.len() > 128 || argv[0].is_empty() {
        return Err("command requires an executable and at most 128 arguments".to_owned());
    }
    if argv
        .iter()
        .any(|arg| arg.len() > 4096 || arg.contains('\0'))
    {
        return Err("argument contains NUL or exceeds 4096 bytes".to_owned());
    }
    if env.len() > 128
        || env.iter().any(|(key, value)| {
            key.is_empty()
                || key.len() > 128
                || key.contains(['\0', '='])
                || value.len() > 4096
                || value.contains('\0')
        })
    {
        return Err("invalid environment name or value".to_owned());
    }
    Ok(())
}

#[expect(
    unsafe_code,
    reason = "pre_exec changes the child root, credentials, and directory with allocation-free syscall wrappers"
)]
fn spawn(
    argv: &[String],
    context: &LaunchContext,
    logs: Option<Arc<Mutex<LogBuffer>>>,
) -> io::Result<Process> {
    let mut command = Command::new(&argv[0]);
    command
        .args(&argv[1..])
        .env_clear()
        .env("PATH", "/bin:/usr/bin")
        .envs(&context.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let identity = context.identity.clone();
    let directory =
        CString::new(context.settings.working_directory.as_str()).map_err(io::Error::other)?;
    // SAFETY: credentials, supplementary groups, and C strings are prepared before
    // fork. The closure performs only syscall wrappers without allocation or locks.
    // Directory access is checked after dropping privileges inside the child root.
    unsafe {
        command.pre_exec(move || {
            chroot(c"/run/app")?;
            chdir(c"/")?;
            setgroups(&identity.groups)?;
            setgid(identity.gid)?;
            setuid(identity.uid)?;
            chdir(directory.as_c_str())?;
            Ok(())
        });
    }
    let mut child = command.spawn()?;
    let pid = Pid::from_raw(i32::try_from(child.id()).map_err(io::Error::other)?);
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("missing stdout pipe"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("missing stderr pipe"))?;
    let output = Arc::new(Mutex::new(Output::default()));
    capture(stdout, false, Arc::clone(&output), logs.clone());
    capture(stderr, true, Arc::clone(&output), logs);
    // One PID-1 event loop owns all reaping, including orphaned grandchildren.
    drop(child);
    Ok(Process {
        pid,
        outcome: None,
        output,
    })
}

fn capture(
    reader: impl Read + Send + 'static,
    stderr: bool,
    output: Arc<Mutex<Output>>,
    logs: Option<Arc<Mutex<LogBuffer>>>,
) {
    thread::spawn(move || {
        let mut reader = reader;
        let mut buffer = [0; 4096];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => {
                    let bytes = &buffer[..count];
                    if let Some(logs) = &logs
                        && let Ok(mut logs) = logs.lock()
                    {
                        logs.append(bytes);
                    }
                    if let Ok(mut output) = output.lock() {
                        let target = if stderr {
                            &mut output.stderr
                        } else {
                            &mut output.stdout
                        };
                        let keep = bytes
                            .len()
                            .min(MAX_EXEC_OUTPUT.saturating_sub(target.len()));
                        target.extend_from_slice(&bytes[..keep]);
                        output.truncated |= keep < bytes.len();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        if let Ok(mut output) = output.lock() {
            output.drained += 1;
        }
    });
}

struct Attachments {
    forwarding: forwarding::Forwarding,
    sessions: sessions::Service,
    copy: copy::Service,
}

impl Attachments {
    fn start(cmdline: &str, agent: &Agent) -> io::Result<Self> {
        Ok(Self {
            forwarding: forwarding::Forwarding::start(cmdline, agent.attempt.clone())?,
            sessions: sessions::Service::start(
                Arc::clone(&agent.session_registry),
                agent.attempt.clone(),
            )?,
            copy: copy::Service::start(agent.attempt.clone())?,
        })
    }
    fn update(&mut self, agent: &Agent) -> io::Result<()> {
        self.forwarding.check()?;
        self.sessions.check()?;
        self.copy.check()?;
        self.copy.set_owner(agent.copy_owner()?)?;
        self.forwarding.set_ready(agent.publication_ready());
        self.forwarding.set_active(agent.forwarding_active());
        Ok(())
    }
}

fn run() -> io::Result<()> {
    if std::process::id() != 1 {
        return Err(io::Error::other(
            "cell-agent must run as PID 1 inside the guest",
        ));
    }
    let cmdline = fs::read_to_string("/proc/cmdline")?;
    let attempt = cmdline
        .split_whitespace()
        .find_map(|arg| arg.strip_prefix("cell.attempt="))
        .filter(|id| {
            !id.is_empty()
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
        .ok_or_else(|| io::Error::other("missing cell.attempt boot identity"))?
        .to_owned();
    let root = ApplicationRoot::open(std::path::Path::new("/run/app"))?;
    if cmdline
        .split_whitespace()
        .any(|argument| argument == "cell.template=fresh")
    {
        for directory in ["/run/data/.cell-copy", "/run/data/.cell-identity"] {
            match fs::remove_dir_all(directory) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        root.initialize_clone(&attempt)?;
    }
    if cmdline
        .split_whitespace()
        .any(|arg| arg == "cell.egress=public" || arg == "cell.network=private")
    {
        root.configure_dns(&attempt)?;
    }
    let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, GUEST_PORT)?;
    let session_registry = sessions::Registry::default();
    listener.set_nonblocking(true)?;
    let mut agent = Agent {
        checkpoint: None,
        checkpoint_receipt: None,
        workspaces: if workspaces::available() {
            Some(workspaces::Mounts::prepare()?)
        } else {
            None
        },
        readiness: None,
        volumes: None,
        mount_failure: None,
        boot: if cmdline
            .split_whitespace()
            .any(|arg| arg == "cell.management=files")
        {
            BootMode::Management { owner: None }
        } else {
            BootMode::Application { launch: None }
        },
        root,
        attempt,
        main: MainProcess::Ready,
        execs: BTreeMap::new(),
        sessions: BTreeMap::new(),
        session_registry,
        logs: Arc::new(Mutex::new(LogBuffer::default())),
        stop_deadline: None,
        exit_deadline: None,
        exit_acknowledged: false,
    };
    let mut attachments = Some(Attachments::start(&cmdline, &agent)?);
    println!("CELL_AGENT_READY version={VERSION}");
    loop {
        if agent.tick()? {
            break;
        }
        if let Some(attachments) = &mut attachments {
            attachments.update(&agent)?;
        }
        match listener.accept() {
            Ok((mut stream, _)) => {
                stream.set_read_timeout(Some(Duration::from_secs(2)))?;
                stream.set_write_timeout(Some(Duration::from_secs(2)))?;
                let result = (|| -> io::Result<()> {
                    let request: GuestRequest = read_frame(&mut stream)?;
                    if request.version == VERSION && request.attempt_id == agent.attempt {
                        match &request.action {
                            GuestAction::Checkpoint {
                                action: cell_protocol::checkpoint::Action::Prepare { .. },
                                ..
                            } => {
                                attachments.take();
                            }
                            GuestAction::Checkpoint {
                                action:
                                    cell_protocol::checkpoint::Action::Resume { .. }
                                    | cell_protocol::checkpoint::Action::Cancel { .. },
                                ..
                            } if attachments.is_none() => {
                                attachments = Some(Attachments::start(&cmdline, &agent)?);
                            }
                            _ => {}
                        }
                    }
                    let result = agent.handle(request)?;
                    if agent.checkpoint.is_some() {
                        attachments.take();
                    } else if attachments.is_none() {
                        attachments = Some(Attachments::start(&cmdline, &agent)?);
                    }
                    if let Some(attachments) = &mut attachments {
                        attachments.update(&agent)?;
                    }
                    write_frame(
                        &mut stream,
                        &GuestResponse {
                            version: VERSION,
                            attempt_id: agent.attempt.clone(),
                            result,
                        },
                    )
                })();
                if let Err(e) = result {
                    eprintln!("guest request failed: {e}");
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    drop(attachments);
    let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
    let _ = Command::new("/bin/busybox").arg("sync").status();
    if let Some(volumes) = &mut agent.volumes {
        volumes.unmount()?;
    }
    reboot(RebootMode::RB_AUTOBOOT).map_err(io::Error::from)?;
    Ok(())
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|arg| arg == "workspace-cleanup") {
        if let Err(error) = workspaces::run_cleanup(&args[2..]) {
            eprintln!("workspace cleanup failed: {error}");
            std::process::exit(if error.raw_os_error() == Some(16) {
                16
            } else {
                1
            });
        }
        return;
    }
    if args.get(1).is_some_and(|arg| arg == "workspace-client") {
        if let Err(error) = workspaces::run_client(&args[2..]) {
            eprintln!("workspace client failed: {error}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(e) = run() {
        eprintln!("CELL_AGENT_FAILED: {e}");
        // A failed PID-1 init must fail the boot rather than claim readiness.
        std::process::exit(1);
    }
}
