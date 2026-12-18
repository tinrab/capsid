use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_core::ErrorReport;
use capsid_guest::{Error, Result};
use capsid_protocol::{
    ExecOverrides, ExecState, GuestResult, GuestState, VERSION, WorkspaceGrantId, claim,
    guest::{DURABLE_KEY_VARIABLE, LOOPBACK},
    identity::Delivery,
    lifecycle::{MAX_STOP_GRACE_MS, Phase},
    path, reason, secrets,
    session::{self, Options, Size},
    volume,
    workspace::{self, Mount},
};
use nix::sys::signal::Signal;

use crate::{
    agent::{
        AcceptedLaunch, Agent, BootMode, Claim, Exit, Launch, MainProcess, ManagementOwner,
        PRE_STOP, RetainedExec, RetainedSession, derive,
    },
    checks::Check,
    credentials::{Issued, Renewal, Secrets},
    identity::{self, Identity},
    inbound,
    lifecycle::Init,
    process::{LaunchContext, Sink, spawn, validate_command},
    sessions, volumes,
    workspaces::Mounts,
};

const MAX_EXECS: usize = 256;

const MAX_FREEZE: Duration = Duration::from_secs(60);

impl Agent {
    fn mounts(&self) -> Result<&Mounts> {
        self.workspaces
            .as_ref()
            .ok_or_else(|| Error::not_found("guest runtime has no workspace client"))
    }

    fn mounts_mut(&mut self) -> Result<&mut Mounts> {
        self.workspaces
            .as_mut()
            .ok_or_else(|| Error::not_found("guest runtime has no workspace client"))
    }

    pub(crate) fn mount_workspace(&mut self, binding: Mount) -> Result<GuestResult> {
        if self.boot.is_management()
            || self.stop_deadline.is_some()
            || !matches!(self.state(), GuestState::Ready | GuestState::Running { .. })
        {
            return Err(Error::conflict(
                "workspace mounts require an active application boot",
            ));
        }

        let identity = self.root.resolve(&binding.user)?;
        let attempt = self.attempt;
        let status = self.mounts_mut()?.mount(binding, attempt, &identity)?;
        Ok(GuestResult::WorkspaceMount {
            version: VERSION,
            status,
        })
    }

    pub(crate) fn workspace_status(&self, grant: WorkspaceGrantId) -> Result<GuestResult> {
        Ok(GuestResult::WorkspaceMount {
            version: VERSION,
            status: self.mounts()?.status(grant)?,
        })
    }

    pub(crate) fn unmount_workspace(
        &mut self,
        grant: WorkspaceGrantId,
        force: bool,
    ) -> Result<GuestResult> {
        Ok(GuestResult::WorkspaceMount {
            version: VERSION,
            status: self.mounts_mut()?.unmount(grant, force)?,
        })
    }

    pub(crate) fn manage_files(&mut self, user: String) -> Result<GuestResult> {
        if let Some(failure) = &self.mount_failure {
            return Err(mount_failure(failure));
        }

        if !self.boot.is_management() || self.stop_deadline.is_some() {
            return Err(Error::conflict(
                "file management requires a dedicated active management boot",
            ));
        }

        if self
            .boot
            .file_owner()
            .is_some_and(|record| record.user != user)
        {
            return Err(Error::conflict(
                "file management user is immutable within a boot",
            ));
        }

        let owner = identity::management_owner(&user)?;
        self.boot = BootMode::Management {
            owner: Some(ManagementOwner { user, owner }),
        };
        Ok(GuestResult::State {
            state: GuestState::FilesReady,
        })
    }

    pub(crate) fn stage_files(&mut self, user: String) -> Result<GuestResult> {
        if let Some(failure) = &self.mount_failure {
            return Err(mount_failure(failure));
        }

        if self.boot.is_management() || self.boot.launch().is_some() || self.stop_deadline.is_some()
        {
            return Err(Error::conflict(
                "staging files requires an application boot before launch",
            ));
        }

        let identity = self.root.resolve(&user)?;
        self.staging = Some(capsid_file::Owner::create(
            identity.uid.as_raw(),
            identity.gid.as_raw(),
        )?);
        Ok(self.state_result())
    }

    pub(crate) fn freeze_volume(&mut self, device: u8, thaw_after_ms: u64) -> Result<GuestResult> {
        self.volumes
            .as_mut()
            .ok_or_else(|| Error::not_found("this guest mounts no volumes"))?
            .freeze(device, Duration::from_millis(thaw_after_ms).min(MAX_FREEZE))?;
        Ok(self.state_result())
    }

    pub(crate) fn thaw_volume(&mut self, device: u8) -> Result<GuestResult> {
        self.volumes
            .as_mut()
            .ok_or_else(|| Error::not_found("this guest mounts no volumes"))?
            .thaw(device)?;
        Ok(self.state_result())
    }

    pub(crate) fn mount_volumes(&mut self, layout: volume::Layout) -> Result<GuestResult> {
        let targets = layout
            .mounts
            .iter()
            .map(|mount| &mount.target)
            .chain(layout.overlays.iter().map(|overlay| &overlay.target));
        if self.workspaces.is_some()
            && targets
                .into_iter()
                .any(|target| path::overlap(target, workspace::GUEST_ROOT))
        {
            return Err(Error::invalid(
                "block volume target overlaps the reserved workspace tree",
            ));
        }

        if let Some(old) = &self.volumes {
            return if old.layout == layout {
                Ok(self.state_result())
            } else {
                Err(Error::conflict(
                    "volume bindings are immutable within a boot",
                ))
            };
        }

        if !matches!(self.main, MainProcess::Ready)
            || self.boot.file_owner().is_some()
            || self.stop_deadline.is_some()
            || self.mount_failure.is_some()
        {
            return Err(Error::conflict(
                "volumes must be mounted before application launch or file management",
            ));
        }

        match volumes::configure(layout) {
            Ok(mounted) => {
                self.volumes = Some(mounted);
                Ok(GuestResult::State {
                    state: GuestState::Ready,
                })
            }
            Err(failure) => {
                let failure = Arc::new(failure);
                self.main =
                    MainProcess::Failed(format!("volume mounting failed: {}", failure.report()));
                self.mount_failure = Some(Arc::clone(&failure));
                Err(mount_failure(&failure))
            }
        }
    }

    pub(crate) fn launch(&mut self, request_id: String, launch: Launch) -> Result<GuestResult> {
        if let Some(answer) = self.check_launch(&request_id, &launch)? {
            return Ok(answer);
        }

        validate_command(&launch.argv, &launch.env)?;
        launch.settings.validate()?;
        if !launch.workspaces.is_empty()
            && let Some(message) = self
                .mounts()?
                .required(&launch.workspaces, &launch.settings.user)?
        {
            return Ok(GuestResult::WorkspacesPending {
                version: VERSION,
                message,
            });
        }

        // The application starts with its credentials and secrets already in
        // place.
        if !(launch.identity.is_empty() && launch.secrets.is_empty()) {
            let owner = self.root.resolve(&launch.settings.user)?;
            self.start_deliveries(&launch.identity, &launch.secrets, &owner)?;
        }

        if let Some(message) = self.pending_deliveries() {
            return Ok(GuestResult::CredentialsPending { message });
        }

        // A durable sandbox's storage opens as it starts, so that its alarm
        // is delivered even before a request.
        if launch.env.contains_key(DURABLE_KEY_VARIABLE) {
            self.storage.start_alarms();
        }

        self.boot = BootMode::Application {
            launch: Some(Box::new(AcceptedLaunch {
                request_id,
                launch: launch.clone(),
            })),
        };
        self.main = match self.prepare(launch) {
            Ok(main) => main,
            Err(error) => MainProcess::Failed(error.report().to_string()),
        };
        self.advance_startup(Instant::now());
        Ok(self.state_result())
    }

    // Refuses a launch this boot cannot take, and answers a repeat of the
    // launch it already accepted with the current state.
    fn check_launch(&self, request_id: &str, launch: &Launch) -> Result<Option<GuestResult>> {
        if let Some(failure) = &self.mount_failure {
            return Err(mount_failure(failure));
        }

        if self.boot.is_management() {
            return Err(Error::invalid(
                "application launch is forbidden in a file-management boot",
            ));
        }

        if let Some(accepted) = self.boot.launch() {
            return if accepted.request_id == request_id && accepted.launch == *launch {
                Ok(Some(self.state_result()))
            } else {
                Err(Error::conflict(
                    "main application has already received a different launch request",
                ))
            };
        }

        if self.stop_deadline.is_some() {
            return Err(Error::conflict(
                "application launch is forbidden after stop",
            ));
        }
        Ok(None)
    }

    // Gives a pool's member to the claim that `request_id` names: its files and
    // credentials go in place, and commands that start from now on see its
    // environment.
    pub(crate) fn arm(
        &mut self,
        request_id: String,
        settings: claim::Settings,
    ) -> Result<GuestResult> {
        let MainProcess::Started { process, context } = &self.main else {
            return Err(Error::conflict("a claim requires a running application"));
        };
        if self.stop_deadline.is_some() || !process.is_running() {
            return Err(Error::conflict("a claim requires a running application"));
        }

        let (main, owner) = (process.pid, context.identity.clone());
        match &self.claim {
            Some(claim) if claim.request_id != request_id || claim.settings != settings => {
                return Err(Error::conflict("the sandbox belongs to another claim"));
            }
            Some(claim) if claim.armed => return Ok(GuestResult::Accepted),
            Some(_) => {}
            None => {
                settings.validate()?;
                if self.credentials.is_some() || self.secrets.is_some() || self.issued.is_some() {
                    return Err(Error::conflict(
                        "the sandbox has credentials of its own already",
                    ));
                }

                self.claim = Some(Claim {
                    request_id,
                    settings: settings.clone(),
                    armed: false,
                });
            }
        }

        self.start_deliveries(&settings.identity, &settings.secrets, &owner)?;
        if let Some(message) = self.pending_deliveries() {
            return Ok(GuestResult::CredentialsPending { message });
        }

        for (path, content) in &settings.files {
            self.root.write_file(path, content.as_bytes(), &owner)?;
        }

        let mut env = settings.environment;
        if let Some(secrets) = &self.secrets {
            env.extend(secrets.environment());
            secrets.started(main);
        }

        if let Some(issued) = &self.issued {
            env.extend(issued.environment());
        }

        if let MainProcess::Started { context, .. } = &mut self.main {
            context.env.extend(env);
        }

        if let Some(claim) = &mut self.claim {
            claim.armed = true;
        }
        Ok(GuestResult::Accepted)
    }

    fn pending_deliveries(&self) -> Option<String> {
        self.credentials
            .as_ref()
            .and_then(Renewal::pending)
            .or_else(|| self.secrets.as_ref().and_then(Secrets::pending))
            .or_else(|| self.issued.as_ref().and_then(Issued::pending))
    }

    // Starts the credential renewal, secret delivery, and credential issuing
    // that a launch or a claim asks for and that are not running yet.
    fn start_deliveries(
        &mut self,
        identity: &Delivery,
        secrets: &secrets::Delivery,
        owner: &Identity,
    ) -> Result<()> {
        let renews = !identity.is_empty() && self.credentials.is_none();
        let delivers = secrets.bindings().next().is_some() && self.secrets.is_none();
        let issues = !secrets.credentials.is_empty() && self.issued.is_none();
        if renews {
            self.credentials = Some(Renewal::start(
                self.transport.clone(),
                identity.clone(),
                owner,
            )?);
        }

        if delivers {
            self.secrets = Some(Secrets::start(
                self.transport.clone(),
                secrets.clone(),
                owner,
            )?);
        }

        if issues {
            self.issued = Some(Issued::start(
                self.transport.clone(),
                secrets.credentials.clone(),
                owner,
            )?);
        }
        Ok(())
    }

    // The application's context, with its credentials and secrets, before
    // its init steps run.
    fn prepare(&self, launch: Launch) -> Result<MainProcess> {
        let mut env = launch.env;
        if let Some(secrets) = &self.secrets {
            env.extend(secrets.environment());
        }

        if let Some(issued) = &self.issued {
            env.extend(issued.environment());
        }

        if self.secrets.is_some() || self.issued.is_some() {
            validate_command(&launch.argv, &env)?;
        }

        let context = LaunchContext {
            identity: self.root.resolve(&launch.settings.user)?,
            settings: launch.settings,
            env,
        };
        identity::remember_owner(&context.settings.user, &context.identity)?;
        Ok(MainProcess::Starting {
            argv: launch.argv,
            init: Init::new(context.settings.init.clone()),
            context: Box::new(context),
            sidecars_started: false,
            phase: Phase::Init,
        })
    }

    pub(crate) fn start_main(
        &mut self,
        argv: &[String],
        context: LaunchContext,
    ) -> Result<MainProcess> {
        let readiness = context
            .settings
            .readiness
            .as_ref()
            .map(Check::start)
            .transpose()?;
        let process = spawn(argv, &context, Some(Sink::application(&self.logs)))?;
        if let Some(secrets) = &self.secrets {
            secrets.started(process.pid);
        }

        self.readiness = readiness;
        self.liveness = None;
        self.unhealthy = false;
        Ok(MainProcess::Started {
            process,
            context: Box::new(context),
        })
    }

    pub(crate) fn exec_session(
        &mut self,
        request_id: String,
        argv: Vec<String>,
        overrides: ExecOverrides,
        options: Options,
        initial_size: Option<Size>,
    ) -> Result<GuestResult> {
        if self.execs.contains_key(&request_id) {
            return Err(Error::conflict(
                "exec request_id was already used for a noninteractive command",
            ));
        }

        if let Some(record) = self.sessions.get(&request_id) {
            return if record.argv == argv
                && record.overrides == overrides
                && record.options == options
            {
                Ok(GuestResult::ExecSession { version: VERSION })
            } else {
                Err(Error::conflict(
                    "exec request_id was already used with different command settings",
                ))
            };
        }

        if !self.make_exec_room() {
            return Err(Error::conflict(
                "exec history limit reached; every retained command is still running",
            ));
        }

        let mut active = 0;
        for record in self.sessions.values() {
            active += usize::from(record.session.active());
        }

        if active >= session::MAX_ACTIVE {
            return Err(Error::conflict("streaming exec concurrency limit reached"));
        }

        let context = self.exec_context(&argv, &overrides)?;
        let session = sessions::spawn(&argv, &context, options, initial_size)?;
        self.session_registry.insert(request_id.clone(), &session);
        self.sessions.insert(
            request_id,
            RetainedSession {
                argv,
                overrides,
                options,
                session,
            },
        );
        Ok(GuestResult::ExecSession { version: VERSION })
    }

    pub(crate) fn exec(
        &mut self,
        request_id: String,
        argv: Vec<String>,
        overrides: ExecOverrides,
    ) -> Result<GuestResult> {
        if self.sessions.contains_key(&request_id) {
            return Err(Error::conflict(
                "exec request_id was already used for a streaming command",
            ));
        }

        if let Some(record) = self.execs.get(&request_id) {
            return if record.argv == argv && record.overrides == overrides {
                Ok(GuestResult::Exec {
                    state: record.process.state(),
                })
            } else {
                Err(Error::conflict(
                    "exec request_id was already used with different arguments or process overrides",
                ))
            };
        }

        if self.stop_deadline.is_some() || self.main.running().is_none() {
            return Err(Error::conflict("exec requires a running application"));
        }

        if !self.make_exec_room() {
            return Err(Error::conflict(
                "exec history limit reached; every retained command is still running",
            ));
        }

        let context = self.exec_context(&argv, &overrides)?;
        let process = spawn(&argv, &context, None).map_err(|error| {
            Error::failure(error.category(), "exec launch failed").with_source(error)
        })?;
        self.execs.insert(
            request_id,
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

    // A long-lived sandbox runs far more commands than the agent retains, so
    // a finished command is forgotten to admit a new one; its request ID then
    // reports an unknown outcome instead of replaying.
    fn make_exec_room(&mut self) -> bool {
        if self.execs.len() + self.sessions.len() < MAX_EXECS {
            return true;
        }

        let exec = self
            .execs
            .iter()
            .find(|(_, record)| !matches!(record.process.state(), ExecState::Running))
            .map(|(id, _)| id.clone());
        if let Some(id) = exec {
            self.execs.remove(&id);
            return true;
        }

        let session = self
            .sessions
            .iter()
            .find(|(_, record)| !record.session.active())
            .map(|(id, _)| id.clone());
        if let Some(id) = session {
            self.sessions.remove(&id);
            self.session_registry.remove(&id);
            return true;
        }
        false
    }

    pub(crate) fn activity(&self) -> Result<GuestResult> {
        let busy = self.execs.values().any(|exec| exec.process.is_running())
            || self.sessions.values().any(|exec| exec.session.active())
            || self.wakefulness.held(Instant::now())
            || inbound::connected(LOOPBACK.port())?;
        Ok(GuestResult::Activity { busy })
    }

    pub(crate) fn exec_status(&self, exec_id: &str) -> GuestResult {
        GuestResult::Exec {
            state: match self.execs.get(exec_id) {
                Some(record) => record.process.state(),
                None => ExecState::Unknown,
            },
        }
    }

    // Runs the pre-stop hook, then signals the application, and kills what
    // is left once the grace is over.
    pub(crate) fn stop(&mut self, grace_ms: u64) -> Result<GuestResult> {
        if self.stop_deadline.is_some() {
            return Ok(GuestResult::Accepted);
        }

        self.stop_deadline =
            Some(Instant::now() + Duration::from_millis(grace_ms.min(MAX_STOP_GRACE_MS)));
        match &self.main {
            MainProcess::Started { process, context } if process.is_running() => {
                if context.settings.pre_stop.is_empty() {
                    return self.signal_application().map(|()| GuestResult::Accepted);
                }

                let hook = derive(
                    &self.root,
                    context,
                    &context.settings.pre_stop,
                    &ExecOverrides::default(),
                )
                .and_then(|hook_context| {
                    spawn(
                        &context.settings.pre_stop,
                        &hook_context,
                        Some(Sink::named(&self.logs, PRE_STOP)),
                    )
                });
                match hook {
                    Ok(hook) => self.pre_stop = Some(hook),
                    Err(error) => {
                        Sink::named(&self.logs, PRE_STOP)
                            .note(&format!("could not start: {}", reason::of(&error)));
                        self.signal_application()?;
                    }
                }
            }
            MainProcess::Starting { init, .. } => {
                init.kill();
                self.sidecars.stop(Signal::SIGKILL);
                self.main = MainProcess::Ready;
                self.exit = Exit::Acknowledged;
            }
            _ => self.exit = Exit::Acknowledged,
        }
        Ok(GuestResult::Accepted)
    }

    pub(crate) fn acknowledge_exit(&mut self) -> Result<GuestResult> {
        if !self.is_terminal() {
            return Err(Error::conflict(
                "application has no terminal result to acknowledge",
            ));
        }

        self.exit = Exit::Acknowledged;
        Ok(GuestResult::Accepted)
    }
}

fn mount_failure(failure: &Arc<Error>) -> Error {
    Error::failure(failure.category(), "volume mounting failed").with_source(Arc::clone(failure))
}
