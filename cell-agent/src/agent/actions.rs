use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use cell_guest::{Error, Result};
use cell_protocol::{
    ErrorReport, ExecOverrides, ExecState, GuestResult, GuestState, VERSION, path,
    session::{self, Options, Size},
    volume,
    workspace::{self, Mount},
};
use nix::sys::signal::{Signal, killpg};

use super::{
    AcceptedLaunch, Agent, BootMode, Launch, MainProcess, ManagementOwner, RetainedExec,
    RetainedSession,
};
use crate::{
    identity,
    process::{LaunchContext, spawn, validate_command},
    readiness::Monitor,
    sessions, volumes,
};

const MAX_EXECS: usize = 256;

const MAX_STOP_GRACE: Duration = Duration::from_secs(30);

impl Agent {
    fn mounts(&self) -> Result<&crate::workspaces::Mounts> {
        self.workspaces
            .as_ref()
            .ok_or(Error::Rejected("guest runtime has no workspace client"))
    }

    fn mounts_mut(&mut self) -> Result<&mut crate::workspaces::Mounts> {
        self.workspaces
            .as_mut()
            .ok_or(Error::Rejected("guest runtime has no workspace client"))
    }

    pub(crate) fn mount_workspace(&mut self, binding: Mount) -> Result<GuestResult> {
        if self.boot.is_management()
            || self.stop_deadline.is_some()
            || !matches!(
                self.state()?,
                GuestState::Ready | GuestState::Running { .. }
            )
        {
            return Err(Error::Rejected(
                "workspace mounts require an active application boot",
            ));
        }

        let identity = self.root.resolve(&binding.user)?;
        let attempt = self.attempt.clone();
        let status = self.mounts_mut()?.mount(binding, &attempt, &identity)?;
        Ok(GuestResult::WorkspaceMount {
            version: VERSION,
            status,
        })
    }

    pub(crate) fn workspace_status(&self, grant: &str) -> Result<GuestResult> {
        Ok(GuestResult::WorkspaceMount {
            version: VERSION,
            status: self.mounts()?.status(grant)?,
        })
    }

    pub(crate) fn unmount_workspace(&mut self, grant: &str, force: bool) -> Result<GuestResult> {
        Ok(GuestResult::WorkspaceMount {
            version: VERSION,
            status: self.mounts_mut()?.unmount(grant, force)?,
        })
    }

    pub(crate) fn manage_files(&mut self, user: String) -> Result<GuestResult> {
        if let Some(message) = &self.mount_failure {
            return Err(Error::Failed(message.clone()));
        }

        if !self.boot.is_management() || self.stop_deadline.is_some() {
            return Err(Error::Rejected(
                "file management requires a dedicated active management boot",
            ));
        }

        if self
            .boot
            .file_owner()
            .is_some_and(|record| record.user != user)
        {
            return Err(Error::Rejected(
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

    pub(crate) fn mount_volumes(&mut self, mounts: Vec<volume::Mount>) -> Result<GuestResult> {
        if self.workspaces.is_some()
            && mounts
                .iter()
                .any(|mount| path::overlap(&mount.target, workspace::GUEST_ROOT))
        {
            return Err(Error::Rejected(
                "block volume target overlaps the reserved workspace tree",
            ));
        }

        if let Some(old) = &self.volumes {
            return if old.bindings == mounts {
                self.state_result()
            } else {
                Err(Error::Rejected(
                    "volume bindings are immutable within a boot",
                ))
            };
        }

        if !matches!(self.main, MainProcess::Ready)
            || self.boot.file_owner().is_some()
            || self.stop_deadline.is_some()
            || self.mount_failure.is_some()
        {
            return Err(Error::Rejected(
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
                Err(Error::Failed(message))
            }
        }
    }

    pub(crate) fn launch(&mut self, request_id: String, launch: Launch) -> Result<GuestResult> {
        if let Some(message) = &self.mount_failure {
            return Err(Error::Failed(message.clone()));
        }

        if self.boot.is_management() {
            return Err(Error::Rejected(
                "application launch is forbidden in a file-management boot",
            ));
        }

        if let Some(accepted) = self.boot.launch() {
            return if accepted.request_id == request_id && accepted.launch == launch {
                self.state_result()
            } else {
                Err(Error::Rejected(
                    "main application has already received a different launch request",
                ))
            };
        }

        if self.stop_deadline.is_some() {
            return Err(Error::Rejected(
                "application launch is forbidden after stop",
            ));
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

        self.boot = BootMode::Application {
            launch: Some(AcceptedLaunch {
                request_id,
                launch: launch.clone(),
            }),
        };
        self.main = match self.start_main(launch) {
            Ok(main) => main,
            Err(error) => MainProcess::Failed(error.report().to_string()),
        };
        self.state_result()
    }

    fn start_main(&mut self, launch: Launch) -> Result<MainProcess> {
        let context = LaunchContext {
            identity: self.root.resolve(&launch.settings.user)?,
            settings: launch.settings,
            env: launch.env,
        };
        identity::remember_owner(&context.settings.user, &context.identity)?;
        let monitor = context
            .settings
            .readiness
            .as_ref()
            .map(Monitor::start)
            .transpose()?
            .flatten();
        let process = spawn(&launch.argv, &context, Some(Arc::clone(&self.logs)))?;
        self.readiness = monitor;
        Ok(MainProcess::Started { process, context })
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
            return Err(Error::Rejected(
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
                Err(Error::Rejected(
                    "exec request_id was already used with different command settings",
                ))
            };
        }

        if self.execs.len() + self.sessions.len() >= MAX_EXECS {
            return Err(Error::Rejected("exec history limit reached for this boot"));
        }

        let mut active = 0;
        for record in self.sessions.values() {
            active += usize::from(record.session.active()?);
        }

        if active >= session::MAX_ACTIVE {
            return Err(Error::Rejected("streaming exec concurrency limit reached"));
        }

        let context = self.exec_context(&argv, &overrides)?;
        let mut registry = cell_guest::lock(&self.session_registry, "session registry")?;
        let session = sessions::spawn(&argv, &context, options, initial_size)?;
        registry.insert(request_id.clone(), session.shared());
        drop(registry);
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
            return Err(Error::Rejected(
                "exec request_id was already used for a streaming command",
            ));
        }

        if let Some(record) = self.execs.get(&request_id) {
            return if record.argv == argv && record.overrides == overrides {
                Ok(GuestResult::Exec {
                    state: record.process.state()?,
                })
            } else {
                Err(Error::Rejected(
                    "exec request_id was already used with different arguments or process overrides",
                ))
            };
        }

        if self.stop_deadline.is_some() || self.main.running().is_none() {
            return Err(Error::Rejected("exec requires a running application"));
        }

        if self.execs.len() + self.sessions.len() >= MAX_EXECS {
            return Err(Error::Rejected(
                "exec history limit reached for this boot; entries cannot be evicted safely",
            ));
        }

        let context = self.exec_context(&argv, &overrides)?;
        let process = spawn(&argv, &context, None)
            .map_err(|error| Error::Failed(format!("exec launch failed: {}", error.report())))?;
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

    pub(crate) fn exec_status(&self, exec_id: &str) -> Result<GuestResult> {
        Ok(GuestResult::Exec {
            state: match self.execs.get(exec_id) {
                Some(record) => record.process.state()?,
                None => ExecState::Unknown,
            },
        })
    }

    pub(crate) fn stop(&mut self, grace_ms: u64) -> Result<GuestResult> {
        if self.stop_deadline.is_some() {
            return Ok(GuestResult::Accepted);
        }

        self.stop_deadline =
            Some(Instant::now() + Duration::from_millis(grace_ms).min(MAX_STOP_GRACE));
        match &self.main {
            MainProcess::Started { process, context } => {
                if process.is_running() {
                    let signal = Signal::try_from(context.settings.stop_signal.number())?;
                    let _ = killpg(process.pid, signal);
                }
            }
            _ => self.exit_acknowledged = true,
        }
        Ok(GuestResult::Accepted)
    }

    pub(crate) fn acknowledge_exit(&mut self) -> Result<GuestResult> {
        if !self.is_terminal()? {
            return Err(Error::Rejected(
                "application has no terminal result to acknowledge",
            ));
        }

        self.exit_acknowledged = true;
        Ok(GuestResult::Accepted)
    }
}
