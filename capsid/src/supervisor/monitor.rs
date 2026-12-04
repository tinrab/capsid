use std::{
    fs,
    io::{self, Read},
    ops::ControlFlow,
    path::{Path, PathBuf},
    sync::mpsc::{self, RecvTimeoutError, SyncSender},
    thread,
    time::{Duration, Instant},
};

use capsid_host::secret::LaunchEnvironment;
use capsid_model::{
    ObservedState, StartupStage,
    logs::{LogStream, RetainedLog},
    pool::Deadline,
    time::UnixMillis,
    versions,
};
use capsid_protocol::{ErrorReport, GuestAction, GuestResult, GuestState, reason};
use capsid_vmm::{Channel, Exit, Process, RuntimeConfig, label};

use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use super::{boot::{Attempt, instance_directory}, checkpoint::{self, CaptureFailure, CaptureIntent}, snapshot::{self, Failure, Use}, startup};
use crate::{bundle, netns::NetworkLease, pool::controller::DEADLINE_FILE, publication::TcpPorts};
use capsid_fault as fault;
use capsid_error::{Error, Result};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_GRACE: Duration = Duration::from_secs(2);
const MAX_STOP_GRACE: Duration = Duration::from_secs(30);
const GUEST_STOP_GRACE: Duration = Duration::from_secs(1);
const TERMINAL_GRACE: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(50);
const LOG_CATCH_UP: Duration = Duration::from_millis(200);
const MAX_LOG_PAGES_PER_POLL: usize = 32;
const LOG_FLUSH_INTERVAL: Duration = Duration::from_millis(200);
const MAX_MANAGEMENT_LIFETIME: Duration = Duration::from_secs(300);

pub(crate) fn supervise_files(
    attempt: &mut Attempt<'_>,
    child: &mut Process,
    expires_ms: u64,
) -> Result<()> {
    attempt.status.snapshot.runtime = ProcessState::Running {
        process: capsid_host::process_identity(child.id())?,
    };
    attempt.status.write()?;
    let startup_deadline = Instant::now() + STARTUP_TIMEOUT;
    let expiry = Instant::now()
        + Duration::from_millis(UnixMillis::now().until(expires_ms)).min(MAX_MANAGEMENT_LIFETIME);
    let config = attempt.config;
    let channel = Channel::of(attempt.state, &config.launch());
    let mut ready = false;
    let mut stopping = None;
    loop {
        if let Some(exit) = child.try_wait()? {
            if !matches!(
                attempt.status.snapshot.observed,
                ObservedState::Stopped { .. }
            ) {
                attempt.status.observe(ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("file-management guest exited: {exit}"),
                });
            }
            return Ok(());
        }

        if stopping.is_none()
            && (attempt.directory.stop().try_exists()? || Instant::now() >= expiry)
        {
            let _ = channel.request(
                config.attempt,
                label::MANAGEMENT_STOP,
                GuestAction::Stop { grace_ms: 0 },
            );
            stopping = Some(Instant::now() + STOP_GRACE);
        }

        if stopping.is_some_and(|deadline| Instant::now() >= deadline) {
            child.kill()?;
            child.wait()?;
            attempt
                .status
                .observe(ObservedState::Stopped { outcome: None });
            return Ok(());
        }

        if stopping.is_none() && !ready {
            ready = enable_file_management(&channel, config)?;
            if ready {
                attempt.status.observe(ObservedState::Running {
                    application_ready: false,
                    readiness: None,
                });
                attempt.status.write()?;
            } else if Instant::now() >= startup_deadline {
                return Err(Error::timed_out(
                    "file-management guest readiness deadline expired",
                ));
            }
        }

        if stopping.is_some() {
            attempt
                .status
                .observe(ObservedState::Stopped { outcome: None });
        }

        thread::sleep(POLL_INTERVAL);
    }
}

fn enable_file_management(channel: &Channel, config: &SupervisorConfig) -> Result<bool> {
    let hello = channel.request(config.attempt, label::MANAGEMENT_HELLO, GuestAction::Hello);
    if !matches!(
        hello,
        Ok(GuestResult::State {
            state: GuestState::Ready,
        })
    ) {
        return Ok(false);
    }

    configure_volumes(channel, config)?;
    match channel.request(
        config.attempt,
        label::MANAGEMENT_ENABLE,
        GuestAction::ManageFiles {
            user: config.spec.process.user.clone(),
        },
    )? {
        GuestResult::State {
            state: GuestState::FilesReady,
        } => Ok(true),
        result => Err(Error::internal(format!(
            "could not enable file management: {result:?}"
        ))),
    }
}

pub(crate) struct Monitor<'a, 'b> {
    attempt: &'a mut Attempt<'b>,
    root: &'a Path,
    child: &'a mut Process,
    publications: &'a mut TcpPorts,
    network: Option<&'a mut NetworkLease>,
    launch_environment: Option<LaunchEnvironment>,
    channel: Channel,
    persisted_snapshot: Snapshot,
    persisted_log_end: Option<u64>,
    logs: RetainedLog,
    pool_deadline: Option<Deadline>,
    startup_deadline: Instant,
    lifetime_deadline: Option<Instant>,
    stop_deadline: Option<Instant>,
    terminal_deadline: Option<Instant>,
    stop_sent: bool,
    application_attempted: bool,
    launched: bool,
    workspace_capable: bool,
    workspace_blocked: Option<String>,
}

impl<'a, 'b> Monitor<'a, 'b> {
    pub(crate) fn create(
        attempt: &'a mut Attempt<'b>,
        root: &'a Path,
        child: &'a mut Process,
        publications: &'a mut TcpPorts,
        network: Option<&'a mut NetworkLease>,
        launch_environment: Option<LaunchEnvironment>,
    ) -> Result<Self> {
        let config = attempt.config;
        let channel = Channel::of(attempt.state, &config.launch());
        let persisted_snapshot = attempt.status.snapshot.clone();
        Ok(Self {
            attempt,
            root,
            child,
            publications,
            network,
            launch_environment,
            channel,
            persisted_snapshot,
            persisted_log_end: None,
            logs: RetainedLog::default(),
            pool_deadline: None,
            startup_deadline: Instant::now() + STARTUP_TIMEOUT,
            lifetime_deadline: config
                .spec
                .lifetime_ms
                .map(|lifetime| Instant::now() + Duration::from_millis(lifetime)),
            stop_deadline: None,
            terminal_deadline: None,
            stop_sent: false,
            application_attempted: config.restore.is_some(),
            launched: false,
            workspace_capable: config.startup_workspaces.is_empty(),
            workspace_blocked: None,
        })
    }

    pub(crate) fn run(mut self) -> Result<()> {
        let identity = match capsid_host::process_identity(self.child.id()) {
            Ok(identity) => identity,
            Err(error) => {
                if let Some(status) = self.child.try_wait()? {
                    self.observe(ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Boot,
                        reason: format!("VMM exited before guest startup: {status}"),
                    });
                    return Ok(());
                }
                return Err(error.into());
            }
        };
        self.attempt.status.snapshot.runtime = ProcessState::Running { process: identity };
        startup::record(
            self.attempt.directory,
            self.attempt.id(),
            startup::Boundary::VmmStarted,
        )?;
        self.attempt.status.publish(self.publications)?;
        self.persisted_snapshot = self.attempt.status.snapshot.clone();
        while self.poll()?.is_continue() {
            thread::sleep(POLL_INTERVAL);
        }
        Ok(())
    }

    fn observed(&self) -> &ObservedState {
        &self.attempt.status.snapshot.observed
    }

    fn observe(&mut self, observed: ObservedState) {
        self.attempt.status.observe(observed);
    }

    fn poll(&mut self) -> Result<ControlFlow<()>> {
        let lease_limit = self.lease_limit()?;
        if self.launched
            && self.stop_deadline.is_none()
            && self.attempt.directory.checkpoint_intent().try_exists()?
            && self.checkpoint()?.is_break()
        {
            return Ok(ControlFlow::Break(()));
        }

        if let Some(network) = &mut self.network {
            network.check()?;
        }

        self.publications.check()?;
        if !matches!(
            self.observed(),
            ObservedState::Pending { .. } | ObservedState::Running { .. }
        ) {
            self.publications.disable();
        }

        if let Some(status) = self.child.try_wait()? {
            self.runtime_exited(&status);
            return Ok(ControlFlow::Break(()));
        }

        self.read_stop_intent()?;
        // An expired lifetime stops the attempt as `capsid stop` would.
        if self
            .lifetime_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            self.stop_deadline
                .get_or_insert_with(|| Instant::now() + STOP_GRACE);
        }

        if self
            .stop_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            let outcome = match self.observed() {
                ObservedState::Stopped { outcome } => *outcome,
                _ => None,
            };
            return self.kill(ObservedState::Stopped { outcome });
        }

        let limit = [
            lease_limit,
            self.lifetime_deadline,
            self.stop_deadline,
            self.terminal_deadline,
            (!self.launched).then_some(self.startup_deadline),
        ]
        .into_iter()
        .flatten()
        .min();
        if self.stop_deadline.is_some() && !self.stop_sent {
            let grace_ms = GUEST_STOP_GRACE.as_millis() as u64;
            self.stop_sent = self
                .request(limit, label::STOP, GuestAction::Stop { grace_ms })
                .is_ok();
        }

        if let Ok(GuestResult::State { state }) =
            self.request(limit, label::STATUS, GuestAction::Status)
            && self.observe_guest(state, limit)?.is_break()
        {
            return Ok(ControlFlow::Break(()));
        }

        if !self.launched
            && Instant::now() >= self.startup_deadline
            && self.terminal_deadline.is_none()
        {
            return self.startup_expired();
        }

        if self
            .terminal_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(()))
    }

    fn request(
        &self,
        limit: Option<Instant>,
        id: &str,
        action: GuestAction,
    ) -> Result<GuestResult> {
        let timeout = limit
            .map_or(REQUEST_TIMEOUT, |limit| {
                limit.saturating_duration_since(Instant::now())
            })
            .min(REQUEST_TIMEOUT);
        Ok(self
            .channel
            .request_timeout(self.attempt.id(), id, action, timeout)?)
    }

    fn kill(&mut self, observed: ObservedState) -> Result<ControlFlow<()>> {
        self.child.kill()?;
        self.child.wait()?;
        self.observe(observed);
        Ok(ControlFlow::Break(()))
    }

    fn lease_limit(&mut self) -> Result<Option<Instant>> {
        if self.pool_deadline.is_none() {
            self.pool_deadline = self.read_pool_deadline()?;
        }

        let Some(accepted) = &self.pool_deadline else {
            return Ok(None);
        };
        let deadline = &accepted.selection.deadline;
        let now = capsid_host::boot_time()?;
        let same_boot = deadline.boot_id == now.boot_id;
        let remaining = if same_boot {
            deadline.ms.saturating_sub(now.ms)
        } else {
            0
        };
        if !same_boot || deadline.reached_by(&now) {
            self.publications.disable();
            self.stop_deadline.get_or_insert_with(Instant::now);
        }
        Ok(Some(Instant::now() + Duration::from_millis(remaining)))
    }

    fn read_pool_deadline(&self) -> Result<Option<Deadline>> {
        let path = self.attempt.directory.join(DEADLINE_FILE);
        if !path.try_exists()? {
            return Ok(None);
        }

        let accepted: Deadline = capsid_host::read_json(&path)?;
        let config = self.attempt.config;
        if accepted.version != versions::STATE_RECORD
            || accepted.selection.attempt != config.attempt
            || accepted.selection.instance != config.instance
        {
            return Err(Error::internal("invalid pool lease deadline owner"));
        }
        Ok(Some(accepted))
    }

    fn checkpoint(&mut self) -> Result<ControlFlow<()>> {
        let intent: CaptureIntent =
            capsid_host::read_json(&self.attempt.directory.checkpoint_intent())?;
        self.publications.close();
        self.observe(ObservedState::Running {
            application_ready: false,
            readiness: None,
        });
        self.attempt.status.write()?;
        let state = self.attempt.state;
        let id = self.attempt.id();
        fault::point(state, "session_before_capture", id)?;
        match checkpoint::capture(state, self.attempt.config, self.root, &intent) {
            Ok(_) => {
                fault::point(state, "session_after_publish", id)?;
                self.child.kill()?;
                self.child.wait()?;
                fault::point(state, "session_after_vmm_exit", id)?;
                self.observe(ObservedState::Stopped { outcome: None });
                Ok(ControlFlow::Break(()))
            }
            Err(error) => {
                self.capture_failed(&intent, error)?;
                Ok(ControlFlow::Continue(()))
            }
        }
    }

    fn capture_failed(&mut self, intent: &CaptureIntent, error: Error) -> Result<()> {
        let state = self.attempt.state;
        let config = self.attempt.config;
        let directory = self.attempt.directory;
        let published = checkpoint::directory(state, intent.id)
            .join("manifest.json")
            .try_exists()?;
        let resumed = !published && checkpoint::cancel_capture(config, self.root, intent).is_ok();
        capsid_host::atomic_json(
            &directory.checkpoint_failure(),
            &CaptureFailure {
                version: versions::STATE_RECORD,
                checkpoint: intent.id,
                source_resumed: resumed,
                error: reason::of(&error),
            },
        )?;
        fs::rename(
            directory.checkpoint_intent(),
            directory.checkpoint_handled(),
        )?;
        if !resumed {
            return Err(error);
        }

        let stage = self.root.join("checkpoint-stage");
        if stage.try_exists()? {
            fs::remove_dir_all(stage)?;
        }

        *self.publications = TcpPorts::bind(config.host_ports())?;
        self.publications
            .start(self.channel.clone(), config.attempt)?;
        Ok(())
    }

    fn runtime_exited(&mut self, status: &Exit) {
        if matches!(
            self.observed(),
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            return;
        }

        let observed = if self.application_attempted {
            ObservedState::Unknown {
                reason: format!("VMM exited with {status} without a confirmed application result"),
            }
        } else {
            ObservedState::Failed {
                code: None,
                stage: StartupStage::Boot,
                reason: format!("VMM exited during guest startup: {status}"),
            }
        };
        self.observe(observed);
    }

    fn read_stop_intent(&mut self) -> Result<()> {
        if self.stop_deadline.is_some() || !self.attempt.stop_requested() {
            return Ok(());
        }

        self.publications.disable();
        let intent: StopIntent = capsid_host::read_json(&self.attempt.directory.stop())?;
        let elapsed = UnixMillis::now().since(intent.requested_ms);
        let remaining = Duration::from_millis(intent.grace_ms)
            .min(MAX_STOP_GRACE)
            .saturating_sub(Duration::from_millis(elapsed));
        self.stop_deadline = Some(Instant::now() + remaining);
        Ok(())
    }

    fn observe_guest(
        &mut self,
        state: GuestState,
        limit: Option<Instant>,
    ) -> Result<ControlFlow<()>> {
        if self.apply_guest_state(state)?.is_break() || self.launch(limit)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }

        if self.launched {
            self.launch_environment.take();
        }

        let caught_up = self.collect_logs(limit)?;
        self.persist()?;
        // The exit result and final available output are durable before ACK.
        if self.terminal_deadline.is_some() && caught_up {
            let _ = self.request(limit, label::EXIT_ACK, GuestAction::AckExit);
        }
        Ok(ControlFlow::Continue(()))
    }

    fn apply_guest_state(&mut self, state: GuestState) -> Result<ControlFlow<()>> {
        match state {
            GuestState::Ready if !self.application_attempted => return self.guest_ready(),
            GuestState::Ready if self.launched => {
                self.observe(ObservedState::Unknown {
                    reason: "guest lost its application state during the same boot".to_owned(),
                });
                return Ok(ControlFlow::Break(()));
            }
            GuestState::Ready => {}
            GuestState::FilesReady => {
                return Err(Error::internal(
                    "application boot unexpectedly entered management mode",
                ));
            }
            GuestState::Running {
                application_ready,
                readiness,
                ..
            } => {
                self.launched = true;
                self.observe(ObservedState::Running {
                    application_ready,
                    readiness,
                });
            }
            GuestState::Exited { outcome } => {
                self.observe(ObservedState::Stopped {
                    outcome: Some(outcome),
                });
                self.terminal_deadline
                    .get_or_insert(Instant::now() + TERMINAL_GRACE);
            }
            GuestState::LaunchFailed { message } => {
                return self.kill(ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Application,
                    reason: message,
                });
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn guest_ready(&mut self) -> Result<ControlFlow<()>> {
        let config = self.attempt.config;
        startup::record(
            self.attempt.directory,
            config.attempt,
            startup::Boundary::ManagementReady,
        )?;
        if self.capture_snapshot()?.is_break() {
            return Ok(ControlFlow::Break(()));
        }

        if let Err(error) = configure_volumes(&self.channel, config)
            .and_then(|()| stage_bundles(&self.channel, config, self.attempt.state))
        {
            return self.kill(ObservedState::Failed {
                code: None,
                stage: StartupStage::Application,
                reason: reason::of(&error),
            });
        }

        let stage = if config.startup_workspaces.is_empty() {
            StartupStage::Application
        } else {
            StartupStage::Workspaces
        };
        self.observe(ObservedState::Pending {
            stage,
            reason: None,
        });
        self.attempt.status.publish(self.publications)?;
        self.persisted_snapshot
            .clone_from(&self.attempt.status.snapshot);
        self.application_attempted = true;
        Ok(ControlFlow::Continue(()))
    }

    // The first cold boot of a guest shape captures it before anything about
    // this instance (volumes, bundles, environment, the program) reaches it.
    fn capture_snapshot(&mut self) -> Result<ControlFlow<()>> {
        let (state, config, directory) = (
            self.attempt.state,
            self.attempt.config,
            self.attempt.directory,
        );
        let Some(plan) = self.attempt.snapshot.as_mut().filter(|plan| plan.capture) else {
            return Ok(ControlFlow::Continue(()));
        };
        plan.capture = false;
        let disk = instance_directory(state, config).join("private.ext4");
        let used = match snapshot::capture(state, config, plan, self.root, &disk) {
            Ok(true) => Use::Captured {
                key: snapshot::key(plan).clone(),
            },
            Ok(false) => return Ok(ControlFlow::Continue(())),
            Err(Failure::Skipped(error)) => Use::CaptureFailed {
                reason: reason::of(&error),
            },
            Err(Failure::Fatal(error)) => {
                let reason = reason::truncate(&format!("snapshot capture: {}", error.report()));
                startup::snapshot(
                    directory,
                    config.attempt,
                    Use::CaptureFailed {
                        reason: reason.clone(),
                    },
                )?;
                return self.kill(ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason,
                });
            }
        };
        startup::snapshot(directory, config.attempt, used)?;
        Ok(ControlFlow::Continue(()))
    }

    fn launch(&mut self, limit: Option<Instant>) -> Result<ControlFlow<()>> {
        if !self.application_attempted
            || self.launched
            || !matches!(self.observed(), ObservedState::Pending { .. })
            || self.stop_deadline.is_some()
        {
            return Ok(ControlFlow::Continue(()));
        }

        if !self.workspace_capable {
            self.workspace_capable = matches!(
                self.request(
                    limit,
                    label::WORKSPACE_CAPABILITIES,
                    GuestAction::Capabilities
                ),
                Ok(GuestResult::Capabilities {
                    workspace_mounts: true
                })
            );
            if !self.workspace_capable {
                return self.kill(ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Workspaces,
                    reason: "guest does not support required workspace startup mounts".into(),
                });
            }
        }

        let config = self.attempt.config;
        let env = self
            .launch_environment
            .as_ref()
            .map_or(&config.spec.environment, |environment| environment.expose())
            .clone();
        let action = GuestAction::Launch {
            workspaces: config.startup_workspaces.clone(),
            argv: config.spec.argv.clone(),
            env,
            settings: config.spec.process.clone(),
        };
        match self.request(limit, label::MAIN_LAUNCH, action) {
            Ok(GuestResult::WorkspacesPending { version, message })
                if version == capsid_protocol::VERSION =>
            {
                self.workspace_blocked = Some(message);
                self.observe(ObservedState::Pending {
                    stage: StartupStage::Workspaces,
                    reason: None,
                });
            }
            Ok(GuestResult::State {
                state:
                    GuestState::Running {
                        application_ready,
                        readiness,
                        ..
                    },
            }) => {
                self.launched = true;
                self.observe(ObservedState::Running {
                    application_ready,
                    readiness,
                });
            }
            Ok(GuestResult::State {
                state: GuestState::LaunchFailed { message },
            }) => {
                return self.kill(ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Application,
                    reason: message,
                });
            }
            _ => {}
        }
        Ok(ControlFlow::Continue(()))
    }

    fn collect_logs(&mut self, limit: Option<Instant>) -> Result<bool> {
        let log_deadline = Instant::now() + LOG_CATCH_UP;
        for _ in 0..MAX_LOG_PAGES_PER_POLL {
            if Instant::now() >= log_deadline
                || (self.stop_deadline.is_none() && self.attempt.stop_requested())
            {
                break;
            }

            let limit = limit.map_or(log_deadline, |limit| limit.min(log_deadline));
            match self.channel.request_timeout(
                self.attempt.id(),
                label::LOGS,
                GuestAction::Logs {
                    offset: self.logs.end,
                },
                limit.saturating_duration_since(Instant::now()),
            ) {
                Ok(GuestResult::Logs {
                    offset,
                    next_offset,
                    bytes,
                    ..
                }) if offset.checked_add(bytes.len() as u64) == Some(next_offset) => {
                    if bytes.is_empty() {
                        return Ok(true);
                    }

                    self.logs.append(offset, &bytes)?;
                }
                _ => break,
            }
        }
        Ok(false)
    }

    fn persist(&mut self) -> Result<()> {
        // Quiet polls need no disk allocation. Only advance these cursors
        // after durable publication; changed output and exit facts still
        // have to reach storage before acknowledging the guest.
        if self.persisted_log_end != Some(self.logs.end) {
            capsid_host::atomic_json(
                &self
                    .attempt
                    .directory
                    .join(LogStream::Application.file_name()),
                &self.logs,
            )?;
            self.persisted_log_end = Some(self.logs.end);
        }

        if self.attempt.status.snapshot != self.persisted_snapshot {
            self.attempt.status.publish(self.publications)?;
            self.persisted_snapshot
                .clone_from(&self.attempt.status.snapshot);
        }
        Ok(())
    }

    fn startup_expired(&mut self) -> Result<ControlFlow<()>> {
        let observed = if let Some(reason) = self.workspace_blocked.take() {
            ObservedState::Failed {
                code: None,
                stage: StartupStage::Workspaces,
                reason: format!("required workspace startup deadline expired: {reason}"),
            }
        } else if self.application_attempted {
            ObservedState::Unknown {
                reason: "application launch response was not confirmed before startup deadline"
                    .to_owned(),
            }
        } else {
            ObservedState::Failed {
                code: None,
                stage: StartupStage::Boot,
                reason: "guest readiness deadline expired".to_owned(),
            }
        };
        self.kill(observed)
    }
}

pub(crate) fn capture(
    stdout: impl Read + Send + 'static,
    stderr: impl Read + Send + 'static,
    path: PathBuf,
) -> thread::JoinHandle<Result<()>> {
    thread::spawn(move || {
        let (sender, receiver) = mpsc::sync_channel(8);
        let stdout = pipe(stdout, sender.clone());
        let stderr = pipe(stderr, sender);
        let mut log = RetainedLog::default();
        let mut last_flush = Instant::now();
        let mut dirty = false;
        loop {
            match receiver.recv_timeout(LOG_FLUSH_INTERVAL) {
                Ok(bytes) => {
                    log.append(log.end, &bytes)?;
                    dirty = true;
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if dirty && last_flush.elapsed() >= LOG_FLUSH_INTERVAL {
                capsid_host::atomic_json(&path, &log)?;
                last_flush = Instant::now();
                dirty = false;
            }
        }

        stdout
            .join()
            .map_err(|_| Error::internal("serial stdout reader panicked"))??;
        stderr
            .join()
            .map_err(|_| Error::internal("serial stderr reader panicked"))??;
        Ok(capsid_host::atomic_json(&path, &log)?)
    })
}

pub(crate) fn pipe(
    mut reader: impl Read + Send + 'static,
    sender: SyncSender<Vec<u8>>,
) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || {
        let mut bytes = [0; 4096];
        loop {
            match reader.read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(count) => {
                    if sender.send(bytes[..count].to_vec()).is_err() {
                        return Ok(());
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    })
}

// Bundles arrive before launch, so the application starts with its code.
fn stage_bundles(channel: &Channel, config: &SupervisorConfig, state: &Path) -> Result<()> {
    if config.spec.bundles.is_empty() {
        return Ok(());
    }

    match channel.request(
        config.attempt,
        label::BUNDLE_STAGING,
        GuestAction::StageFiles {
            user: config.spec.process.user.clone(),
        },
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => {}
        GuestResult::Error { message } => return Err(Error::internal(message)),
        _ => {
            return Err(Error::internal(
                "unexpected guest file staging acknowledgement",
            ));
        }
    }

    for mount in &config.spec.bundles {
        bundle::deliver(channel, config.attempt, state, mount)?;
    }
    Ok(())
}

fn configure_volumes(channel: &Channel, config: &SupervisorConfig) -> Result<()> {
    // Docker mounts a container's volumes itself.
    if config.spec.mounts.is_empty() || matches!(config.runtime, RuntimeConfig::Docker(_)) {
        return Ok(());
    }

    let mounts = config
        .spec
        .mounts
        .iter()
        .enumerate()
        .map(|(index, mount)| {
            Ok(capsid_protocol::volume::Mount {
                device: u8::try_from(index)?,
                target: mount.target.clone(),
                read_only: mount.read_only,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    match channel.request(
        config.attempt,
        label::VOLUME_MOUNTS,
        GuestAction::MountVolumes { mounts },
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => Ok(()),
        GuestResult::Error { message } => Err(Error::internal(message)),
        _ => Err(Error::internal(
            "unexpected guest volume mount acknowledgement",
        )),
    }
}
