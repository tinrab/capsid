use std::{
    fs,
    ops::ControlFlow,
    path::Path,
    thread,
    time::{Duration, Instant},
};

use capsid_attempt::{ProcessState, Snapshot, StopIntent};
use capsid_checkpoint::{self as checkpoint, CaptureFailure, CaptureIntent};
use capsid_core::{ErrorReport, IgnoreNotFound};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::secret::LaunchEnvironment;
use capsid_model::{
    ObservedState, StartupStage,
    logs::{LogStream, RetainedLog},
    pool::Deadline,
    time::UnixMillis,
    versions,
};
use capsid_network::NetworkLease;
use capsid_protocol::{
    GuestAction, GuestResult, GuestState,
    lifecycle::{MAX_STOP_GRACE_MS, Phase},
    reason,
};
use capsid_publication::TcpPorts;
use capsid_runtime::{Channel, Exit, Process, firecracker::CHECKPOINT_STAGE, label};
use capsid_transfer::MANIFEST;

use crate::{
    boot::Attempt,
    guest::{configure_volumes, stage_bundles},
    snapshot::{self, Failure, Use},
    startup,
};

pub(crate) const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) const STOP_GRACE: Duration = Duration::from_secs(2);

// The guest kills its processes when the stop grace ends, and the supervisor
// kills the runtime this long after, so that the guest can report how the
// application ended.
const STOP_MARGIN: Duration = Duration::from_secs(1);

const TERMINAL_GRACE: Duration = Duration::from_secs(5);

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(50);

const LOG_CATCH_UP: Duration = Duration::from_millis(200);

const MAX_LOG_PAGES_PER_POLL: usize = 32;

// The instants that end the waits in `Monitor::poll`.
struct Deadlines {
    startup: Instant,
    lifetime: Option<Instant>,
    stop: Option<Instant>,
    terminal: Option<Instant>,
}

impl Deadlines {
    // The earliest of them that applies, which bounds a guest request.
    fn min(&self, lease: Option<Instant>, launched: bool) -> Option<Instant> {
        [
            lease,
            self.lifetime,
            self.stop,
            self.terminal,
            (!launched).then_some(self.startup),
        ]
        .into_iter()
        .flatten()
        .min()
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
    deadlines: Deadlines,
    stop_sent: bool,
    application_attempted: bool,
    // The guest accepted the launch and runs its init steps or sidecars;
    // the startup deadline no longer applies.
    accepted: bool,
    launched: bool,
    workspace_capable: bool,
    // What the guest's launch waits for, and why.
    launch_blocked: Option<(StartupStage, String)>,
}

impl<'a, 'b> Monitor<'a, 'b> {
    pub(crate) fn new(
        attempt: &'a mut Attempt<'b>,
        root: &'a Path,
        child: &'a mut Process,
        publications: &'a mut TcpPorts,
        network: Option<&'a mut NetworkLease>,
        launch_environment: Option<LaunchEnvironment>,
    ) -> Self {
        let config = attempt.config;
        let channel = Channel::of(attempt.state, &config.launch());
        let persisted_snapshot = attempt.status.snapshot.clone();
        Self {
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
            deadlines: Deadlines {
                startup: Instant::now() + STARTUP_TIMEOUT,
                lifetime: config
                    .spec
                    .lifetime_ms
                    .map(|lifetime| Instant::now() + Duration::from_millis(lifetime)),
                stop: None,
                terminal: None,
            },
            stop_sent: false,
            application_attempted: config.restore.is_some(),
            accepted: false,
            launched: false,
            workspace_capable: config.startup_workspaces.is_empty(),
            launch_blocked: None,
        }
    }

    pub(crate) fn run(mut self) -> Result<()> {
        let identity = match capsid_host::process_identity(self.child.id()) {
            Ok(identity) => identity,
            Err(error) => {
                if let Some(status) = self.child.try_wait()? {
                    self.observe(ObservedState::Failed {
                        category: None,
                        stage: StartupStage::Boot,
                        reason: reason::truncate(&format!(
                            "runtime exited before guest startup: {status}"
                        )),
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
            startup::Boundary::RuntimeStarted,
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
            && self.deadlines.stop.is_none()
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
            .deadlines
            .lifetime
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            let grace = Duration::from_millis(self.attempt.config.spec.process.stop_grace_ms);
            self.deadlines
                .stop
                .get_or_insert_with(|| Instant::now() + grace + STOP_MARGIN);
        }

        if self
            .deadlines
            .stop
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            let outcome = match self.observed() {
                ObservedState::Stopped { outcome } => *outcome,
                _ => None,
            };
            return self.kill(ObservedState::Stopped { outcome });
        }

        let started = self.launched || self.accepted;
        let limit = self.deadlines.min(lease_limit, started);
        if let Some(deadline) = self.deadlines.stop
            && !self.stop_sent
        {
            let grace = deadline
                .saturating_duration_since(Instant::now())
                .saturating_sub(STOP_MARGIN);
            let grace_ms = capsid_core::millis(grace);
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

        if !started && Instant::now() >= self.deadlines.startup && self.deadlines.terminal.is_none()
        {
            return self.startup_expired();
        }

        if self
            .deadlines
            .terminal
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
        let remaining = accepted
            .selection
            .expires_at
            .duration_since(UnixMillis::now());
        if remaining.is_zero() {
            self.publications.disable();
            self.deadlines.stop.get_or_insert_with(Instant::now);
        }
        Ok(Some(Instant::now() + remaining))
    }

    fn read_pool_deadline(&self) -> Result<Option<Deadline>> {
        let path = self.attempt.directory.pool_deadline();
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
        let state = self.attempt.state;
        // A checkpoint that does not fit leaves the sandbox as it is.
        let reserved = match checkpoint::reserve(state, self.attempt.config, self.root, &intent) {
            Ok(reserved) => reserved,
            Err(error) => {
                self.record_failure(&intent, &error, true)?;
                return Ok(ControlFlow::Continue(()));
            }
        };
        self.publications.close();
        self.observe(ObservedState::Running {
            application_ready: false,
            readiness: None,
            sidecars: Vec::new(),
        });
        self.attempt.status.write()?;
        let id = self.attempt.id();
        fault::point(state, "session_before_capture", id)?;
        match checkpoint::capture(state, self.attempt.config, self.root, &intent, &reserved) {
            Ok(_) => {
                fault::point(state, "session_after_publish", id)?;
                self.child.kill()?;
                self.child.wait()?;
                fault::point(state, "session_after_runtime_exit", id)?;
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
        let published = state.checkpoint(intent.id).join(MANIFEST).try_exists()?;
        let resumed = !published && checkpoint::cancel_capture(config, self.root, intent).is_ok();
        if !published {
            fs::remove_dir_all(state.checkpoint(intent.id)).ignore_not_found()?;
        }

        self.record_failure(intent, &error, resumed)?;
        if !resumed {
            return Err(error);
        }

        fs::remove_dir_all(self.root.join(CHECKPOINT_STAGE)).ignore_not_found()?;

        *self.publications = TcpPorts::bind(config.host_ports())?;
        self.publications
            .start(self.channel.clone(), config.attempt)?;
        Ok(())
    }

    fn record_failure(&self, intent: &CaptureIntent, error: &Error, resumed: bool) -> Result<()> {
        let directory = self.attempt.directory;
        capsid_host::atomic_json(
            &directory.checkpoint_failure(),
            &CaptureFailure {
                schema_version: versions::STATE_RECORD,
                checkpoint: intent.id,
                source_resumed: resumed,
                error: reason::of(error),
            },
        )?;
        capsid_host::rename_durable(
            &directory.checkpoint_intent(),
            &directory.checkpoint_handled(),
        )?;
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
                reason: reason::truncate(&format!(
                    "runtime exited with {status} without a confirmed application result"
                )),
            }
        } else {
            ObservedState::Failed {
                category: None,
                stage: StartupStage::Boot,
                reason: reason::truncate(&format!("runtime exited during guest startup: {status}")),
            }
        };
        self.observe(observed);
    }

    fn read_stop_intent(&mut self) -> Result<()> {
        if self.deadlines.stop.is_some() || !self.attempt.stop_requested()? {
            return Ok(());
        }

        self.publications.disable();
        let intent: StopIntent = capsid_host::read_json(&self.attempt.directory.stop())?;
        let elapsed = UnixMillis::now().duration_since(intent.requested_at);
        let remaining =
            Duration::from_millis(intent.grace_ms.min(MAX_STOP_GRACE_MS)).saturating_sub(elapsed);
        // A stop without a grace kills the runtime at once.
        let margin = if intent.grace_ms == 0 {
            Duration::ZERO
        } else {
            STOP_MARGIN
        };
        self.deadlines.stop = Some(Instant::now() + remaining + margin);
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

        let caught_up = self.collect_logs(limit)?;
        self.persist()?;
        // The exit result and final available output are durable before ACK.
        if self.deadlines.terminal.is_some() && caught_up {
            // An ACK the guest misses is sent again on the next poll.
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
            GuestState::Starting { phase } => self.starting(phase),
            GuestState::Running {
                application_ready,
                readiness,
                sidecars,
                ..
            } => {
                self.launched = true;
                self.observe(ObservedState::Running {
                    application_ready,
                    readiness,
                    sidecars,
                });
            }
            GuestState::Exited { outcome } => {
                self.observe(ObservedState::Stopped {
                    outcome: Some(outcome),
                });
                self.deadlines
                    .terminal
                    .get_or_insert_with(|| Instant::now() + TERMINAL_GRACE);
            }
            GuestState::LaunchFailed { message } => {
                return self.kill(ObservedState::Failed {
                    category: None,
                    stage: StartupStage::Application,
                    reason: reason::truncate(&message),
                });
            }
            GuestState::InitFailed { message } => {
                // The failed step's output says why, so it is kept.
                self.collect_logs(None)?;
                self.persist()?;
                return self.kill(ObservedState::Failed {
                    category: None,
                    stage: StartupStage::Init,
                    reason: reason::truncate(&message),
                });
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn starting(&mut self, phase: Phase) {
        self.accepted = true;
        self.launch_blocked = None;
        self.observe(ObservedState::Pending {
            stage: match phase {
                Phase::Init => StartupStage::Init,
                Phase::Sidecars => StartupStage::Sidecars,
            },
            reason: None,
        });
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
                category: None,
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
        let disk = state.instance(config.instance).private_disk();
        let used = match snapshot::capture(state, config, plan, self.root, &disk) {
            Ok(true) => Use::Captured {
                key: plan.key().clone(),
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
                    category: None,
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
            || self.accepted
            || !matches!(self.observed(), ObservedState::Pending { .. })
            || self.deadlines.stop.is_some()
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
                    category: None,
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
            settings: Box::new(config.spec.process.clone()),
            identity: config.spec.identity.clone(),
            secrets: config.spec.secrets.clone(),
        };
        match self.request(limit, label::MAIN_LAUNCH, action) {
            Ok(GuestResult::WorkspacesPending { version, message })
                if version == capsid_protocol::VERSION =>
            {
                self.launch_blocked = Some((StartupStage::Workspaces, message));
                self.observe(ObservedState::Pending {
                    stage: StartupStage::Workspaces,
                    reason: None,
                });
            }
            Ok(GuestResult::CredentialsPending { message }) => {
                self.launch_blocked = Some((StartupStage::Credentials, message));
                self.observe(ObservedState::Pending {
                    stage: StartupStage::Credentials,
                    reason: None,
                });
            }
            Ok(GuestResult::State {
                state:
                    state @ (GuestState::Starting { .. }
                    | GuestState::Running { .. }
                    | GuestState::LaunchFailed { .. }
                    | GuestState::InitFailed { .. }),
            }) => return self.apply_guest_state(state),
            _ => {}
        }
        Ok(ControlFlow::Continue(()))
    }

    fn collect_logs(&mut self, limit: Option<Instant>) -> Result<bool> {
        let log_deadline = Instant::now() + LOG_CATCH_UP;
        for _ in 0..MAX_LOG_PAGES_PER_POLL {
            if Instant::now() >= log_deadline
                || (self.deadlines.stop.is_none() && self.attempt.stop_requested()?)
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
                }) if offset.checked_add(capsid_core::len_u64(bytes.len()))
                    == Some(next_offset) =>
                {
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
                &self.attempt.directory.log(LogStream::Application),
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
        let observed = if let Some((stage, reason)) = self.launch_blocked.take() {
            ObservedState::Failed {
                category: None,
                stage,
                reason: reason::truncate(&format!(
                    "startup deadline expired waiting for {stage}: {reason}"
                )),
            }
        } else if self.application_attempted {
            ObservedState::Unknown {
                reason: "application launch response was not confirmed before startup deadline"
                    .to_owned(),
            }
        } else {
            ObservedState::Failed {
                category: None,
                stage: StartupStage::Boot,
                reason: "guest readiness deadline expired".to_owned(),
            }
        };
        self.kill(observed)
    }
}
