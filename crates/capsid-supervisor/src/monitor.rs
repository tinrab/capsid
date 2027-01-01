use std::{
    fs,
    ops::ControlFlow,
    os::unix::fs::MetadataExt,
    sync::Arc,
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use capsid_attempt::{ProcessState, Snapshot, SupervisorConfig, keys};
use capsid_checkpoint::{
    self as checkpoint, Baseline, CaptureDone, CaptureFailure, CaptureIntent, Gate, Source, Staged,
    ledger::Reservation,
};
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic, thread::JoinExt as _};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{AttemptDir, secret::LaunchEnvironment};
use capsid_model::{
    EgressPolicy, FaultId, ObservedState, Runtime, StartupStage,
    checkpoint::Purpose,
    dataset::Mount,
    fault::{InstanceAction, InstanceFault},
    logs::{LogStream, RetainedLog},
    time::UnixMillis,
    versions,
    volume::Usage,
    workload::Handover,
};
use capsid_network::{NetworkLease, Uplink};
use capsid_protocol::{
    ExitOutcome, GuestAction, GuestResult, GuestState,
    lifecycle::{MAX_STOP_GRACE_MS, Phase},
    reason,
    volume::{Fault as DiskFault, Used},
};
use capsid_publication::TcpPorts;
use capsid_runtime::{
    Channel, Exit, Process,
    firecracker::{self, API_SOCKET},
    label,
};
use capsid_transfer::MANIFEST;
use rustix::process::Signal;

use crate::{
    boot::{Attempt, validate},
    guest::{configure_volumes, stage_bundles},
    outputs,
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

// How long the launcher may take to keep the datasets that a sandbox wrote.
const DATASET_GRACE: Duration = Duration::from_hours(1);

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(50);

// The longer nothing changes in a sandbox, the less often its state is asked
// for: at most after this share of that time, so that a short run still ends at
// once.
const STATE_SHARE: u32 = 10;

const MAX_STATE_INTERVAL: Duration = Duration::from_millis(500);

const LOG_GRACE: Duration = Duration::from_millis(200);

// How often a sandbox that may sleep is asked whether anyone uses it; its
// worker reports this to the leader as often.
const ACTIVITY_INTERVAL: Duration = Duration::from_secs(2);

const VOLUMES_INTERVAL: Duration = Duration::from_secs(30);

// How long a sandbox that runs is left alone after it failed to trust the
// gateway.
const TRUST_RETRY_INTERVAL: Duration = Duration::from_secs(10);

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
    fn min(&self, launched: bool) -> Option<Instant> {
        [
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

// Which writing of its configuration an attempt has.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Written {
    inode: u64,

    at: SystemTime,
}

impl Written {
    pub(crate) fn of(directory: &AttemptDir) -> Result<Self> {
        let metadata = fs::metadata(directory.supervisor())?;
        Ok(Self {
            inode: metadata.ino(),
            at: metadata.modified()?,
        })
    }
}

// A fault applied to the attempt, and what undoes it.
#[derive(Clone, Copy)]
struct Faulted {
    fault: FaultId,

    action: InstanceAction,
}

// A capture that is sealed while its sandbox goes on.
struct Sealing {
    intent: CaptureIntent,

    thread: JoinHandle<Result<Baseline>>,
}

pub(crate) struct Monitor<'a, 'b> {
    attempt: &'a mut Attempt<'b>,

    child: &'a mut Process,

    publications: &'a mut TcpPorts,

    network: Option<&'a mut NetworkLease>,

    launch_environment: Option<LaunchEnvironment>,

    channel: Channel,

    persisted_snapshot: Snapshot,

    persisted_log_end: Option<u64>,

    logs: RetainedLog,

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

    activity_checked: Instant,

    // When the guest last said how full its volumes are.
    volumes_asked: Option<Instant>,

    state_asked: Instant,

    // When the guest's state or its output last did.
    changed: Instant,

    // The guest trusts the authority of the gateway, if its network has one.
    trusted: bool,

    trust_failed: Option<Instant>,

    // The number of the changes that the sandbox runs with. The configuration has
    // that of those it is getting.
    changes: u64,

    // The guest heard of the stop that waits for its answer.
    handover_told: bool,

    // The fault applied to the attempt, which ends when its file goes.
    faulted: Option<Faulted>,

    gate: &'a Gate,

    sealing: Option<Sealing>,
}

// The leader tells the helper that runs of other hosts. A network that closes
// takes the connections with it that it has.
fn needs_new_uplink(before: EgressPolicy, after: EgressPolicy) -> bool {
    before.public() != after.public()
        || before.is_governed() != after.is_governed()
        || before != after && after == EgressPolicy::Closed
}

impl<'a, 'b> Monitor<'a, 'b> {
    pub(crate) fn new(
        attempt: &'a mut Attempt<'b>,
        child: &'a mut Process,
        publications: &'a mut TcpPorts,
        network: Option<&'a mut NetworkLease>,
        launch_environment: Option<LaunchEnvironment>,
        gate: &'a Gate,
    ) -> Self {
        let config = Arc::clone(&attempt.config);
        let channel = Channel::of(attempt.state, &config.launch());
        let persisted_snapshot = attempt.status.snapshot.clone();
        let after_setup = attempt
            .clone
            .as_ref()
            .is_some_and(|clone| clone.after_setup);
        Self {
            attempt,
            child,
            publications,
            network,
            launch_environment,
            channel,
            persisted_snapshot,
            persisted_log_end: None,
            logs: RetainedLog::default(),
            deadlines: Deadlines {
                startup: Instant::now() + STARTUP_TIMEOUT,
                lifetime: lifetime_end(&config),
                stop: None,
                terminal: None,
            },
            stop_sent: false,
            application_attempted: config.restore.is_some() || after_setup,
            accepted: false,
            launched: false,
            workspace_capable: config.startup_workspaces.is_empty(),
            launch_blocked: None,
            activity_checked: Instant::now(),
            volumes_asked: None,
            state_asked: Instant::now(),
            changed: Instant::now(),
            trusted: false,
            trust_failed: None,
            changes: config.changes,
            handover_told: false,
            faulted: None,
            gate,
            sealing: None,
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

        // A save of a sandbox that ended is of no use, and its sealing ends with
        // this process.
        match self.sealing.take() {
            Some(sealing) if sealing.intent.purpose != Purpose::Save => self.sealed(sealing),
            _ => Ok(()),
        }
    }

    fn observed(&self) -> &ObservedState {
        &self.attempt.status.snapshot.observed
    }

    fn observe(&mut self, observed: ObservedState) {
        self.attempt.status.observe(observed);
    }

    fn poll(&mut self) -> Result<ControlFlow<()>> {
        if self.follow_fault()?.is_break() {
            return Ok(ControlFlow::Break(()));
        }

        if self.gate.lapsed() || self.gate.faulted() {
            return self.paused();
        }

        if let Some(sealing) = self.sealing.take_if(|sealing| sealing.thread.is_finished()) {
            self.sealed(sealing)?;
        }

        if self.launched
            && self.deadlines.stop.is_none()
            && self.sealing.is_none()
            // A capture would keep the fault for whoever restores it.
            && !self.faulted.is_some_and(|faulted| faulted.action.hits_disks())
            && self.attempt.directory.checkpoint_intent().try_exists()?
            && self.checkpoint()?.is_break()
        {
            return Ok(ControlFlow::Break(()));
        }

        if let Some(network) = &mut self.network {
            network.check()?;
        }

        self.follow_changes()?;
        self.finish_changes()?;
        self.publications.check()?;
        if !matches!(
            self.observed(),
            ObservedState::Pending { .. } | ObservedState::Running { .. }
        ) {
            self.publications.disable();
        }

        if let Some(status) = self.child.try_wait()? {
            self.runtime_exited(&status)?;
            return Ok(ControlFlow::Break(()));
        }

        self.read_stop_intent()?;
        // An expired lifetime stops the attempt as `capsid stop` would.
        if self.lifetime_expired() {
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
                ObservedState::Stopped { outcome } | ObservedState::Interrupted { outcome } => {
                    *outcome
                }
                _ => None,
            };
            return self.kill(ObservedState::Stopped { outcome });
        }

        let started = self.launched || self.accepted;
        let limit = self.deadlines.min(started);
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

        if let Some(state) = self.guest_state(limit)
            && self.observe_guest(state, limit)?.is_break()
        {
            return Ok(ControlFlow::Break(()));
        }

        self.check_activity(limit)?;
        self.measure_volumes(limit);
        self.drop_cache(limit)?;
        self.tell_handover(limit)?;
        if matches!(self.observed(), ObservedState::Running { .. }) {
            self.establish_trust(limit)?;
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

    // Asks the guest for its state, if it is time to.
    fn guest_state(&mut self, limit: Option<Instant>) -> Option<GuestState> {
        let settled =
            self.launched && self.deadlines.stop.is_none() && self.deadlines.terminal.is_none();
        let interval = (self.changed.elapsed() / STATE_SHARE).min(MAX_STATE_INTERVAL);
        if settled && self.state_asked.elapsed() < interval {
            return None;
        }

        self.state_asked = Instant::now();
        match self.request(limit, label::STATUS, GuestAction::Status) {
            Ok(GuestResult::State { state }) => Some(state),
            _ => None,
        }
    }

    fn lifetime_expired(&self) -> bool {
        self.deadlines
            .lifetime
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    // The sandbox stands still until its worker reaches a controller again. It
    // answers nothing, so a stop has no grace, and the time doesn't count for its
    // startup.
    fn paused(&mut self) -> Result<ControlFlow<()>> {
        if let Some(status) = self.child.try_wait()? {
            self.runtime_exited(&status)?;
            return Ok(ControlFlow::Break(()));
        }

        self.read_stop_intent()?;
        if self.deadlines.stop.is_some() || self.lifetime_expired() {
            return self.kill(ObservedState::Stopped { outcome: None });
        }

        self.deadlines.startup = Instant::now() + STARTUP_TIMEOUT;
        if matches!(self.observed(), ObservedState::Running { .. }) {
            self.not_ready();
            self.persist()?;
        }
        Ok(ControlFlow::Continue(()))
    }

    fn not_ready(&mut self) {
        self.observe(ObservedState::Running {
            application_ready: false,
            readiness: None,
            sidecars: Vec::new(),
            changes: self.changes,
        });
    }

    // Records when the guest was last busy, for a sandbox that may sleep;
    // a guest that doesn't answer is taken as idle.
    fn check_activity(&mut self, limit: Option<Instant>) -> Result<()> {
        if !self.attempt.config.spec.may_sleep()
            || !matches!(self.observed(), ObservedState::Running { .. })
            || self.activity_checked.elapsed() < ACTIVITY_INTERVAL
        {
            return Ok(());
        }

        self.activity_checked = Instant::now();
        if self.guest_busy(limit) {
            capsid_host::atomic_json(&self.attempt.directory.busy(), &UnixMillis::now())?;
        }
        Ok(())
    }

    // Writes down how full the volumes of a VM are, for the worker's report. The
    // launcher of a gVisor sandbox does so itself.
    fn measure_volumes(&mut self, limit: Option<Instant>) {
        let config = &self.attempt.config;
        if config.spec.mounts.is_empty()
            || config.spec.runtime != Runtime::Firecracker
            || !matches!(self.observed(), ObservedState::Running { .. })
            || self
                .volumes_asked
                .is_some_and(|at| at.elapsed() < VOLUMES_INTERVAL)
        {
            return;
        }

        let reply = self.request(limit, label::VOLUME_USE, GuestAction::VolumeUse);
        if let Ok(GuestResult::VolumeUse { volumes }) = reply {
            for Used { device, filesystem } in volumes {
                let Some(mount) = config.spec.mounts.get(usize::from(device)) else {
                    continue;
                };
                let usage = Usage {
                    measured_at: UnixMillis::now(),
                    filesystem,
                };
                let path = self.attempt.state.volume(mount.volume).usage();
                // The VM runs on without a measurement, such as on a full disk.
                if let Err(error) = capsid_host::atomic_json(&path, &usage) {
                    diagnostic::warning!(
                        "writing how full volume {} is: {}",
                        mount.volume,
                        error.report()
                    );
                }
            }
        }

        self.volumes_asked = Some(Instant::now());
    }

    // Has the guest drop its page cache when the worker needs the memory, which
    // asks again if the guest doesn't hear it.
    fn drop_cache(&self, limit: Option<Instant>) -> Result<()> {
        if !matches!(self.observed(), ObservedState::Running { .. }) {
            return Ok(());
        }

        let asked = fs::remove_file(self.attempt.directory.drop_cache()).ignore_not_found()?;
        if asked.is_some() {
            let _ = self.request(limit, label::DROP_CACHE, GuestAction::DropCache);
        }
        Ok(())
    }

    // Has the guest trust the authority that signs for the gateway, whose
    // certificate comes with the network's first lease. A restored guest that
    // trusts it already changes nothing.
    fn establish_trust(&mut self, limit: Option<Instant>) -> Result<bool> {
        if self.trusted || self.network.is_none() {
            return Ok(true);
        }

        if self
            .trust_failed
            .is_some_and(|at| at.elapsed() < TRUST_RETRY_INTERVAL)
        {
            return Ok(false);
        }

        let path = self.attempt.directory.gateway_certificate();
        let Some(certificate) = fs::read_to_string(path).ignore_not_found()? else {
            return Ok(true);
        };
        match self.request(limit, label::TRUST, GuestAction::Trust { certificate }) {
            Ok(GuestResult::Accepted) => self.trusted = true,
            Ok(_) => {}
            Err(error) if self.launched => {
                self.trust_failed = Some(Instant::now());
                diagnostic::warning!(
                    "the sandbox does not trust the gateway's certificate: {}",
                    error.report()
                );
            }
            Err(error) => {
                self.launch_blocked = Some((StartupStage::Credentials, reason::of(&error)));
            }
        }
        Ok(self.trusted)
    }

    // Tells the guest once of a stop that waits for its answer; a guest that
    // doesn't take it hears it again on the next poll.
    fn tell_handover(&mut self, limit: Option<Instant>) -> Result<()> {
        if self.handover_told || !matches!(self.observed(), ObservedState::Running { .. }) {
            return Ok(());
        }

        let Some(handover) =
            capsid_host::read_json_optional::<Handover>(&self.attempt.directory.handover())?
        else {
            return Ok(());
        };
        let action = GuestAction::Stopping {
            reason: handover.reason.to_string(),
            deadline_at: handover.deadline_at,
        };
        self.handover_told = self.request(limit, label::STOPPING, action).is_ok();
        Ok(())
    }

    // Applies the fault that the worker wrote for the attempt, once, and
    // undoes one that ended; a fault past its end applies no longer, even if
    // the worker can't remove its file.
    fn follow_fault(&mut self) -> Result<ControlFlow<()>> {
        let wanted =
            capsid_host::read_json_optional::<InstanceFault>(&self.attempt.directory.fault())?
                .filter(|fault| !fault.ends_at.reached_by(UnixMillis::now()));
        if let Some(faulted) = self.faulted
            && wanted
                .as_ref()
                .is_none_or(|wanted| wanted.fault != faulted.fault)
        {
            self.faulted = None;
            if self.undo_fault(faulted.action)?.is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }

        let own = self.attempt.id();
        let Some(wanted) = wanted
            .filter(|wanted| wanted.action.attempt().is_none_or(|attempt| attempt == own))
            .filter(|_| self.faulted.is_none())
        else {
            return Ok(ControlFlow::Continue(()));
        };
        let applied = match wanted.action {
            InstanceAction::Pause => {
                self.gate.fault()?;
                true
            }
            InstanceAction::Kill { .. } | InstanceAction::LoseVolumes { .. } => {
                return self.kill_for_fault();
            }
            InstanceAction::DiskSlow { volume, per_second } => {
                matches!(self.observed(), ObservedState::Running { .. })
                    && self.limit_volume(volume, Some(per_second)).is_ok()
            }
            InstanceAction::Clock { offset_ms } => {
                self.tell_fault(label::STEP_CLOCK, GuestAction::StepClock { offset_ms })
            }
            InstanceAction::DiskFail { volume, .. } => {
                self.fault_disk(DiskFault::Fail { device: volume })
            }
            InstanceAction::DiskFull { volume } => {
                self.fault_disk(DiskFault::Fill { device: volume })
            }
            InstanceAction::LoseWrites { .. } => self.fault_disk(DiskFault::HoldWrites),
        };
        if !applied {
            return Ok(ControlFlow::Continue(()));
        }

        self.faulted = Some(Faulted {
            fault: wanted.fault,
            action: wanted.action,
        });
        Ok(ControlFlow::Continue(()))
    }

    // Whether the guest applied a fault. One that doesn't answer yet hears it on a
    // later poll.
    fn tell_fault(&self, id: &str, action: GuestAction) -> bool {
        matches!(self.observed(), ObservedState::Running { .. })
            && self.request(None, id, action).is_ok()
    }

    fn fault_disk(&self, fault: DiskFault) -> bool {
        self.tell_fault(label::FAULT_DISK, GuestAction::FaultDisk { fault })
    }

    fn limit_volume(&self, volume: u8, per_second: Option<u32>) -> Result<()> {
        let launch = self.attempt.config.launch();
        let vm = capsid_runtime::directory(self.attempt.state, &launch);
        firecracker::limit_volume(&vm.join(API_SOCKET), usize::from(volume), per_second)?;
        Ok(())
    }

    fn kill_for_fault(&mut self) -> Result<ControlFlow<()>> {
        self.kill(ObservedState::Stopped {
            outcome: Some(ExitOutcome::Signal(Signal::KILL.as_raw())),
        })
    }

    fn undo_fault(&mut self, action: InstanceAction) -> Result<ControlFlow<()>> {
        match action {
            InstanceAction::Pause => self.gate.unfault()?,
            InstanceAction::Kill { .. } | InstanceAction::LoseVolumes { .. } => {}
            InstanceAction::DiskSlow { volume, .. } => {
                if let Err(error) = self.limit_volume(volume, None) {
                    diagnostic::warning!("a volume stays slow after a fault: {}", error.report());
                }
            }
            InstanceAction::DiskFull { volume } => {
                if !self.fault_disk(DiskFault::Free { device: volume }) {
                    diagnostic::warning!("a volume stays full after a fault");
                }
            }
            InstanceAction::DiskFail { .. } | InstanceAction::LoseWrites { .. } => {
                return self.kill_for_fault();
            }
            InstanceAction::Clock { offset_ms } => {
                let back = GuestAction::StepClock {
                    offset_ms: -offset_ms,
                };
                if let Err(error) = self.request(None, label::STEP_CLOCK, back) {
                    diagnostic::warning!(
                        "the guest's clock was not stepped back after a fault: {}",
                        error.report()
                    );
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn guest_busy(&self, limit: Option<Instant>) -> bool {
        let reply = self.request(limit, label::ACTIVITY, GuestAction::Activity);
        matches!(reply, Ok(GuestResult::Activity { busy: true }))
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

    // Takes on what the worker wrote into the configuration since the attempt
    // started.
    fn follow_changes(&mut self) -> Result<()> {
        let written = Written::of(self.attempt.directory)?;
        if written == self.attempt.configured {
            return Ok(());
        }

        let old = Arc::clone(&self.attempt.config);
        let new = SupervisorConfig::load(self.attempt.state, old.attempt)?;
        validate(&new)?;
        self.attempt.configured = written;
        if new.changes == old.changes {
            return Ok(());
        }

        self.deadlines.lifetime = lifetime_end(&new);
        let egress = new.spec.egress;
        if let Some(network) = &mut self.network
            && needs_new_uplink(old.spec.egress, egress)
        {
            network.change_uplink(Uplink::new(egress.public(), new.egress.clone()))?;
        }

        self.attempt.config = Arc::new(new);
        Ok(())
    }

    // Reports the changes once the network has them. Until then a new helper asks
    // the leader for its lease, and the sandbox reaches nothing.
    fn finish_changes(&mut self) -> Result<()> {
        let wanted = self.attempt.config.changes;
        if self.changes == wanted {
            return Ok(());
        }

        if let Some(network) = &self.network
            && !network.is_ready()?
        {
            return Ok(());
        }

        self.changes = wanted;
        if let ObservedState::Running { changes, .. } = &mut self.attempt.status.snapshot.observed {
            *changes = wanted;
        }
        self.persist()
    }

    fn checkpoint(&mut self) -> Result<ControlFlow<()>> {
        let intent: CaptureIntent =
            capsid_host::read_record(&self.attempt.directory.checkpoint_intent())?;
        let state = self.attempt.state;
        // Asked before the published ports close, since a refusal must not cost
        // the connection that caused it.
        if intent.purpose.for_idleness() && self.guest_busy(None) {
            self.record_failure(CaptureFailure {
                busy: true,
                ..failure(&intent, &Error::busy("the sandbox is in use again"), true)
            })?;
            return Ok(ControlFlow::Continue(()));
        }

        // A checkpoint that does not fit leaves the sandbox as it is.
        let reserved = match checkpoint::reserve(state, &self.attempt.config, &intent) {
            Ok(reserved) => reserved,
            Err(error) => {
                self.record_failure(failure(&intent, &error, true))?;
                return Ok(ControlFlow::Continue(()));
            }
        };
        if !intent.keep_running {
            self.publications.close();
            self.not_ready();
            self.attempt.status.write()?;
        }

        let config = Arc::clone(&self.attempt.config);
        let id = self.attempt.id();
        fault::point(state, "session_before_capture", id)?;
        let baseline = self.attempt.baseline.take();
        let staged = match checkpoint::stage(&mut self.source(), &intent, baseline) {
            Ok(staged) => staged,
            Err(error) => {
                self.capture_failed(&intent, error)?;
                return Ok(ControlFlow::Continue(()));
            }
        };
        if intent.keep_running {
            self.sealing = Some(self.seal(intent, staged, reserved)?);
            return Ok(ControlFlow::Continue(()));
        }

        if let Err(error) = staged.seal(state, &config, &intent, &reserved) {
            self.capture_failed(&intent, error)?;
            return Ok(ControlFlow::Continue(()));
        }

        fault::point(state, "session_after_publish", id)?;
        self.child.kill()?;
        self.child.wait()?;
        if intent.purpose.in_place() {
            checkpoint::settle_volumes(state, &config, intent.id)?;
        }

        fault::point(state, "session_after_runtime_exit", id)?;
        self.observe(ObservedState::Stopped { outcome: None });
        Ok(ControlFlow::Break(()))
    }

    fn source(&mut self) -> Source<'_> {
        Source {
            root: self.attempt.state,
            config: &self.attempt.config,
            process: self.child,
            gate: self.gate,
        }
    }

    // Seals what was captured beside the sandbox, which goes on and may be
    // stopped meanwhile.
    fn seal(
        &self,
        intent: CaptureIntent,
        staged: Staged,
        reserved: Reservation,
    ) -> Result<Sealing> {
        let (state, config) = (self.attempt.state.clone(), Arc::clone(&self.attempt.config));
        let accepted = intent.clone();
        let thread = thread::Builder::new()
            .name("sealing".into())
            .spawn(move || staged.seal(&state, &config, &accepted, &reserved))?;
        Ok(Sealing { intent, thread })
    }

    fn sealed(&mut self, sealing: Sealing) -> Result<()> {
        let intent = sealing.intent;
        let error = match sealing.thread.join_named("sealing")? {
            Ok(baseline) => {
                self.attempt.baseline = Some(baseline);
                return self.captured(&intent);
            }
            Err(error) => error,
        };
        let state = self.attempt.state;
        keys::discard(state, self.attempt.id())?;
        checkpoint::discard(state, intent.id)?;
        checkpoint::discard_stage(state, &self.attempt.config)?;
        self.record_failure(failure(&intent, &error, true))
    }

    // The guest already runs again; the worker learns of the capture from the
    // record, since the VMM never exits.
    fn captured(&self, intent: &CaptureIntent) -> Result<()> {
        let directory = self.attempt.directory;
        capsid_host::atomic_json(
            &directory.checkpoint_captured(),
            &CaptureDone {
                schema_version: versions::STATE_RECORD,
                checkpoint: intent.id,
            },
        )?;
        self.intent_handled()
    }

    fn capture_failed(&mut self, intent: &CaptureIntent, error: Error) -> Result<()> {
        let state = self.attempt.state;
        let config = Arc::clone(&self.attempt.config);
        keys::discard(state, config.attempt)?;
        let published = state.checkpoint(intent.id).join(MANIFEST).try_exists()?;
        let resumed = !published && self.source().cancel(intent.id).is_ok();
        if !published {
            checkpoint::discard(state, intent.id)?;
        }

        self.record_failure(failure(intent, &error, resumed))?;
        if !resumed {
            return Err(error);
        }

        checkpoint::discard_stage(state, &config)?;
        if !intent.keep_running {
            *self.publications = TcpPorts::bind(config.host_ports())?;
            self.publications
                .start(self.channel.clone(), config.attempt)?;
        }
        Ok(())
    }

    fn intent_handled(&self) -> Result<()> {
        let directory = self.attempt.directory;
        Ok(capsid_host::rename_durable(
            &directory.checkpoint_intent(),
            &directory.checkpoint_handled(),
        )?)
    }

    fn record_failure(&self, failure: CaptureFailure) -> Result<()> {
        let directory = self.attempt.directory;
        capsid_host::atomic_json(&directory.checkpoint_failure(), &failure)?;
        self.intent_handled()
    }

    fn runtime_exited(&mut self, status: &Exit) -> Result<()> {
        if self.observed().ended() {
            return Ok(());
        }

        // Docker ends its containers itself when the host goes down.
        let intent = self.attempt.stop_intent()?;
        let observed = if intent.is_some_and(|intent| intent.by_host) {
            ObservedState::Interrupted { outcome: None }
        } else if self.application_attempted {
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
        Ok(())
    }

    fn read_stop_intent(&mut self) -> Result<()> {
        if self.deadlines.stop.is_some() {
            return Ok(());
        }

        let Some(intent) = self.attempt.stop_intent()? else {
            return Ok(());
        };
        self.publications.disable();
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
                set_up,
                ..
            } => {
                self.launched = true;
                self.observe(ObservedState::Running {
                    application_ready,
                    readiness,
                    sidecars,
                    changes: self.changes,
                });
                if set_up {
                    return self.set_up();
                }
            }
            GuestState::Exited { outcome } => {
                if let Some(clone) = &self.attempt.clone
                    && clone.after_setup
                    && !outcome.succeeded()
                    && self.deadlines.stop.is_none()
                    && self.deadlines.terminal.is_none()
                {
                    let reason = format!("attempt {}: {outcome}", self.attempt.config.attempt);
                    snapshot::fail(self.attempt.state, clone, &reason)?;
                }

                self.observe(ObservedState::Stopped {
                    outcome: Some(outcome),
                });
                // The state comes again on every poll; the versions leave once.
                if outcome.succeeded() && self.deadlines.terminal.is_none() {
                    outputs::collect(&self.channel, self.attempt.state, &self.attempt.config);
                }

                let writes = self.attempt.config.spec.datasets.iter().any(Mount::writes);
                let grace = if writes && outcome.succeeded() {
                    DATASET_GRACE
                } else {
                    TERMINAL_GRACE
                };
                self.deadlines
                    .terminal
                    .get_or_insert_with(|| Instant::now() + grace);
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
        let config = Arc::clone(&self.attempt.config);
        startup::record(
            self.attempt.directory,
            config.attempt,
            startup::Boundary::ManagementReady,
        )?;
        if self.capture_snapshot(StartupStage::Boot)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }

        if let Err(error) = configure_volumes(&self.channel, &config, self.attempt.state)
            .and_then(|()| stage_bundles(&self.channel, &config, self.attempt.state))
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

    // Saves an application that waits after its setup, unless it came from such a
    // snapshot, and lets it go on.
    fn set_up(&mut self) -> Result<ControlFlow<()>> {
        if self.capture_snapshot(StartupStage::Application)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }

        // The next poll repeats a request that failed.
        let _ = self.request(None, label::CONTINUE, GuestAction::Continue);
        Ok(ControlFlow::Continue(()))
    }

    // The first cold boot of a guest shape captures it before anything about
    // this instance (volumes, bundles, environment, the program) reaches it, and
    // the first application of its kind after its setup.
    fn capture_snapshot(&mut self, stage: StartupStage) -> Result<ControlFlow<()>> {
        let (state, config, directory) = (
            self.attempt.state,
            Arc::clone(&self.attempt.config),
            self.attempt.directory,
        );
        let plan = match stage {
            StartupStage::Application => &mut self.attempt.setup,
            _ => &mut self.attempt.snapshot,
        };
        let Some(plan) = plan.as_mut().filter(|plan| plan.capture) else {
            return Ok(ControlFlow::Continue(()));
        };
        plan.capture = false;
        let disk = state.instance(config.instance).private_disk();
        let mut source = Source {
            root: state,
            config: &config,
            process: self.child,
            gate: self.gate,
        };
        let used = match snapshot::capture(&mut source, plan, &disk) {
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
                    stage,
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

        if !self.establish_trust(limit)? {
            return Ok(ControlFlow::Continue(()));
        }

        let config = Arc::clone(&self.attempt.config);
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
        let log_deadline = Instant::now() + LOG_GRACE;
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
                    next,
                    bytes,
                    ..
                }) if offset.checked_add(capsid_core::len_u64(bytes.len())) == Some(next) => {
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
            self.changed = Instant::now();
        }

        if self.attempt.status.snapshot != self.persisted_snapshot {
            self.attempt.status.publish(self.publications)?;
            self.persisted_snapshot
                .clone_from(&self.attempt.status.snapshot);
            self.changed = Instant::now();
        }
        Ok(())
    }

    fn startup_expired(&mut self) -> Result<ControlFlow<()>> {
        let observed = if let Some((stage, reason)) = self.launch_blocked.take() {
            ObservedState::Failed {
                category: None,
                stage,
                reason: reason::truncate(&format!(
                    "startup deadline expired waiting for {}: {reason}",
                    stage.describe()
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

fn lifetime_end(config: &SupervisorConfig) -> Option<Instant> {
    config
        .lifetime_ends_at
        .map(|ends| Instant::now() + ends.duration_since(UnixMillis::now()))
}

fn failure(intent: &CaptureIntent, error: &Error, resumed: bool) -> CaptureFailure {
    CaptureFailure {
        schema_version: versions::STATE_RECORD,
        checkpoint: intent.id,
        source_resumed: resumed,
        error: reason::of(error),
        busy: false,
    }
}
