use std::{collections::BTreeSet, fmt, net::Ipv4Addr};

use capsid_core::{Category, is_default, named_enum};
use capsid_protocol::{ExitOutcome, check, lifecycle::SidecarStatus, workspace::RequiredMount};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, CheckpointId, InstanceId, InstanceSpec, JobGroupId, NodeId, OperationId, ProjectId,
    RunSpec, SecretId, WorkloadId, access::Principal, fault::InstanceFault, gpu,
    relocation::VolumeMove, restart::Control, standby::Saves, time::UnixMillis, workload::Handover,
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum DesiredState {
        Running = "running",
        Stopped = "stopped",
        Absent = "absent",
    }
}

named_enum! {
    // What an instance stops for, when one request does both.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StopsFor {
        // It goes back to a checkpoint, so it stops without its grace period.
        Restore = "restore",
        Remove = "remove",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StartupStage {
        Admission = "admission",
        Preparation = "preparation",
        Boot = "boot",
        Workspaces = "workspaces",
        Credentials = "credentials",
        Init = "init",
        Sidecars = "sidecars",
        Application = "application",
    }
}

impl StartupStage {
    pub fn describe(self) -> &'static str {
        match self {
            Self::Admission => "resource admission",
            Self::Preparation => "disk preparation",
            Self::Boot => "guest boot",
            Self::Workspaces => "required workspace mounts",
            Self::Credentials => "credentials and secrets",
            Self::Init => "init steps",
            Self::Sidecars => "sidecar readiness",
            Self::Application => "application launch",
        }
    }
}

// no-slop-allow: require-named-enum -- it is an error, whose text is a sentence and not its name
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum PendingReason {
    #[error("worker CPU capacity is unavailable")]
    CpuCapacity,

    #[error("worker memory capacity is unavailable")]
    MemoryCapacity,

    #[error("worker GPU capacity is unavailable")]
    GpuCapacity,

    #[error("the GPU that the instance's container is tied to takes no work")]
    GpuUnusable,

    #[error("worker writable disk capacity is unavailable")]
    DiskCapacity,

    #[error("shared resource reservations are unavailable")]
    ReservationsUnavailable,

    #[error("worker resource capacity is unavailable")]
    ResourceCapacity,

    #[error("authenticated controller authority is unavailable")]
    AuthorityUnavailable,

    #[error("the worker is fetching the image")]
    FetchingImage,

    #[error("the worker is making the image's disk")]
    PreparingImage,

    #[error("the worker is fetching a code bundle")]
    FetchingBundle,

    #[error("the worker is fetching a dataset")]
    FetchingDataset,

    #[error("instance preparation is temporarily unavailable")]
    PreparationUnavailable,

    #[error(
        "the worker is waiting for the checkpoint's key, which the leader gives only while the keyring is unsealed"
    )]
    CheckpointKey,

    #[error(
        "the worker is waiting for a volume's key, which the leader gives only while the keyring is unsealed"
    )]
    VolumeKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ObservedState {
    Pending {
        stage: StartupStage,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },

    Running {
        application_ready: bool,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness: Option<check::Status>,

        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sidecars: Vec<SidecarStatus>,

        // The last of the instance's changes that the attempt runs with.
        #[serde(default, skip_serializing_if = "is_default")]
        changes: u64,
    },

    Stopped {
        outcome: Option<ExitOutcome>,
    },

    Failed {
        stage: StartupStage,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        category: Option<Category>,

        reason: String,
    },

    // Its host stopped it or went down under it, which it didn't ask for.
    Interrupted {
        outcome: Option<ExitOutcome>,
    },

    Unknown {
        reason: String,
    },

    Deleting,

    Removed,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum ObservedStateKind {
        Pending = "pending",
        Running = "running",
        Stopped = "stopped",
        Failed = "failed",
        Interrupted = "interrupted",
        Unknown = "unknown",
        Deleting = "deleting",
        Removed = "removed",
    }
}

impl ObservedState {
    // Whether the application runs, ready or not.
    pub fn runs(&self) -> bool {
        matches!(
            self,
            Self::Running { .. }
                | Self::Pending {
                    stage: StartupStage::Application,
                    ..
                }
        )
    }

    pub fn kind(&self) -> ObservedStateKind {
        match self {
            Self::Pending { .. } => ObservedStateKind::Pending,
            Self::Running { .. } => ObservedStateKind::Running,
            Self::Stopped { .. } => ObservedStateKind::Stopped,
            Self::Failed { .. } => ObservedStateKind::Failed,
            Self::Interrupted { .. } => ObservedStateKind::Interrupted,
            Self::Unknown { .. } => ObservedStateKind::Unknown,
            Self::Deleting => ObservedStateKind::Deleting,
            Self::Removed => ObservedStateKind::Removed,
        }
    }
}

impl fmt::Display for ObservedState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending { stage, reason } => {
                write!(formatter, "waiting for {}", stage.describe())?;
                if let Some(reason) = reason {
                    write!(formatter, ": {reason}")?;
                }
                Ok(())
            }
            Self::Running {
                application_ready,
                readiness,
                sidecars,
                ..
            } => {
                match (application_ready, readiness) {
                    (true, _) => formatter.write_str("application is ready")?,
                    (false, Some(status)) => match &status.last_result {
                        Some(check::CheckResult::Success) => formatter.write_str(
                            "application is running; readiness threshold is not yet met",
                        )?,
                        Some(result) => write!(formatter, "application is running; {result}")?,
                        None => formatter
                            .write_str("application is running; waiting for a readiness result")?,
                    },
                    (false, None) => formatter.write_str("application is running")?,
                }

                for sidecar in sidecars {
                    if !sidecar.running {
                        write!(formatter, "; sidecar {} is not running", sidecar.name)?;
                    }

                    if sidecar.restarts > 0 {
                        write!(
                            formatter,
                            "; sidecar {} restarted {} times",
                            sidecar.name, sidecar.restarts
                        )?;
                    }
                }
                Ok(())
            }
            Self::Stopped {
                outcome: Some(ExitOutcome::Code(code)),
            } => write!(formatter, "application exited with status {code}"),
            Self::Stopped {
                outcome: Some(ExitOutcome::Signal(signal)),
            } => write!(formatter, "application terminated by signal {signal}"),
            Self::Stopped {
                outcome: Some(ExitOutcome::Unhealthy),
            } => formatter.write_str("application stopped after failing its liveness check"),
            Self::Stopped { outcome: None } => {
                formatter.write_str("application stopped; exit status is unknown")
            }
            Self::Failed { stage, reason, .. } => {
                write!(formatter, "{} failed: {reason}", stage.describe())
            }
            Self::Interrupted {
                outcome: Some(outcome),
            } => write!(formatter, "stopped by its host; it ended with {outcome}"),
            Self::Interrupted { outcome: None } => formatter.write_str("its host went down"),
            Self::Unknown { reason } => write!(formatter, "execution outcome is unknown: {reason}"),
            Self::Deleting => formatter.write_str("removal is waiting for resource cleanup"),
            Self::Removed => formatter.write_str("resources removed"),
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum SleepReason {
        Idle = "idle",
        Requested = "requested",
        // It made room on a worker that was short of memory while nobody used
        // it.
        Pressure = "pressure",
        // The same while it was busy, so the leader wakes it once there is room.
        Displaced = "displaced",
        // It sleeps only while a move takes it to another worker.
        Moving = "moving",
        // Its host went down, and it goes on once that is back.
        Reboot = "reboot",
    }
}

// A sandbox asleep in an in-place checkpoint, which its next use restores.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Sleep {
    pub checkpoint: CheckpointId,

    pub since: UnixMillis,

    pub reason: SleepReason,

    // For a sandbox with a `standby`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby: Option<SleepCopy>,

    // Why there is no standby; the next sweep tries again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_error: Option<String>,
}

impl Sleep {
    pub fn whole_standby(&self) -> Option<&SleepCopy> {
        self.standby
            .as_ref()
            .filter(|standby| standby.whole_since.is_some())
    }
}

// Copies on a second worker of what a sandbox sleeps in: its checkpoint, and a
// spare of each volume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SleepCopy {
    pub node: NodeId,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<VolumeMove>,

    // Since when the worker has all of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub whole_since: Option<UnixMillis>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Instance {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<RequiredMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_group: Option<JobGroupId>,

    pub worker: NodeId,

    // The kind of GPU that placement chose for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_kind: Option<gpu::Kind>,

    // The network speed, each way, that its project had at its last start.
    pub network_mib: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<WorkloadId>,

    // A replica of its project's script host, which may load the project's
    // scripts and call its durables. The controller sets it from the
    // workload that launched the instance.
    #[serde(default, skip_serializing_if = "is_default")]
    pub script_host: bool,

    #[serde(default, skip_serializing_if = "is_default")]
    pub pruned_attempts: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub restart: Control,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<Completion>,

    // The instance that took this one's name, when a durable sandbox started
    // elsewhere because nobody could tell whether this one still runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by: Option<InstanceId>,

    pub id: InstanceId,

    pub project: ProjectId,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_attempt: Option<AttemptId>,

    // Its worker has nothing of it until it starts there: it came from another
    // worker, or was missing after a restore.
    #[serde(default, skip_serializing_if = "is_default")]
    pub arrived: bool,

    pub spec: InstanceSpec,

    // Its own address in private networks, if it provides a service. It keeps it
    // through restarts and moves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_address: Option<Ipv4Addr>,

    #[serde(default)]
    pub creation_input: Option<RunSpec>,

    pub desired: DesiredState,

    pub observed: ObservedState,

    pub operation: OperationId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep: Option<Sleep>,

    // For a sandbox whose standby is there while it runs.
    #[serde(default, skip_serializing_if = "is_default")]
    pub saves: Saves,

    // Why the last sleep or wake failed; the sandbox ran on as it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep_error: Option<String>,

    // Since when it stands still, because its worker has no memory for it
    // beyond what it reserved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stalled_since: Option<UnixMillis>,

    // When the current run's lifetime ends: set as an attempt is asked to
    // start, and kept through a sleep and its wake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_ends_at: Option<UnixMillis>,

    // When the current run was first asked to start, also if it slept since.
    pub runs_since: UnixMillis,

    // How often its spec changed since it was created.
    #[serde(default, skip_serializing_if = "is_default")]
    pub changes: u64,

    // A stop that waits until the current attempt answers it, or its deadline
    // passes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handover: Option<Handover>,

    // The secrets in the memory of the checkpoint it was forked from.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub captured_secrets: BTreeSet<SecretId>,

    // What follows once it stopped, in the same request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stops_for: Option<StopsFor>,

    // A fault its worker injects into the current attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fault: Option<InstanceFault>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Attempt {
    pub id: AttemptId,

    pub instance: InstanceId,

    pub observed: ObservedState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Completion {
    pub attempt: Attempt,

    pub application_end: u64,

    pub serial_end: u64,
}

impl ObservedState {
    pub fn stopped(&self) -> bool {
        matches!(self, Self::Stopped { .. })
    }

    // The worker gets the files that the attempt starts from. That takes as long
    // as they are large, so no limit on a start counts it.
    pub fn awaits_files(&self) -> bool {
        matches!(
            self,
            Self::Pending {
                reason: Some(
                    PendingReason::FetchingImage
                        | PendingReason::PreparingImage
                        | PendingReason::FetchingBundle
                        | PendingReason::FetchingDataset
                ),
                ..
            }
        )
    }

    // Stopped or failed: nothing of the attempt runs, and its records remain.
    pub fn ended(&self) -> bool {
        matches!(
            self,
            Self::Stopped { .. } | Self::Failed { .. } | Self::Interrupted { .. }
        )
    }

    pub fn serves_traffic(&self, probed: bool) -> bool {
        match self {
            Self::Running {
                application_ready, ..
            } => *application_ready || !probed,
            _ => false,
        }
    }
}

impl Instance {
    // Stopped in the checkpoint it sleeps in; a waking sandbox keeps its
    // sleep until the restore settles, but runs again.
    pub fn asleep(&self) -> bool {
        self.sleep.is_some() && self.desired == DesiredState::Stopped
    }

    // Never slept, or running again after a wake, though the restore may
    // not have settled yet.
    pub fn awake(&self) -> bool {
        self.sleep.is_none() || self.serves_traffic()
    }

    // Whether it wakes by itself once its host is back. One that sleeps when idle
    // would have slept anyway, and waits for its next use.
    pub fn returns_after_reboot(&self) -> bool {
        self.spec.sleep_after_ms.is_none()
            && self
                .sleep
                .as_ref()
                .is_some_and(|sleep| sleep.reason == SleepReason::Reboot)
    }

    // Whether a call that finds it not serving waits for it: it sleeps, wakes,
    // or starts, and may sleep again before the caller comes back.
    pub fn holds_calls(&self) -> bool {
        let starting = self.desired == DesiredState::Running
            && matches!(
                self.observed,
                ObservedState::Pending { .. } | ObservedState::Running { .. }
            );
        self.sleep.is_some() || self.spec.may_sleep() && starting
    }

    pub fn is_running(&self) -> bool {
        self.desired == DesiredState::Running
            && matches!(self.observed, ObservedState::Running { .. })
    }

    // Whether an attempt that runs does so with every change to the instance.
    pub fn runs_as_changed(&self) -> bool {
        match self.observed {
            ObservedState::Running { changes, .. } => changes == self.changes,
            _ => true,
        }
    }

    pub fn serves_traffic(&self) -> bool {
        self.desired == DesiredState::Running && self.observed_ready()
    }

    // Running and ready by the last observation, whatever the desired state.
    pub fn observed_ready(&self) -> bool {
        self.observed
            .serves_traffic(self.spec.process.readiness.is_some())
    }

    pub fn accepts_observation(&self, attempt: AttemptId, observed: &ObservedState) -> bool {
        if self.attempt != attempt || matches!(self.observed, ObservedState::Removed) {
            return false;
        }

        if *observed == ObservedState::Removed && self.desired != DesiredState::Absent {
            return false;
        }

        if self.observed.stopped() && !observed.stopped() && *observed != ObservedState::Removed {
            return false;
        }

        match (&self.observed, observed) {
            (
                ObservedState::Stopped {
                    outcome: Some(known),
                },
                ObservedState::Stopped { outcome },
            ) if outcome.as_ref() != Some(known) => return false,
            (ObservedState::Failed { .. } | ObservedState::Interrupted { .. }, _)
                if *observed != ObservedState::Removed && *observed != self.observed =>
            {
                return false;
            }
            (
                ObservedState::Pending { stage: old, .. },
                ObservedState::Pending { stage: new, .. },
            ) if new < old => {
                return false;
            }
            (ObservedState::Running { .. }, ObservedState::Pending { .. }) => return false,
            _ => {}
        }

        if self.observed.ended()
            && matches!(
                observed,
                ObservedState::Pending { .. } | ObservedState::Running { .. }
            )
        {
            return false;
        }

        if self.desired == DesiredState::Absent && *observed != ObservedState::Removed {
            return false;
        }
        true
    }
}
