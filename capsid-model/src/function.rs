use std::collections::BTreeSet;

use capsid_core::{
    is_default, named_enum, one, range,
    units::{DAY_MS, MINUTE_MS, SECOND_MS},
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, CallId, FunctionId, InstanceId, InstanceSpec, Launch, Name, ProjectId, RequestId,
    RunSpec, Validate,
    access::Principal,
    dataset,
    error::{Error, Result},
    job::schedule::{self, Concurrency},
    restart::Policy,
    run::MAX_RESULT_BYTES,
    time::UnixMillis,
};

pub const MAX_FUNCTIONS: u64 = 1024;

pub const MAX_SANDBOXES: u16 = 256;

// The sandboxes of one function that start at the same time.
pub const MAX_STARTING: usize = 16;

// The calls of every project that have yet to finish.
pub const MAX_UNFINISHED_CALLS: u64 = 100_000;

// The calls that are sent, waited for, or cancelled together.
pub const MAX_BATCH: usize = 256;

// Larger inputs and results are files beside the store.
pub const MAX_INLINE_BYTES: usize = 4096;

pub const MAX_PAYLOAD_BYTES: usize = MAX_RESULT_BYTES;

// The inputs of one request, and the results of one answer.
pub const MAX_BATCH_BYTES: usize = MAX_PAYLOAD_BYTES + MAX_PAYLOAD_BYTES / 4;

pub const MAX_WAIT_MS: u64 = 30 * SECOND_MS;

pub const MAX_RETRIES: u16 = 10;

pub const MAX_CALLS_PER_SANDBOX: u16 = 64;

pub const MIN_TIMEOUT_MS: u64 = 100;

pub const MAX_TIMEOUT_MS: u64 = DAY_MS;

pub const DEFAULT_KEEP_MS: u64 = DAY_MS;

const MAX_KEEP_MS: u64 = 7 * DAY_MS;

// How long an expired call still says so.
pub const EXPIRED_RETENTION_MS: u64 = 7 * DAY_MS;

// A sandbox that takes more than one call is replaced after this long.
pub const MAX_SANDBOX_AGE_MS: u64 = 60 * MINUTE_MS;

// How long a sandbox beyond the warm ones waits for another call.
pub const IDLE_MS: u64 = MINUTE_MS;

// How long a sandbox may take to ask for its first call.
pub const START_TIMEOUT_MS: u64 = 5 * MINUTE_MS;

// How often a call moves on from sandboxes that were lost, preempted, or
// drained; the function's own errors count against `retries`.
pub const MAX_LOSSES: u16 = 10;

// Sandboxes in a row that failed to start, after which the waiting calls fail.
pub const MAX_START_FAILURES: u32 = 5;

const MIN_LEASE_MS: u64 = 10 * SECOND_MS;

const MAX_LEASE_MS: u64 = DAY_MS;

fn default_timeout_ms() -> u64 {
    5 * MINUTE_MS
}

fn default_max_sandboxes() -> u16 {
    32
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // How long one attempt at a call may take.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub retries: u16,

    // Lets a sandbox take another call after its first.
    #[serde(default, skip_serializing_if = "is_default")]
    pub reuse: bool,

    // The calls that a reused sandbox runs at the same time.
    #[serde(default = "one")]
    pub calls_per_sandbox: u16,

    // The sandboxes that wait for calls.
    #[serde(default, skip_serializing_if = "is_default")]
    pub warm: u16,

    #[serde(default = "default_max_sandboxes")]
    pub max_sandboxes: u16,

    // Lets the projects below call it. Its own project pays.
    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<Schedule>,

    #[serde(flatten)]
    pub launch: Launch,
}

// Calls the function at each slot of a cron pattern.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub cron: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub concurrency: Concurrency,

    #[serde(default)]
    pub input: Payload,
}

impl Schedule {
    pub fn slots(&self) -> Result<schedule::Schedule> {
        schedule::Schedule::create(&self.cron, self.timezone.as_deref())
    }
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        range::check(
            "function timeout_ms",
            self.timeout_ms,
            MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS,
        )?;
        range::check("function retries", self.retries, 0..=MAX_RETRIES)?;
        range::check(
            "function calls_per_sandbox",
            self.calls_per_sandbox,
            1..=MAX_CALLS_PER_SANDBOX,
        )?;
        range::check(
            "function max_sandboxes",
            self.max_sandboxes,
            1..=MAX_SANDBOXES,
        )?;
        range::check("function warm", self.warm, 0..=self.max_sandboxes)?;
        if self.calls_per_sandbox > 1 && !self.reuse {
            return Err(Error::invalid(
                "calls_per_sandbox applies only with reuse = true",
            ));
        }

        let launch = &self.launch;
        if !launch.mounts.is_empty()
            || !launch.workspaces.is_empty()
            || !launch.published_ports.is_empty()
            || launch.readiness.is_some()
            || launch.restart != Policy::default()
            || launch.lifetime_ms.is_some()
            || launch.script_host
        {
            return Err(Error::invalid(
                "a function takes no volumes, workspaces, published ports, readiness check, restart policy, or lifetime",
            ));
        }

        if launch.datasets.iter().any(dataset::Mount::writes) {
            return Err(Error::invalid(
                "a function only reads datasets; write a new version from a job or a run",
            ));
        }

        if let Some(schedule) = &self.schedule {
            schedule.slots()?;
            if schedule.input.data.len() > MAX_INLINE_BYTES {
                return Err(Error::invalid(
                    "the input of a schedule holds at most 4 KiB",
                ));
            }
        }
        self.run().validate()
    }
}

impl Spec {
    pub fn run(&self) -> RunSpec {
        RunSpec {
            name: self.name.clone(),
            auto_remove: false,
            launch: self.launch.clone(),
        }
    }
}

named_enum! {
    // How the caller wrote the arguments. The value comes back the same way.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Format {
        // `{"args": [..], "kwargs": {..}}`
        #[default]
        Json = "json",
        Pickle = "pickle",
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payload {
    pub format: Format,

    #[serde(with = "capsid_core::encoding")]
    pub data: Vec<u8>,
}

impl Validate for Payload {
    fn validate(&self) -> Result<()> {
        if self.data.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::invalid(
                "the input or result of a call holds at most 1 MiB; put larger data in a bundle, a volume, or object storage",
            ));
        }
        Ok(())
    }
}

// Where the store has a payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stored {
    pub format: Format,

    pub content: Content,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Content {
    Inline(#[serde(with = "capsid_core::encoding")] Vec<u8>),

    File(ContentDigest),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub spec: Spec,

    // Removes the function unless someone renews it within this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ms: Option<u64>,
}

impl Validate for DeployRequest {
    fn validate(&self) -> Result<()> {
        if let Some(lease) = self.lease_ms {
            range::check("function lease_ms", lease, MIN_LEASE_MS..=MAX_LEASE_MS)?;
        }
        self.spec.validate()
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum State {
        Active = "active",
        Removing = "removing",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub length_ms: u64,

    pub expires_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Function {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: FunctionId,

    pub project: ProjectId,

    pub name: Name,

    pub state: State,

    // The revision that new calls get.
    pub revision: u32,

    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<Lease>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<schedule::State>,

    // Sandboxes in a row that failed to start.
    #[serde(default, skip_serializing_if = "is_default")]
    pub failures: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}

// What the sandboxes of a function run. A call keeps the revision that it was
// sent to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Revision {
    pub function: FunctionId,

    pub number: u32,

    pub spec: Spec,

    pub manifest: ContentDigest,

    pub sandbox: InstanceSpec,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum RunnerState {
        Starting = "starting",
        Idle = "idle",
        Busy = "busy",
        Retiring = "retiring",
        Removed = "removed",
    }
}

// A sandbox of a function.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Runner {
    pub function: FunctionId,

    pub revision: u32,

    pub run_request: RequestId,

    pub stop_request: RequestId,

    pub remove_request: RequestId,

    pub state: RunnerState,

    // When it asked for its first call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_since: Option<UnixMillis>,

    // Counts from the time that its sandbox was placed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_deadline: Option<UnixMillis>,
}

impl Runner {
    pub fn live(&self) -> bool {
        !matches!(self.state, RunnerState::Retiring | RunnerState::Removed)
    }
}

// The part of a sandbox's output that a call wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Place {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub output_from: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_to: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome<P = Stored> {
    Returned { value: P },

    // The function's own error, which its runner describes.
    Raised { error: P },

    TimedOut { timeout_ms: u64 },

    Failed { reason: String },

    Cancelled,
}

impl<P> Outcome<P> {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Returned { .. } => "returned",
            Self::Raised { .. } => "raised",
            Self::TimedOut { .. } => "timed out",
            Self::Failed { .. } => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn payload(&self) -> Option<&P> {
        match self {
            Self::Returned { value } => Some(value),
            Self::Raised { error } => Some(error),
            _ => None,
        }
    }

    pub fn try_map<Q, E>(self, map: impl FnOnce(P) -> Result<Q, E>) -> Result<Outcome<Q>, E> {
        Ok(match self {
            Self::Returned { value } => Outcome::Returned { value: map(value)? },
            Self::Raised { error } => Outcome::Raised { error: map(error)? },
            Self::TimedOut { timeout_ms } => Outcome::TimedOut { timeout_ms },
            Self::Failed { reason } => Outcome::Failed { reason },
            Self::Cancelled => Outcome::Cancelled,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CallState {
    Queued {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        not_before: Option<UnixMillis>,
    },

    Running {
        started_at: UnixMillis,
    },

    Finished {
        finished_at: UnixMillis,

        outcome: Outcome,
    },

    // Its result was kept for as long as the caller asked.
    Expired {
        expired_at: UnixMillis,
    },
}

impl CallState {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Queued { .. } => "queued",
            Self::Running { .. } => "running",
            Self::Finished { .. } => "finished",
            Self::Expired { .. } => "expired",
        }
    }

    pub fn unfinished(&self) -> bool {
        matches!(self, Self::Queued { .. } | Self::Running { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub id: CallId,

    pub project: ProjectId,

    pub function: FunctionId,

    pub function_name: Name,

    pub revision: u32,

    pub submitted_at: UnixMillis,

    // How long the result stays after the call finished.
    pub keep_ms: u64,

    // Who sent it, and the project that they sent it from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<Principal>,

    pub from: ProjectId,

    // Sent by the function's schedule.
    #[serde(default, skip_serializing_if = "is_default")]
    pub scheduled: bool,

    pub state: CallState,

    // Attempts that the function itself failed, and those that its sandbox did.
    #[serde(default, skip_serializing_if = "is_default")]
    pub errors: u16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub losses: u16,

    // Where the last attempt ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Place>,

    // Gone once the call finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Stored>,
}

// The caller picks the ID, so that it can send the same call again when it
// doesn't know whether the first request arrived.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewCall<P = Payload> {
    pub id: CallId,

    pub input: P,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest<P = Payload> {
    pub calls: Vec<NewCall<P>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_ms: Option<u64>,

    // Nobody waits for these, so calls that someone waits for go first.
    #[serde(default, skip_serializing_if = "is_default")]
    pub batch: bool,
}

impl Validate for SubmitRequest {
    fn validate(&self) -> Result<()> {
        check_batch(self.calls.len())?;
        if let Some(keep) = self.keep_ms {
            range::check("keep_ms", keep, MINUTE_MS..=MAX_KEEP_MS)?;
        }

        let ids: BTreeSet<_> = self.calls.iter().map(|call| call.id).collect();
        if ids.len() != self.calls.len() {
            return Err(Error::invalid("two calls of a request have the same ID"));
        }

        for call in &self.calls {
            call.input.validate()?;
        }

        let bytes: usize = self.calls.iter().map(|call| call.input.data.len()).sum();
        if bytes > MAX_BATCH_BYTES {
            return Err(Error::invalid(
                "the calls of one request hold at most 1.25 MiB of input; send them in several",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submitted {
    // Finds the results even after the function is removed.
    pub function: FunctionId,

    pub revision: u32,

    // How many calls the sender should have open at most, which keeps every
    // sandbox busy without a long queue.
    pub window: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnswersRequest {
    pub calls: BTreeSet<CallId>,

    // Calls whose results the caller has and nobody needs any more.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub received: BTreeSet<CallId>,

    #[serde(default)]
    pub wait_ms: u64,
}

impl Validate for AnswersRequest {
    fn validate(&self) -> Result<()> {
        if self.calls.len().max(self.received.len()) > MAX_BATCH {
            return Err(batch_size());
        }

        range::check("wait_ms", self.wait_ms, 0..=MAX_WAIT_MS)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answer {
    pub call: CallId,

    // `None` once the result expired.
    pub outcome: Option<Outcome<Payload>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Place>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelRequest {
    pub calls: BTreeSet<CallId>,
}

impl Validate for CancelRequest {
    fn validate(&self) -> Result<()> {
        check_batch(self.calls.len())
    }
}

fn check_batch(calls: usize) -> Result<()> {
    if calls == 0 || calls > MAX_BATCH {
        return Err(batch_size());
    }
    Ok(())
}

fn batch_size() -> Error {
    Error::invalid(format!("a request names 1 to {MAX_BATCH} calls"))
}

// What a runner gets when it asks for a call.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Work<P = Payload> {
    pub call: CallId,

    // 1 for the first attempt.
    pub attempt: u16,

    pub input: P,

    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Next<P = Payload> {
    Call(Work<P>),

    Wait,

    // The sandbox has done its part and may exit.
    Stop,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Verdict {
        Returned = "returned",
        Raised = "raised",
        // An error that another attempt would only repeat.
        Fatal = "fatal",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report<P = Payload> {
    pub call: CallId,

    pub verdict: Verdict,

    pub payload: P,

    // The length of the sandbox's output.
    pub output_to: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Counts {
    pub queued: u64,

    pub running: u64,

    pub starting: u64,

    pub idle: u64,

    pub busy: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Summary {
    #[serde(flatten)]
    pub function: Function,

    pub counts: Counts,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub function: Function,

    pub revision: Revision,

    pub counts: Counts,

    pub runners: Vec<RunnerInspection>,

    // The latest first.
    pub calls: Vec<Call>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerInspection {
    pub runner: Runner,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

    // Why its sandbox has not started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}
