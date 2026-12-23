use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{
    is_default, named_enum, one, range, string_newtype,
    units::{DAY_MS, KIB, MIB, MINUTE_MS, SECOND_MS, bytes_usize},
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

pub(crate) const MAX_FUNCTIONS: u64 = 1024;

pub const MAX_SANDBOXES: u16 = 256;

// The sandboxes of one function that start at the same time.
pub const MAX_STARTING: usize = 16;

// The calls of every project that have yet to finish.
pub const MAX_UNFINISHED_CALLS: u64 = 100_000;

// The calls that are sent, waited for, or cancelled together.
pub const MAX_BATCH: usize = 256;

// Larger inputs and results are files beside the store.
pub const MAX_INLINE_BYTES: usize = bytes_usize(4 * KIB);

pub const MAX_PAYLOAD_BYTES: usize = MAX_RESULT_BYTES;

// So a value has at most 100 MiB.
pub const MAX_PARTS: usize = 100;

// The inputs of one request, and the results of one answer.
pub const MAX_BATCH_BYTES: usize = MAX_PAYLOAD_BYTES + MAX_PAYLOAD_BYTES / 4;

pub const MAX_WAIT_MS: u64 = 30 * SECOND_MS;

pub const MAX_RETRIES: u16 = 10;

const MAX_CALLS_PER_SANDBOX: u16 = 64;

pub(crate) const MIN_TIMEOUT_MS: u64 = 100;

pub(crate) const MAX_TIMEOUT_MS: u64 = DAY_MS;

pub const DEFAULT_KEEP_MS: u64 = DAY_MS;

const MAX_KEEP_MS: u64 = 7 * DAY_MS;

// How long an expired call still says so.
pub const EXPIRED_RETENTION_MS: u64 = 7 * DAY_MS;

pub(crate) const MIN_SETUP_TIMEOUT_MS: u64 = SECOND_MS;

pub(crate) const MAX_SETUP_TIMEOUT_MS: u64 = 60 * MINUTE_MS;

pub(crate) const MIN_IDLE_MS: u64 = SECOND_MS;

pub(crate) const MAX_IDLE_MS: u64 = DAY_MS;

const MIN_AGE_MS: u64 = MINUTE_MS;

const MAX_AGE_MS: u64 = 30 * DAY_MS;

// Revisions before the current one that a rollback can choose from.
pub const KEPT_REVISIONS: u32 = 10;

const MAX_PARAMETERS: usize = 16;

const MAX_PARAMETER_BYTES: usize = bytes_usize(KIB);

const MAX_PARAMETER_SETS: u16 = 256;

// The part of a traceback that says why a setup failed.
pub const MAX_SETUP_ERROR_BYTES: usize = bytes_usize(8 * KIB);

// How much of a stream a worker holds for a reader that is behind.
pub const MAX_STREAM_BYTES: usize = bytes_usize(MIB);

// What a sandbox that has parameters finds in its environment, as JSON.
pub const PARAMETERS_VARIABLE: &str = "CAPSID_PARAMETERS";

// The length of a mark, which is the ID of a call in brackets and a space.
pub const MARK_BYTES: usize = 39;

// How often a call moves on from sandboxes that were lost, preempted, or
// drained; the function's own errors count against `retries`.
pub const MAX_LOSSES: u16 = 10;

// Sandboxes in a row that failed to start, after which the waiting calls fail.
pub const MAX_START_FAILURES: u32 = 5;

const MIN_LEASE_MS: u64 = 10 * SECOND_MS;

// The steps, sleeps, and waits for a message that one call records, and the
// messages it holds. Every re-run of the call reads its steps again, so the
// number bounds that work as well as the record.
pub const MAX_STEPS: u64 = 1000;

// The result of a step, and a message, in one value without parts.
pub const MAX_STEP_BYTES: usize = MAX_PAYLOAD_BYTES;

// The longest sleep, and the longest wait for a message.
pub const MAX_SLEEP_MS: u64 = 30 * DAY_MS;

const MAX_STEP_NAME_BYTES: usize = 256;

const MAX_LEASE_MS: u64 = DAY_MS;

fn default_timeout_ms() -> u64 {
    5 * MINUTE_MS
}

fn default_max_sandboxes() -> u16 {
    32
}

fn default_setup_timeout_ms() -> u64 {
    5 * MINUTE_MS
}

fn default_idle_ms() -> u64 {
    MINUTE_MS
}

fn default_parameter_sets() -> u16 {
    8
}

// The values that a sandbox was set up with, such as the size of a model. Each
// set of values has sandboxes of its own.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct Parameters(pub BTreeMap<String, String>);

impl Parameters {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Validate for Parameters {
    fn validate(&self) -> Result<()> {
        let bytes: usize = self
            .0
            .iter()
            .map(|(name, value)| name.len() + value.len())
            .sum();
        if self.0.len() > MAX_PARAMETERS || bytes > MAX_PARAMETER_BYTES {
            return Err(Error::invalid(format!(
                "a call has at most {MAX_PARAMETERS} parameters with {MAX_PARAMETER_BYTES} bytes together"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "FunctionSpec"))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // How long one attempt at a call may take.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub retries: u16,

    // How long a sandbox may take from its start until it asks for a call, such
    // as to load a model.
    #[serde(default = "default_setup_timeout_ms")]
    pub setup_timeout_ms: u64,

    // How long a sandbox beyond the warm ones waits for another call.
    #[serde(default = "default_idle_ms")]
    pub idle_ms: u64,

    // Replaces a reused sandbox once it is this old.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_ms: Option<u64>,

    // Lets a sandbox take another call after its first.
    #[serde(default, skip_serializing_if = "is_default")]
    pub reuse: bool,

    // The calls that a reused sandbox runs at the same time.
    #[serde(default = "one::<u16>")]
    pub calls_per_sandbox: u16,

    // Adds a sandbox once the others have this many calls each, although they
    // take up to `calls_per_sandbox`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_calls: Option<u16>,

    // The sets of parameters that have sandboxes at the same time.
    #[serde(default = "default_parameter_sets")]
    pub max_parameter_sets: u16,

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

    // The program stops itself with SIGSTOP once it is set up. Workers save a
    // sandbox then, and start later ones from that.
    #[serde(default, skip_serializing_if = "is_default")]
    pub snapshot: bool,

    #[serde(flatten)]
    pub launch: Launch,
}

// Calls the function at each slot of a cron pattern.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            "timeout_ms",
            self.timeout_ms,
            MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS,
        )?;
        range::check("retries", self.retries, 0..=MAX_RETRIES)?;
        range::check(
            "calls_per_sandbox",
            self.calls_per_sandbox,
            1..=MAX_CALLS_PER_SANDBOX,
        )?;
        range::check("max_sandboxes", self.max_sandboxes, 1..=MAX_SANDBOXES)?;
        range::check("warm", self.warm, 0..=self.max_sandboxes)?;
        range::check(
            "setup_timeout_ms",
            self.setup_timeout_ms,
            MIN_SETUP_TIMEOUT_MS..=MAX_SETUP_TIMEOUT_MS,
        )?;
        range::check("idle_ms", self.idle_ms, MIN_IDLE_MS..=MAX_IDLE_MS)?;
        range::check(
            "max_parameter_sets",
            self.max_parameter_sets,
            1..=MAX_PARAMETER_SETS,
        )?;
        if let Some(age) = self.max_age_ms {
            range::check("max_age_ms", age, MIN_AGE_MS..=MAX_AGE_MS)?;
        }

        if let Some(target) = self.target_calls {
            range::check("target_calls", target, 1..=self.calls_per_sandbox)?;
        }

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
        {
            return Err(Error::invalid(
                "a function takes no volumes, workspaces, published ports, readiness check, restart policy, or lifetime",
            ));
        }

        if launch.pull_policy.is_some() {
            return Err(Error::invalid(
                "a function takes no pull_policy; its image is pulled or imported before the deploy",
            ));
        }

        launch
            .placement
            .check_without_replicas("a function's sandboxes")?;

        if self.reuse && launch.datasets.iter().any(dataset::Mount::writes) {
            return Err(Error::invalid(
                "a new version of a dataset is published when its sandbox ends; a function that writes one can't reuse sandboxes",
            ));
        }

        if let Some(schedule) = &self.schedule {
            schedule.slots()?;
            if schedule.input.data.len() > MAX_INLINE_BYTES || !schedule.input.parts.is_empty() {
                return Err(Error::invalid(format!(
                    "the input of a schedule holds at most {MAX_INLINE_BYTES} bytes, without parts"
                )));
            }
        }
        self.run().validate()
    }
}

impl Spec {
    // The calls that each sandbox should have before another one starts.
    pub fn target_calls(&self) -> u16 {
        self.target_calls.unwrap_or(self.calls_per_sandbox)
    }

    pub fn run(&self) -> RunSpec {
        RunSpec::new(self.name.clone(), self.launch.clone())
    }
}

named_enum! {
    // How the caller wrote the arguments. The value comes back the same way.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Format {
        // `{"args": [..], "kwargs": {..}}`
        #[default]
        Json = "json",
        Pickle = "pickle",
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Payload {
    pub format: Format,

    #[serde(
        default,
        with = "capsid_core::encoding",
        skip_serializing_if = "Vec::is_empty"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data: Vec<u8>,

    // In place of `data`, the parts of a larger value, which were sent before.
    // Each but the last has `MAX_PAYLOAD_BYTES`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<ContentDigest>,
}

impl Validate for Payload {
    fn validate(&self) -> Result<()> {
        if self.data.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::invalid(format!(
                "the input or result of a call holds at most {MAX_PAYLOAD_BYTES} bytes; send a larger one in parts"
            )));
        }

        if (!self.parts.is_empty() && !self.data.is_empty()) || self.parts.len() > MAX_PARTS {
            return Err(Error::invalid(format!(
                "a value has data or at most {MAX_PARTS} parts"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Part {
    #[serde(with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data: Vec<u8>,
}

impl Validate for Part {
    fn validate(&self) -> Result<()> {
        range::check(
            "the size of a value's part in bytes",
            self.data.len(),
            1..=MAX_PAYLOAD_BYTES,
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeptPart {
    pub digest: ContentDigest,
}

// Asks for one part of what a call returned.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PartRequest {
    pub call: CallId,

    pub index: usize,
}

// Where the store has a payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Stored {
    pub format: Format,

    pub content: Content,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "FunctionContent"))]
#[serde(rename_all = "snake_case")]
pub enum Content {
    Inline(
        #[serde(with = "capsid_core::encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        Vec<u8>,
    ),

    File(ContentDigest),

    Parts(Vec<ContentDigest>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            range::check("lease_ms", lease, MIN_LEASE_MS..=MAX_LEASE_MS)?;
        }
        self.spec.validate()
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "FunctionState"))]
    pub enum State {
        Active = "active",
        Removing = "removing",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub length_ms: u64,

    pub expires_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

    // These start from the spec, and `capsid function scale` changes them.
    pub warm: u16,

    pub max_sandboxes: u16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub pace: Pace,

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

impl Function {
    // Lets sandboxes start again at once after some that failed to.
    pub fn clear_failures(&mut self) {
        self.failures = 0;
        self.retry_at = None;
        self.blocked = None;
    }
}

// In a sandbox that runs several calls at the same time, the SDK's runner starts
// each line of output with a mark. Returns the call, and the line without it.
pub fn marked(line: &[u8]) -> Option<(CallId, &[u8])> {
    let (mark, rest) = line.split_at_checked(MARK_BYTES)?;
    let id = mark.strip_prefix(b"[")?.strip_suffix(b"] ")?;
    let call = str::from_utf8(id).ok()?.parse().ok()?;
    Some((call, rest))
}

// How long things took of late; zero until something was measured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Pace {
    // From the choice of a worker until the sandbox asks for a call.
    pub setup_ms: u64,

    pub call_ms: u64,
}

impl Pace {
    // Recent times count more than older ones.
    pub fn smooth(old: u64, sample: u64) -> u64 {
        const WEIGHT: u64 = 4;
        match old {
            0 => sample,
            old => old.saturating_mul(WEIGHT - 1).saturating_add(sample) / WEIGHT,
        }
    }

    // The calls that `slots` finish while another sandbox gets ready.
    pub fn finished_meanwhile(self, slots: usize) -> usize {
        if self.setup_ms == 0 || self.call_ms == 0 {
            return 0;
        }

        let each = usize::try_from(self.setup_ms / self.call_ms).unwrap_or(0);
        slots.saturating_mul(each)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ScaleRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm: Option<u16>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_sandboxes: Option<u16>,
}

// Deploys an earlier revision again, the one before the current without a
// number.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u32>,
}

// What the sandboxes of a function run. A call keeps the revision that it was
// sent to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Runner {
    pub function: FunctionId,

    pub revision: u32,

    pub run_request: RequestId,

    pub stop_request: RequestId,

    pub remove_request: RequestId,

    pub state: RunnerState,

    #[serde(default, skip_serializing_if = "Parameters::is_empty")]
    pub parameters: Parameters,

    // When it got a worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed_at: Option<UnixMillis>,

    // When it asked for its first call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_since: Option<UnixMillis>,

    // Counts from the time that its program started, so copying an image or a
    // dataset doesn't use it up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_deadline_at: Option<UnixMillis>,
}

impl Runner {
    pub fn live(&self) -> bool {
        !matches!(self.state, RunnerState::Retiring | RunnerState::Removed)
    }
}

// The part of a sandbox's output that a call wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Place {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub output_from: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_to: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "{P}Outcome"))]
pub enum Outcome<P = Stored> {
    Returned { value: P },

    // The function's own error, which its runner describes.
    Raised { error: P },

    TimedOut { timeout_ms: u64 },

    Failed { reason: String },

    Cancelled,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum OutcomeKind {
        Returned = "returned",
        Raised = "raised",
        TimedOut = "timed_out",
        Failed = "failed",
        Cancelled = "cancelled",
    }
}

impl<P> Outcome<P> {
    pub fn kind(&self) -> OutcomeKind {
        match self {
            Self::Returned { .. } => OutcomeKind::Returned,
            Self::Raised { .. } => OutcomeKind::Raised,
            Self::TimedOut { .. } => OutcomeKind::TimedOut,
            Self::Failed { .. } => OutcomeKind::Failed,
            Self::Cancelled => OutcomeKind::Cancelled,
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum CallStateKind {
        Queued = "queued",
        Running = "running",
        Finished = "finished",
        Expired = "expired",
    }
}

impl CallState {
    pub fn kind(&self) -> CallStateKind {
        match self {
            Self::Queued { .. } => CallStateKind::Queued,
            Self::Running { .. } => CallStateKind::Running,
            Self::Finished { .. } => CallStateKind::Finished,
            Self::Expired { .. } => CallStateKind::Expired,
        }
    }

    pub fn unfinished(&self) -> bool {
        matches!(self, Self::Queued { .. } | Self::Running { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

    #[serde(default, skip_serializing_if = "Parameters::is_empty")]
    pub parameters: Parameters,

    #[serde(default, skip_serializing_if = "is_default")]
    pub stream: bool,

    // Someone has a part of the stream, so the call can't start over.
    #[serde(default, skip_serializing_if = "is_default")]
    pub read: bool,

    pub state: CallState,

    // Attempts that the function itself failed, and those that its sandbox did.
    #[serde(default, skip_serializing_if = "is_default")]
    pub errors: u16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub losses: u16,

    // Where the last attempt ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Place>,

    // What a queued call sleeps or waits for, or a running one asked to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<Waiting>,

    // Gone once the call finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Stored>,
}

// The caller picks the ID, so that it can send the same call again when it
// doesn't know whether the first request arrived.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NewCall<P = Payload> {
    pub id: CallId,

    pub input: P,

    #[serde(default, skip_serializing_if = "Parameters::is_empty")]
    pub parameters: Parameters,

    // The caller reads what the call yields while it runs.
    #[serde(default, skip_serializing_if = "is_default")]
    pub stream: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            call.parameters.validate()?;
        }

        let bytes: usize = self.calls.iter().map(|call| call.input.data.len()).sum();
        if bytes > MAX_BATCH_BYTES {
            return Err(Error::invalid(format!(
                "the calls of one request hold at most {MAX_BATCH_BYTES} bytes of input; send them in several"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            return Err(Error::invalid(format!(
                "a request names at most {MAX_BATCH} calls"
            )));
        }

        range::check("wait_ms", self.wait_ms, 0..=MAX_WAIT_MS)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Answer {
    pub call: CallId,

    // `None` once the result expired.
    pub outcome: Option<Outcome<Payload>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Place>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    range::check("the number of calls in a request", calls, 1..=MAX_BATCH)?;
    Ok(())
}

// What a runner gets when it asks for a call.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Work<P = Payload> {
    pub call: CallId,

    // 1 for the first attempt.
    pub attempt: u16,

    pub input: P,

    pub timeout_ms: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub stream: bool,
}

// Asks for what a call has yielded past `offset`, and says that the caller has
// what came before.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StreamRequest {
    pub call: CallId,

    // The attempt that the earlier parts came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,

    #[serde(default)]
    pub offset: u64,

    #[serde(default)]
    pub wait_ms: u64,
}

impl Validate for StreamRequest {
    fn validate(&self) -> Result<()> {
        range::check("wait_ms", self.wait_ms, 0..=MAX_WAIT_MS)?;
        if self.offset > 0 && self.attempt.is_none() {
            return Err(Error::invalid(
                "name the attempt whose stream the offset is in",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StreamPage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,

    // Where the next request goes on.
    pub offset: u64,

    #[serde(
        default,
        with = "capsid_core::encoding",
        skip_serializing_if = "Vec::is_empty"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data: Vec<u8>,

    // How the call ended; nothing follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Answer>,
}

// A part of a stream that a sandbox sends.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StreamPart {
    pub offset: u64,

    #[serde(default, with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data: Vec<u8>,

    #[serde(default)]
    pub ends: bool,

    #[serde(default)]
    pub wait_ms: u64,
}

impl Validate for StreamPart {
    fn validate(&self) -> Result<()> {
        if self.data.len() > MAX_STREAM_BYTES {
            return Err(Error::invalid(format!(
                "a part of a stream has at most {MAX_STREAM_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Written {
    // How far the worker has the stream.
    pub offset: u64,

    // Whether it took the part, and at the end, whether the reader has it all.
    pub done: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Next<P = Payload> {
    Call(Work<P>),

    Wait,

    // The sandbox has done its part and may exit.
    Stop,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Verdict {
        Returned = "returned",
        Raised = "raised",
        // An error that another attempt would only repeat.
        Fatal = "fatal",
        // The runner ended the call at its timeout; the others go on.
        TimedOut = "timed_out",
        // The sandbox stops before the call is done, and another one runs it.
        HandedBack = "handed_back",
        // The call sleeps or waits for a message, which it asked for before,
        // and runs again from the start once that is over.
        Suspended = "suspended",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Report<P = Payload> {
    pub call: CallId,

    pub verdict: Verdict,

    pub payload: P,

    // The length of the sandbox's output.
    pub output_to: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Counts {
    pub queued: u64,

    pub running: u64,

    pub starting: u64,

    pub idle: u64,

    pub busy: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Summary {
    #[serde(flatten)]
    pub function: Function,

    pub counts: Counts,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RunnerInspection {
    pub runner: Runner,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

    // What it waits for before it can take a call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,
}

// Why a call is out of its sandbox until a time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "FunctionWaiting"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Waiting {
    Sleep { name: StepName, until: UnixMillis },

    // It runs again at `until` without the message.
    Message { name: StepName, until: UnixMillis },
}

impl Waiting {
    pub fn until(&self) -> UnixMillis {
        match self {
            Self::Sleep { until, .. } | Self::Message { until, .. } => *until,
        }
    }
}

string_newtype! {
    // Names a step, a sleep, or a message within one call. Renaming a step
    // runs it again.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct StepName(String);
    error = Error;
}

capsid_core::sql_text!(StepName);

impl StepName {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty()
            || value.len() > MAX_STEP_NAME_BYTES
            || value.chars().any(char::is_control)
        {
            return Err(Error::invalid(format!(
                "a step name has 1 to {MAX_STEP_NAME_BYTES} bytes without control characters"
            )));
        }
        Ok(Self(value))
    }
}

named_enum! {
    // What a row of a call's steps is: names of different kinds don't meet.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StepKind {
        Step = "step",
        Sleep = "sleep",
        Message = "message",
    }
}

capsid_core::sql_text!(StepKind);

// What a call recorded under a name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Recorded<P = Stored> {
    // A step's result, or the message that a wait received.
    Value { value: P },

    Sleep { until: UnixMillis },

    // A wait for a message that is still open, and when it gives up.
    Receiving { until: UnixMillis },

    TimedOut,
}

// A step's result, or a message: one value of at most `MAX_STEP_BYTES`.
pub fn check_step_value(value: &Payload) -> Result<()> {
    if !value.parts.is_empty() || value.data.len() > MAX_STEP_BYTES {
        return Err(Error::invalid(format!(
            "a step's result and a message hold at most {MAX_STEP_BYTES} bytes, without parts"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SleepRequest {
    pub ms: u64,
}

impl Validate for SleepRequest {
    fn validate(&self) -> Result<()> {
        range::check("ms", self.ms, 0..=MAX_SLEEP_MS)?;
        Ok(())
    }
}

// Whether a sleep is over; a call whose sleep isn't reports `suspended`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Slept {
    pub until: UnixMillis,

    pub done: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReceiveRequest {
    pub timeout_ms: u64,
}

impl Validate for ReceiveRequest {
    fn validate(&self) -> Result<()> {
        range::check("timeout_ms", self.timeout_ms, 0..=MAX_SLEEP_MS)?;
        Ok(())
    }
}

// What a wait for a message found. A call that is still `waiting` reports
// `suspended`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Receipt<P = Payload> {
    Message { value: P },

    TimedOut,

    Waiting { until: UnixMillis },
}

// A message for a call, which a wait of the same name receives.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SendRequest<P = Payload> {
    pub call: CallId,

    pub name: StepName,

    pub value: P,
}

impl Validate for SendRequest {
    fn validate(&self) -> Result<()> {
        check_step_value(&self.value)
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_function_refuses_what_a_deploy_would_ignore() -> Result {
        let spec = |field: &str, value: serde_json::Value| -> Result<Spec> {
            let mut spec = serde_json::json!({
                "name": "square", "image": "python",
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
            });
            spec[field] = value;
            Ok(serde_json::from_value(spec)?)
        };
        spec("placement", serde_json::json!({"labels": {"zone": "a"}}))?.validate()?;
        for (field, value) in [
            ("pull_policy", serde_json::json!("missing")),
            ("pull_policy", serde_json::json!("never")),
            ("placement", serde_json::json!({"spread": "zone"})),
            ("placement", serde_json::json!({"max_per_worker": 1})),
        ] {
            let refused = spec(field, value.clone())?.validate();
            assert!(refused.is_err(), "accepted {field} = {value}");
        }
        Ok(())
    }
}
