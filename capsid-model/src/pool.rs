use std::collections::BTreeMap;

use capsid_core::{
    is_default, named_enum, one, range,
    units::{DAY_MS, HOUR_MS, MINUTE_MS},
};
use capsid_protocol::{ContentDigest, Probe, claim::Settings};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, EgressPolicy, Instance, InstanceId, InstanceSpec, Launch, LeaseId, Name, NodeId,
    PoolId, ProjectId, PullPolicy, RequestId, Resources, RunSpec, Runtime, Validate,
    access::Principal,
    ca,
    cluster::Labels,
    dataset,
    error::{Error, Result},
    placement::Rules,
    run::RunIntent,
    secrets::validate_secrets,
    time::UnixMillis,
};

pub(crate) const MAX_POOLS: u64 = 32;

pub const MAX_MEMBERS: u16 = 256;

// The most members that are not removed across every pool in the cluster.
pub const MAX_LIVE_MEMBERS: u64 = 4096;

pub const MAX_REQUESTS: u32 = 8192;

pub const MAX_WAITERS: u32 = 64;

pub const MAX_WAIT_MS: u64 = 5 * MINUTE_MS;

// How long a claim waits for a member unless it says.
const DEFAULT_WAIT_MS: u64 = MINUTE_MS;

// The members of one pool that start at the same time.
pub const MAX_STARTING: usize = 4;

const MAX_BUFFER_PERCENT: u16 = 1000;

pub(crate) const MAX_LEASE_MS: u64 = DAY_MS;

const MIN_READY_TIMEOUT_MS: u64 = 100;

const MAX_READY_TIMEOUT_MS: u64 = 5 * MINUTE_MS;

// Consecutive member failures after which replenishment waits for a resume.
pub const MAX_REPLENISH_FAILURES: u32 = 5;

fn default_max_total() -> u16 {
    2
}

fn default_lease_ms() -> u64 {
    15 * MINUTE_MS
}

fn default_max_lease_ms() -> u64 {
    HOUR_MS
}

fn default_ready_timeout_ms() -> u64 {
    MINUTE_MS
}

named_enum! {
    // What a claim does when no member is ready.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum OnEmpty {
        // Starts a member for the claim, which waits for it.
        #[default]
        Start = "start",
        // Waits for a member that the pool starts anyway.
        Wait = "wait",
        Fail = "fail",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // A prepared image; a pool never pulls.
    pub image: String,

    #[serde(default = "one::<u16>")]
    pub ready: u16,

    // The most members that wait when `buffer_percent` asks for more than
    // `ready`; only `max_total` bounds them without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_max: Option<u16>,

    // The members to keep waiting, as a share of the claimed ones.
    #[serde(default, skip_serializing_if = "is_default")]
    pub buffer_percent: u16,

    #[serde(default = "default_max_total")]
    pub max_total: u16,

    #[serde(default)]
    pub on_empty: OnEmpty,

    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,

    #[serde(default = "default_max_lease_ms")]
    pub max_lease_ms: u64,

    #[serde(default = "default_ready_timeout_ms")]
    pub ready_timeout_ms: u64,

    #[serde(default, skip_serializing_if = "is_default")]
    pub runtime: Runtime,

    #[serde(default)]
    pub resources: Resources,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default)]
    pub argv: Vec<String>,

    #[serde(default)]
    pub environment: BTreeMap<String, String>,

    #[serde(default)]
    pub readiness: Option<Probe>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub placement: Rules,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub datasets: Vec<dataset::Mount>,
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        range::check("max_total", self.max_total, 1..=MAX_MEMBERS)?;
        range::check("ready", self.ready, 0..=self.max_total)?;
        if let Some(max) = self.ready_max {
            range::check("ready_max", max, self.ready..=self.max_total)?;
        }

        range::check(
            "buffer_percent",
            self.buffer_percent,
            0..=MAX_BUFFER_PERCENT,
        )?;
        range::check("max_lease_ms", self.max_lease_ms, 1..=MAX_LEASE_MS)?;
        range::check("lease_ms", self.lease_ms, 1..=self.max_lease_ms)?;
        range::check(
            "ready_timeout_ms",
            self.ready_timeout_ms,
            MIN_READY_TIMEOUT_MS..=MAX_READY_TIMEOUT_MS,
        )?;

        if self.datasets.iter().any(dataset::Mount::writes) {
            return Err(Error::invalid(
                "a pool only reads datasets; write a new version from a job or a run",
            ));
        }
        self.run().validate()
    }
}

impl Spec {
    // How many members should wait while `claimed` are in use.
    pub fn target(&self, claimed: usize) -> usize {
        let share = (claimed * usize::from(self.buffer_percent)).div_ceil(100);
        share
            .max(usize::from(self.ready))
            .min(usize::from(self.ready_max.unwrap_or(self.max_total)))
    }

    pub fn wait_ms(&self, request: &ClaimRequest) -> u64 {
        match self.on_empty {
            OnEmpty::Fail => 0,
            OnEmpty::Start | OnEmpty::Wait => request.wait_ms.unwrap_or(DEFAULT_WAIT_MS),
        }
    }

    pub fn run(&self) -> RunSpec {
        RunSpec::new(
            self.name.clone(),
            Launch {
                pull_policy: Some(PullPolicy::Never),
                argv: self.argv.clone(),
                environment: self.environment.clone(),
                readiness: self.readiness.clone(),
                egress: self.egress,
                runtime: self.runtime,
                resources: self.resources.clone(),
                placement: self.placement.clone(),
                datasets: self.datasets.clone(),
                ..Launch::new(self.image.clone())
            },
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,

    // Replaces every waiting member of an older revision at once, rather than
    // one at a time.
    #[serde(default, skip_serializing_if = "is_default")]
    pub recreate: bool,
}

impl Validate for DeployRequest {
    fn validate(&self) -> Result<()> {
        self.spec.validate()
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum State {
        Active = "active",
        Paused = "paused",
        Removing = "removing",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Pool {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: PoolId,

    pub project: ProjectId,

    pub request_id: RequestId,

    pub spec: Spec,

    pub manifest: ContentDigest,

    pub sandbox: InstanceSpec,

    // Counts the deploys that changed what a member runs.
    pub revision: u32,

    pub state: State,

    pub force: bool,

    pub failures: u32,

    pub retry_at: Option<UnixMillis>,

    pub blocked: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    Pause,

    Resume,

    Capacity { ready: u16, max_total: u16 },

    Remove { force: bool },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ChangeRequest {
    pub request_id: RequestId,

    pub change: Change,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemberState {
    Starting,

    Ready,

    Assigned { claim: RequestId },

    Retiring,

    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub pool: PoolId,

    pub revision: u32,

    pub run_request: RequestId,

    pub stop_request: RequestId,

    pub remove_request: RequestId,

    pub state: MemberState,

    pub ready_deadline_at: Option<UnixMillis>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub member: RequestId,

    pub instance: InstanceId,

    pub attempt: AttemptId,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum End {
        Released = "released",
        Expired = "expired",
        Exited = "exited",
        Uncertain = "uncertain",
        Removed = "removed",
        Cancelled = "cancelled",
        TimedOut = "timed_out",
        Unavailable = "unavailable",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ClaimState {
    Waiting,

    // The member's worker was asked to hold it for this claim, and may have
    // done so, so the member never goes back to the pool.
    Reserved {
        selection: Selection,

        answer_by: UnixMillis,
    },

    Active {
        selection: Selection,

        expires_at: UnixMillis,

        // The renewal that the worker confirmed last.
        renewal: u32,
    },

    Retiring {
        selection: Selection,

        reason: End,
    },

    Ended {
        selection: Option<Selection>,

        reason: End,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClaimRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub lease_ms: Option<u64>,

    // `DEFAULT_WAIT_MS` without one.
    #[serde(default)]
    pub wait_ms: Option<u64>,

    // Who or what the claim is for, as `capsid pool inspect` shows it.
    #[serde(default, skip_serializing_if = "is_default")]
    pub labels: Labels,

    // Takes the sandbox off the network that the pool's members have.
    #[serde(default, skip_serializing_if = "is_default")]
    pub no_egress: bool,

    #[serde(default, skip_serializing_if = "Settings::is_empty")]
    pub settings: Settings,
}

impl ClaimRequest {
    pub fn new(request_id: RequestId) -> Self {
        Self {
            request_id,
            lease_ms: None,
            wait_ms: None,
            labels: Labels::default(),
            no_egress: false,
            settings: Settings::default(),
        }
    }
}

impl Validate for ClaimRequest {
    fn validate(&self) -> Result<()> {
        self.settings.validate()?;
        ca::validate_delivery(&self.settings.identity)?;
        validate_secrets(&self.settings.secrets, &self.settings.environment)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RenewRequest {
    // The lease's new length from now on; its old length without one.
    #[serde(default)]
    pub lease_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub id: LeaseId,

    pub pool: PoolId,

    pub request: ClaimRequest,

    pub lease_ms: u64,

    // Counts the renewals that were asked for.
    pub renewal: u32,

    // Until when it waits for a member.
    pub deadline_at: UnixMillis,

    pub state: ClaimState,

    // Why it got no member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl Claim {
    // Whether the caller can be answered.
    pub fn settled(&self) -> bool {
        match self.state {
            ClaimState::Waiting | ClaimState::Reserved { .. } => false,
            ClaimState::Active { renewal, .. } => renewal == self.renewal,
            ClaimState::Retiring { .. } | ClaimState::Ended { .. } => true,
        }
    }

    pub fn selection(&self) -> Option<&Selection> {
        match &self.state {
            ClaimState::Waiting => None,
            ClaimState::Reserved { selection, .. }
            | ClaimState::Active { selection, .. }
            | ClaimState::Retiring { selection, .. } => Some(selection),
            ClaimState::Ended { selection, .. } => selection.as_ref(),
        }
    }
}

// Asks a worker to hold a member for a claim and to stop it once the lease
// ends. The lease starts when the worker records it, and again for each renewal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Arm {
    pub lease: LeaseId,

    pub attempt: AttemptId,

    pub lease_ms: u64,

    pub renewal: u32,

    #[serde(default, skip_serializing_if = "is_default")]
    pub no_egress: bool,

    #[serde(default, skip_serializing_if = "Settings::is_empty")]
    pub settings: Settings,
}

impl Arm {
    // Whether the sandbox changes before the claim may have it.
    pub fn prepares(&self) -> bool {
        self.no_egress || !self.settings.is_empty()
    }
}

// What a worker recorded for the first claim that it was asked to hold an
// attempt for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub lease: LeaseId,

    pub attempt: AttemptId,

    pub renewal: u32,

    pub state: LeaseState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LeaseState {
    // The sandbox takes on the claim's settings, and waits for this.
    Arming { waiting: Option<String> },

    Held { expires_at: UnixMillis },

    // The member was no longer ready.
    Refused,

    Expired,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Counts {
    pub total: u32,

    pub starting: u32,

    pub ready: u32,

    pub leased: u32,

    pub retiring: u32,

    pub uncertain: u32,

    pub capacity_waits: u32,

    pub waiters: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkerMembers {
    pub starting: u32,

    pub ready: u32,

    pub leased: u32,

    pub retiring: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MemberInspection {
    pub member: Member,

    pub instance: Option<Instance>,

    pub run: Option<RunIntent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub pool: Pool,

    pub members: Vec<MemberInspection>,

    pub claims: Vec<Claim>,

    pub counts: Counts,

    // How many members should wait now.
    pub target: u32,

    // Why fewer than that are ready.
    pub obstacle: Option<String>,

    pub workers: BTreeMap<NodeId, WorkerMembers>,

    pub over_limit: bool,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn spec() -> Result<Spec> {
        Ok(Spec {
            name: Name::create("builders")?,
            image: "base".into(),
            placement: Rules::default(),
            datasets: Vec::new(),
            ready: 1,
            ready_max: None,
            buffer_percent: 0,
            on_empty: OnEmpty::default(),
            max_total: default_max_total(),
            lease_ms: default_lease_ms(),
            max_lease_ms: default_max_lease_ms(),
            ready_timeout_ms: default_ready_timeout_ms(),
            runtime: Runtime::default(),
            resources: Resources::default(),
            egress: EgressPolicy::default(),
            argv: Vec::new(),
            environment: BTreeMap::new(),
            readiness: None,
        })
    }

    #[test]
    fn test_a_claim_refuses_a_certificate_for_an_invalid_name() -> Result {
        let mut claim = ClaimRequest::new(RequestId::new());
        assert!(claim.validate().is_ok());
        for (file, valid) in [("tls=web:db.internal", true), ("tls=web:not a host", false)] {
            claim.settings.identity.certificates = vec![file.parse()?];
            assert_eq!(claim.validate().is_ok(), valid, "{file}");
        }
        Ok(())
    }

    #[test]
    fn test_defaults_form_a_valid_pool() -> Result {
        spec()?.validate()?;
        Ok(())
    }

    #[test]
    fn test_member_and_lease_bounds_are_enforced() -> Result {
        let cases: [fn(&mut Spec); 9] = [
            |spec| spec.max_total = 0,
            |spec| spec.max_total = MAX_MEMBERS + 1,
            |spec| spec.ready = spec.max_total + 1,
            |spec| spec.ready_max = Some(0),
            |spec| spec.ready_max = Some(spec.max_total + 1),
            |spec| spec.buffer_percent = MAX_BUFFER_PERCENT + 1,
            |spec| spec.lease_ms = 0,
            |spec| spec.lease_ms = spec.max_lease_ms + 1,
            |spec| spec.ready_timeout_ms = 99,
        ];
        for change in cases {
            let mut spec = spec()?;
            change(&mut spec);
            assert!(spec.validate().is_err());
        }
        Ok(())
    }

    #[test]
    fn test_the_buffer_follows_the_claims_within_its_bounds() -> Result {
        let mut spec = Spec {
            ready: 2,
            max_total: 100,
            ..spec()?
        };
        assert_eq!(spec.target(50), 2);
        spec.buffer_percent = 25;
        assert_eq!([0, 9, 50].map(|claimed| spec.target(claimed)), [2, 3, 13]);
        spec.ready_max = Some(5);
        assert_eq!(spec.target(50), 5);
        Ok(())
    }

    #[test]
    fn test_a_pool_runs_its_image_without_pulling() -> Result {
        let run = spec()?.run();
        assert_eq!(run.name, "builders");
        assert!(!run.auto_remove);
        assert_eq!(run.launch.pull_policy, Some(PullPolicy::Never));
        assert_eq!(run.launch.image, "base");
        Ok(())
    }
}
