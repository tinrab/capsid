//! Local prepared sandboxes with exclusive, disposable leases.

use std::{collections::BTreeMap, io};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    domain::{
        AttemptId, Instance, InstanceId, InstanceSpec, Isolation, PullPolicy, RequestId,
        ResourceLimits, RunIntent, RunSpec, Runtime,
    },
    egress::EgressPolicy,
    restart::BootTime,
};

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

/// Bound retained pool identities, including removal tombstones.
pub const MAX_POOLS: u32 = 32;
/// Bound all possibly live members of one pool, including leased and retiring VMs.
pub const MAX_MEMBERS: u16 = 16;
/// Bound retained member histories across all pools.
pub const MAX_HISTORY: u32 = 4096;
/// Bound retained claim and mutation receipts across all pools.
pub const MAX_REQUESTS: u32 = 8192;
/// Bound queued claims independently of execution capacity.
pub const MAX_WAITERS: u32 = 64;
/// Maximum claim wait, in milliseconds.
pub const MAX_WAIT_MS: u64 = 20_000;
/// Maximum permitted lease, in milliseconds.
pub const MAX_LEASE_MS: u64 = 86_400_000;

fn ready_default() -> u16 {
    1
}
fn total_default() -> u16 {
    2
}
fn lease_default() -> u64 {
    900_000
}
fn maximum_default() -> u64 {
    3_600_000
}
fn readiness_default() -> u64 {
    60_000
}

/// Fixed environment and adjustable capacity of a local pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Operator name, retained until removal has collected every member.
    pub name: String,
    /// Filesystem template name or immutable identity, resolved once at creation.
    pub template: String,
    /// Desired number of unclaimed ready sandboxes.
    #[serde(default = "ready_default")]
    pub ready: u16,
    /// Maximum starting, ready, leased, retiring, and uncertain members combined.
    #[serde(default = "total_default")]
    pub max_total: u16,
    /// Duration used when a claim omits its lease duration.
    #[serde(default = "lease_default")]
    pub lease_ms: u64,
    /// Longest duration accepted by a claim.
    #[serde(default = "maximum_default")]
    pub max_lease_ms: u64,
    /// Maximum admitted startup and readiness wait, excluding pre-instance capacity waits.
    #[serde(default = "readiness_default")]
    pub ready_timeout_ms: u64,
    /// Guest and private disk limits. Private capacity must match the template.
    pub resources: ResourceLimits,
    /// Independent egress policy, isolated by default.
    #[serde(default)]
    pub egress: EgressPolicy,
    /// Long-lived idle application, or the template command when empty.
    #[serde(default)]
    pub argv: Vec<String>,
    /// Environment selected before filling, excluding task-specific secrets.
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    /// Readiness gate in addition to the guest management handshake.
    #[serde(default)]
    pub readiness: Option<cell_protocol::ReadinessProbe>,
}

impl Spec {
    /// Reject impossible bounds before accepting intent or selecting artifacts.
    pub fn validate(&self) -> io::Result<()> {
        crate::domain::validate_instance_name(&self.name)?;
        crate::domain::validate_instance_selector(&self.template)?;
        if self.max_total == 0
            || self.max_total > MAX_MEMBERS
            || self.ready > self.max_total
            || self.lease_ms == 0
            || self.lease_ms > self.max_lease_ms
            || self.max_lease_ms > MAX_LEASE_MS
            || !(100..=300_000).contains(&self.ready_timeout_ms)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pool requires ready <= max_total, max_total 1..16, and 0 < lease_ms <= max_lease_ms <= 86400000",
            ));
        }
        self.run().validate()
    }

    pub(crate) fn run(&self) -> RunSpec {
        RunSpec {
            runtime: Runtime::Firecracker,
            isolation: Isolation::Standard,
            template: Some(self.template.clone()),
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: BTreeMap::new(),
            ledgers: Default::default(),
            children: None,
            readiness: self.readiness.clone(),
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: self.egress,
            published_ports: Vec::new(),
            name: self.name.clone(),
            image: String::new(),
            pull_policy: PullPolicy::Never,
            argv: self.argv.clone(),
            entrypoint: None,
            environment: self.environment.clone(),
            working_directory: None,
            user: None,
            stop_signal: None,
            resources: self.resources.clone(),
        }
    }
}

/// Replayable creation input.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Original mutation identity.
    pub request_id: RequestId,
    /// Environment and capacity to accept.
    pub spec: Spec,
}

/// Operator lifecycle intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Fill and accept claims within admission limits.
    Active,
    /// Preserve leases while refusing claims and replenishment.
    Paused,
    /// No new ownership; leases finish or are explicitly forced to retire.
    Removing,
    /// All launches and owned instance resources were collected.
    Removed,
}

/// A pinned environment that outlives mutable template names.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    /// Immutable pool identity.
    pub id: Uuid,
    /// Creation receipt identity.
    pub request_id: RequestId,
    /// Accepted configuration.
    pub spec: Spec,
    /// Immutable filesystem template, retained until complete removal.
    pub template: Uuid,
    /// Verified template manifest digest.
    pub manifest: cell_image::ContentDigest,
    /// Resolved application configuration used by every fresh member.
    pub sandbox: InstanceSpec,
    /// Current operator intent.
    pub state: State,
    /// Explicitly terminate existing leases during removal.
    pub force: bool,
    /// Consecutive member launch failures, reset by successful readiness.
    pub failures: u32,
    /// Boot-relative replenishment backoff, preserved across controller restart.
    pub retry_at: Option<BootTime>,
    /// Bounded stage diagnostic, without task contents or command output.
    pub blocked: Option<String>,
}

/// Changes that preserve the pinned environment and existing lease deadlines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    /// Refuse new claims and stop replenishment.
    Pause,
    /// Resume claims and retry a previously failed replenishment.
    Resume,
    /// Change capacity without killing leases that exceed the new limit.
    Capacity {
        /// Desired unclaimed count.
        ready: u16,
        /// Total member limit, including cleanup.
        max_total: u16,
    },
    /// Collect the pool, optionally terminating current leases immediately.
    Remove {
        /// Terminate current leases instead of awaiting release or expiry.
        force: bool,
    },
}

/// Replayable operator mutation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
    /// Stable mutation identity.
    pub request_id: RequestId,
    /// Requested lifecycle or capacity change.
    pub change: Change,
}

/// Ownership of one disposable member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MemberState {
    /// A stable launch may be waiting for capacity or starting its guest.
    Starting,
    /// Guest and application readiness were observed for the current attempt.
    Ready,
    /// Exactly one claim owns this member, including its deadline handoff.
    Assigned {
        /// Original claim request identity.
        claim: RequestId,
    },
    /// Stop or removal is in progress, with capacity still reserved.
    Retiring,
    /// Removal of every owned execution resource was confirmed.
    Removed,
}

/// Stable launch and cleanup identities for one fresh clone.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Member {
    /// Owning pool identity.
    pub pool: Uuid,
    /// Stable internal creation request and member identity.
    pub run_request: RequestId,
    /// Stable stop request.
    pub stop_request: RequestId,
    /// Stable removal request.
    pub remove_request: RequestId,
    /// Current ownership phase.
    pub state: MemberState,
    /// Startup deadline begins only after an instance has passed source admission.
    pub ready_deadline: Option<BootTime>,
}

/// A claim binds permanently to this instance and boot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    /// Member creation request.
    pub member: RequestId,
    /// Captured application instance.
    pub instance: InstanceId,
    /// Captured boot, never transparently replaced.
    pub attempt: AttemptId,
    /// Locally enforced monotonic deadline, including host suspend.
    pub deadline: BootTime,
    /// Wall-clock expiry for display, never used to extend execution.
    pub expires_ms: u64,
}

/// Bounded terminal reason, independent of application output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum End {
    /// Caller released the lease.
    Released,
    /// Accepted execution lifetime elapsed.
    Expired,
    /// Application or guest ended before release.
    Exited,
    /// Execution outcome is unknown; its captured attempt must be quiesced.
    Uncertain,
    /// The operator forced pool removal.
    Removed,
    /// Caller disconnected or cancelled before a claim committed.
    Cancelled,
    /// Bounded wait elapsed before selecting a member.
    TimedOut,
    /// Pool intent no longer accepts this waiting claim.
    Unavailable,
}

/// Durable claim receipt, including the supervisor deadline handoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ClaimState {
    /// No member is owned yet.
    Waiting {
        /// Last permitted selection time.
        deadline: BootTime,
    },
    /// One member is reserved; its local expiry must be armed before activation.
    Reserved {
        /// Permanently captured member and deadline.
        selection: Selection,
    },
    /// Local expiry is durable and the caller may execute commands.
    Active {
        /// Permanently captured member and deadline.
        selection: Selection,
    },
    /// Access is fenced while its selected member is being collected.
    Retiring {
        /// Captured ownership retained through cleanup.
        selection: Selection,
        /// Reason for ending the lease.
        reason: End,
    },
    /// Terminal receipt remains replayable after pool name reuse.
    Ended {
        /// Captured member, absent if no member was selected.
        selection: Option<Selection>,
        /// Actual terminal reason.
        reason: End,
    },
}

/// Claim input, with bounded optional waiting and a fixed execution lifetime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimRequest {
    /// Stable request identity for retries and lookup after disconnect.
    pub request_id: RequestId,
    /// Lease duration, or the pool default when absent.
    #[serde(default)]
    pub lease_ms: Option<u64>,
    /// Maximum time to wait for a ready member. Zero requests immediate admission.
    #[serde(default)]
    pub wait_ms: u64,
}

/// One exclusive lease or an uncommitted bounded waiter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claim {
    /// Immutable lease identity, independent of its request and pool name.
    pub id: Uuid,
    /// Immutable owning pool.
    pub pool: Uuid,
    /// Exact input retained for replay validation.
    pub request: ClaimRequest,
    /// Effective fixed duration, frozen before waiting.
    pub lease_ms: u64,
    /// Accepted ownership and outcome.
    pub state: ClaimState,
}

/// Locally durable supervisor expiry, written before a claim becomes active.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deadline {
    /// Pool lease capability.
    pub version: u32,
    /// Exclusive lease identity.
    pub lease: Uuid,
    /// Exact captured member and deadline.
    pub selection: Selection,
}

/// Member ownership alongside its actual current instance observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInspection {
    /// Stable member and cleanup intent.
    pub member: Member,
    /// Actual instance, absent while waiting for host capacity.
    pub instance: Option<Instance>,
    /// Pre-instance progress or terminal launch error.
    pub run: Option<RunIntent>,
}

/// Pool state and the concrete owners counted against its limit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Pinned pool environment and operator intent.
    pub pool: Record,
    /// All members whose resources are not yet confirmed removed.
    pub members: Vec<MemberInspection>,
    /// Uncommitted and live claims, including pending cleanup.
    pub claims: Vec<Claim>,
    /// Current member and waiting-request counts, including uncertain execution.
    pub counts: Counts,
    /// Existing leases or cleanup keep the pool above a reduced limit.
    pub over_limit: bool,
}

/// Bounded current ownership counts rather than cumulative history.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Counts {
    /// All members whose execution resources are not confirmed removed.
    pub total: u32,
    /// Members waiting for capacity, boot, or readiness.
    pub starting: u32,
    /// Unclaimed members with observed readiness.
    pub ready: u32,
    /// Members reserved or committed to exclusive claims.
    pub leased: u32,
    /// Members still stopping or collecting their resources.
    pub retiring: u32,
    /// Subset of members whose current execution outcome is unknown.
    pub uncertain: u32,
    /// Starting members with an explicit host-capacity wait.
    pub capacity_waits: u32,
    /// Claims that do not own a member yet.
    pub waiters: u32,
}
