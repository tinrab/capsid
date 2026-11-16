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

pub const MAX_POOLS: u32 = 32;

pub const MAX_MEMBERS: u16 = 16;

pub const MAX_HISTORY: u32 = 4096;

pub const MAX_REQUESTS: u32 = 8192;

pub const MAX_WAITERS: u32 = 64;

pub const MAX_WAIT_MS: u64 = 20_000;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,

    pub template: String,

    #[serde(default = "ready_default")]
    pub ready: u16,

    #[serde(default = "total_default")]
    pub max_total: u16,

    #[serde(default = "lease_default")]
    pub lease_ms: u64,

    #[serde(default = "maximum_default")]
    pub max_lease_ms: u64,

    #[serde(default = "readiness_default")]
    pub ready_timeout_ms: u64,

    pub resources: ResourceLimits,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default)]
    pub argv: Vec<String>,

    #[serde(default)]
    pub environment: BTreeMap<String, String>,

    #[serde(default)]
    pub readiness: Option<cell_protocol::ReadinessProbe>,
}

impl Spec {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Active,

    Paused,

    Removing,

    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub id: Uuid,

    pub request_id: RequestId,

    pub spec: Spec,

    pub template: Uuid,

    pub manifest: cell_image::ContentDigest,

    pub sandbox: InstanceSpec,

    pub state: State,

    pub force: bool,

    pub failures: u32,

    pub retry_at: Option<BootTime>,

    pub blocked: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    Pause,

    Resume,

    Capacity { ready: u16, max_total: u16 },

    Remove { force: bool },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
    pub request_id: RequestId,

    pub change: Change,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MemberState {
    Starting,

    Ready,

    Assigned { claim: RequestId },

    Retiring,

    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Member {
    pub pool: Uuid,

    pub run_request: RequestId,

    pub stop_request: RequestId,

    pub remove_request: RequestId,

    pub state: MemberState,

    pub ready_deadline: Option<BootTime>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub member: RequestId,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub deadline: BootTime,

    pub expires_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum End {
    Released,

    Expired,

    Exited,

    Uncertain,

    Removed,

    Cancelled,

    TimedOut,

    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ClaimState {
    Waiting {
        deadline: BootTime,
    },

    Reserved {
        selection: Selection,
    },

    Active {
        selection: Selection,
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
#[serde(deny_unknown_fields)]
pub struct ClaimRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub lease_ms: Option<u64>,

    #[serde(default)]
    pub wait_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claim {
    pub id: Uuid,

    pub pool: Uuid,

    pub request: ClaimRequest,

    pub lease_ms: u64,

    pub state: ClaimState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deadline {
    pub version: u32,

    pub lease: Uuid,

    pub selection: Selection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInspection {
    pub member: Member,

    pub instance: Option<Instance>,

    pub run: Option<RunIntent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    pub pool: Record,

    pub members: Vec<MemberInspection>,

    pub claims: Vec<Claim>,

    pub counts: Counts,

    pub over_limit: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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
