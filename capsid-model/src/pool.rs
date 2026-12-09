use std::collections::BTreeMap;

use capsid_core::{is_default, named_enum, one, units::DAY_MS};
use capsid_protocol::{ContentDigest, Probe};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, EgressPolicy, Instance, InstanceId, InstanceSpec, Launch, LeaseId, Name, PoolId,
    ProjectId, PullPolicy, RequestId, Resources, RunSpec, Validate,
    access::Principal,
    error::{Error, Result},
    placement::Rules,
    run::RunIntent,
    time::{BootTime, UnixMillis},
};

pub const MAX_POOLS: u64 = 32;

pub const MAX_MEMBERS: u16 = 16;

// The most members that are not removed across every pool in the cluster.
pub const MAX_LIVE_MEMBERS: u64 = 4096;

pub const MAX_REQUESTS: u32 = 8192;

pub const MAX_WAITERS: u32 = 64;

pub const MAX_WAIT_MS: u64 = 20_000;

pub const MAX_LEASE_MS: u64 = DAY_MS;

// Consecutive member failures after which replenishment waits for a resume.
pub const MAX_REPLENISH_FAILURES: u32 = 5;

fn default_max_total() -> u16 {
    2
}

fn default_lease_ms() -> u64 {
    900_000
}

fn default_max_lease_ms() -> u64 {
    3_600_000
}

fn default_ready_timeout_ms() -> u64 {
    60_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    // A prepared image; a pool never pulls.
    pub image: String,

    #[serde(default = "one")]
    pub ready: u16,

    #[serde(default = "default_max_total")]
    pub max_total: u16,

    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,

    #[serde(default = "default_max_lease_ms")]
    pub max_lease_ms: u64,

    #[serde(default = "default_ready_timeout_ms")]
    pub ready_timeout_ms: u64,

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
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        if self.max_total == 0
            || self.max_total > MAX_MEMBERS
            || self.ready > self.max_total
            || self.lease_ms == 0
            || self.lease_ms > self.max_lease_ms
            || self.max_lease_ms > MAX_LEASE_MS
            || !(100..=300_000).contains(&self.ready_timeout_ms)
        {
            return Err(Error::invalid(
                "pool requires ready <= max_total, max_total 1..16, and 0 < lease_ms <= max_lease_ms <= 86400000",
            ));
        }
        self.run().validate()
    }
}

impl Spec {
    pub fn run(&self) -> RunSpec {
        RunSpec {
            name: self.name.clone(),
            auto_remove: false,
            launch: Launch {
                pull_policy: PullPolicy::Never,
                argv: self.argv.clone(),
                environment: self.environment.clone(),
                readiness: self.readiness.clone(),
                egress: self.egress,
                resources: self.resources.clone(),
                placement: self.placement.clone(),
                ..Launch::new(self.image.clone())
            },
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
pub struct ChangeRequest {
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
    pub pool: PoolId,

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

    pub expires_at: UnixMillis,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    pub id: LeaseId,

    pub pool: PoolId,

    pub request: ClaimRequest,

    pub lease_ms: u64,

    pub state: ClaimState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deadline {
    pub version: u32,

    pub lease: LeaseId,

    pub selection: Selection,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInspection {
    pub member: Member,

    pub instance: Option<Instance>,

    pub run: Option<RunIntent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    pub pool: Pool,

    pub members: Vec<MemberInspection>,

    pub claims: Vec<Claim>,

    pub counts: Counts,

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
            ready: 1,
            max_total: default_max_total(),
            lease_ms: default_lease_ms(),
            max_lease_ms: default_max_lease_ms(),
            ready_timeout_ms: default_ready_timeout_ms(),
            resources: Resources::default(),
            egress: EgressPolicy::default(),
            argv: Vec::new(),
            environment: BTreeMap::new(),
            readiness: None,
        })
    }

    #[test]
    fn test_defaults_form_a_valid_pool() -> Result {
        spec()?.validate()?;
        Ok(())
    }

    #[test]
    fn test_member_and_lease_bounds_are_enforced() -> Result {
        let cases: [fn(&mut Spec); 6] = [
            |spec| spec.max_total = 0,
            |spec| spec.max_total = MAX_MEMBERS + 1,
            |spec| spec.ready = spec.max_total + 1,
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
    fn test_a_pool_runs_its_image_without_pulling() -> Result {
        let run = spec()?.run();
        assert_eq!(run.name, "builders");
        assert!(!run.auto_remove);
        assert_eq!(run.launch.pull_policy, PullPolicy::Never);
        assert_eq!(run.launch.image, "base");
        Ok(())
    }
}
