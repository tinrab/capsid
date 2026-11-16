pub(crate) mod controller;

use std::{collections::BTreeMap, path::Path};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AttemptId, EgressPolicy, Instance, InstanceId, InstanceSpec, Launch, LeaseId, NAME, PoolId,
        PullPolicy, RequestId, Resources, RunSpec, SELECTOR, Source, TemplateId, one,
        restart::BootTime,
    },
    error::{Error, Result},
    host,
    runs::RunIntent,
};

const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

pub const MAX_POOLS: u32 = 32;

pub const MAX_MEMBERS: u16 = 16;

pub const MAX_HISTORY: u32 = 4096;

pub const MAX_REQUESTS: u32 = 8192;

pub const MAX_WAITERS: u32 = 64;

pub const MAX_WAIT_MS: u64 = 20_000;

pub const MAX_LEASE_MS: u64 = 86_400_000;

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

    #[serde(default = "one")]
    pub ready: u16,

    #[serde(default = "total_default")]
    pub max_total: u16,

    #[serde(default = "lease_default")]
    pub lease_ms: u64,

    #[serde(default = "maximum_default")]
    pub max_lease_ms: u64,

    #[serde(default = "readiness_default")]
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
    pub readiness: Option<cell_protocol::ReadinessProbe>,
}

impl Spec {
    pub fn read(path: &Path) -> Result<Self> {
        let spec: Self = host::read_toml(path, MAX_DEFINITION_BYTES)?;
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> Result<()> {
        NAME.validate(&self.name)?;
        SELECTOR.validate(&self.template)?;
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

    pub(crate) fn run(&self) -> RunSpec {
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
                ..Launch::new(Source::Template(self.template.clone()))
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
    pub id: PoolId,

    pub request_id: RequestId,

    pub spec: Spec,

    pub template: TemplateId,

    pub manifest: cell_protocol::ContentDigest,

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    fn spec() -> Spec {
        Spec {
            name: "builders".into(),
            template: "base".into(),
            ready: 1,
            max_total: total_default(),
            lease_ms: lease_default(),
            max_lease_ms: maximum_default(),
            ready_timeout_ms: readiness_default(),
            resources: Resources::default(),
            egress: EgressPolicy::default(),
            argv: Vec::new(),
            environment: BTreeMap::new(),
            readiness: None,
        }
    }

    #[test]
    fn test_defaults_form_a_valid_pool() {
        assert!(spec().validate().is_ok());
    }

    #[test]
    fn test_member_and_lease_bounds_are_enforced() {
        let cases: [fn(&mut Spec); 6] = [
            |spec| spec.max_total = 0,
            |spec| spec.max_total = MAX_MEMBERS + 1,
            |spec| spec.ready = spec.max_total + 1,
            |spec| spec.lease_ms = 0,
            |spec| spec.lease_ms = spec.max_lease_ms + 1,
            |spec| spec.ready_timeout_ms = 99,
        ];
        for change in cases {
            let mut spec = spec();
            change(&mut spec);
            assert!(spec.validate().is_err());
        }
    }

    #[test]
    fn test_a_pool_runs_its_template_without_pulling() {
        let run = spec().run();
        assert_eq!(run.name, "builders");
        assert!(!run.auto_remove);
        assert_eq!(run.launch.pull_policy, PullPolicy::Never);
        assert_eq!(run.launch.source, Source::Template("base".into()));
    }

    #[test]
    fn test_a_definition_reads_from_toml_with_defaults() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("pool.toml");
        std::fs::write(&path, "name = \"builders\"\ntemplate = \"base\"\n")?;
        let read = Spec::read(&path)?;
        assert_eq!(read, spec());
        std::fs::write(
            &path,
            "name = \"builders\"\ntemplate = \"base\"\nmax_total = 0\n",
        )?;
        assert!(Spec::read(&path).is_err());
        Ok(())
    }
}
