use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{
    is_default, len_u64, named_enum, range,
    units::{KIB, MIB},
};
use serde::{Deserialize, Serialize};

use crate::{
    Name, ProjectId, Runtime, Validate,
    cluster::Labels,
    conversion::{to_u16, to_u32},
    durable,
    edge::Hosts,
    error::{Error, Result},
    function,
    gpu::{self, Kind, Kinds},
    job, ledger,
    placement::{Priority, Tolerations},
    project::{
        Budget, EgressMode, Limit, MAX_NETWORK_MIB, Policy, PortRange, Quota, Shortfall, present,
        validate_destinations,
    },
    runtime, script, spec,
    standby::{Standby, validate_every},
    workload,
};

// What a project gets when it names no other profile; providers change it to
// suit their smallest plan.
pub const DEFAULT: &str = "default";

// The `default` project's profile, which the provider may also give its own
// projects; it cannot change.
pub const UNRESTRICTED: &str = "unrestricted";

pub const MAX_PROFILES: u64 = 256;

// The largest image that any runtime unpacks.
const MAX_IMAGE_MIB: u64 = 64 * KIB;

// The largest version of a dataset, 16 TiB.
const MAX_DATASET_MIB: u64 = 16 * MIB;

// The largest object of a bucket, 1 TiB, as large as a file of a dataset.
const MAX_OBJECT_MIB: u64 = MIB;

named_enum! {
    // The largest single object of a kind that a project may create.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Ceiling {
        InstanceVcpus = "instance_vcpus",
        InstanceMemoryMib = "instance_memory_mib",
        InstanceWritableMib = "instance_writable_mib",
        InstanceGpus = "instance_gpus",
        InstancePriority = "instance_priority",
        InstanceLifetimeMs = "instance_lifetime_ms",
        ImageMib = "image_mib",
        // One version of a dataset.
        DatasetMib = "dataset_mib",
        // One object of a bucket.
        ObjectMib = "object_mib",
        WorkloadReplicas = "workload_replicas",
        FunctionSandboxes = "function_sandboxes",
        FunctionValueMib = "function_value_mib",
        FunctionWarm = "function_warm",
        FunctionTimeoutMs = "function_timeout_ms",
        FunctionSetupTimeoutMs = "function_setup_timeout_ms",
        FunctionIdleMs = "function_idle_ms",
        // The steps, sleeps, and messages of one call.
        FunctionSteps = "function_steps",
        FunctionSleepMs = "function_sleep_ms",
        JobTimeoutMs = "job_timeout_ms",
        JobAttempts = "job_attempts",
        ScriptCpuMs = "script_cpu_ms",
        ScriptMemoryMib = "script_memory_mib",
        ScriptWallMs = "script_wall_ms",
        ScriptSubrequests = "script_subrequests",
        ScriptStreamMs = "script_stream_ms",
        ScriptWaitUntilMs = "script_wait_until_ms",
        // Fixed when a class is created.
        DurableShards = "durable_shards",
        // What one durable's database may hold.
        DurableStorageMib = "durable_storage_mib",
        // Requests that wait for one durable before the next get a 503.
        DurableWaiting = "durable_waiting",
        // How long one run of a durable's alarm may take.
        DurableAlarmMs = "durable_alarm_ms",
        // WebSockets that one script durable holds.
        DurableSockets = "durable_sockets",
        // What one shard of a ledger may store, snapshots included.
        LedgerStorageMib = "ledger_storage_mib",
        // One entry of a ledger.
        LedgerEntryKib = "ledger_entry_kib",
        // Appends a second to one shard of a ledger.
        LedgerAppendRate = "ledger_append_rate",
        // One snapshot of a shard.
        LedgerSnapshotMib = "ledger_snapshot_mib",
    }
}

impl Ceiling {
    // The bound compiled into Capsid, which protects the host and the wire
    // whatever a profile says.
    pub fn maximum(self) -> u64 {
        match self {
            Self::InstanceVcpus => u64::from(runtime::MAX_VCPUS),
            Self::InstanceMemoryMib => u64::from(runtime::MAX_MEMORY_MIB),
            Self::InstanceWritableMib => u64::from(runtime::MAX_WRITABLE_MIB),
            Self::InstanceGpus => u64::from(gpu::MAX_COUNT),
            Self::InstancePriority => u64::from(Priority::MAXIMUM),
            Self::InstanceLifetimeMs => spec::MAX_LIFETIME_MS,
            Self::ImageMib => MAX_IMAGE_MIB,
            Self::DatasetMib => MAX_DATASET_MIB,
            Self::ObjectMib => MAX_OBJECT_MIB,
            Self::WorkloadReplicas => u64::from(workload::MAX_REPLICAS),
            Self::FunctionSandboxes | Self::FunctionWarm => u64::from(function::MAX_SANDBOXES),
            Self::FunctionValueMib => len_u64(function::MAX_PARTS),
            Self::FunctionTimeoutMs => function::MAX_TIMEOUT_MS,
            Self::FunctionSetupTimeoutMs => function::MAX_SETUP_TIMEOUT_MS,
            Self::FunctionIdleMs => function::MAX_IDLE_MS,
            Self::FunctionSteps => function::MAX_STEPS,
            Self::FunctionSleepMs => function::MAX_SLEEP_MS,
            Self::JobTimeoutMs => job::MAX_TIMEOUT_MS,
            Self::JobAttempts => u64::from(job::MAX_ATTEMPTS),
            Self::ScriptCpuMs => script::MAX_CPU_MS,
            Self::ScriptMemoryMib => u64::from(script::MAX_MEMORY_MIB),
            Self::ScriptWallMs | Self::ScriptWaitUntilMs => script::MAX_WALL_MS,
            Self::ScriptSubrequests => u64::from(script::MAX_SUBREQUESTS),
            Self::ScriptStreamMs => script::MAX_STREAM_MS,
            Self::DurableShards => u64::from(durable::MAX_SHARDS),
            Self::DurableStorageMib => u64::from(durable::MAX_STORAGE_MIB),
            Self::DurableWaiting => len_u64(durable::MAX_WAITING),
            Self::DurableAlarmMs => durable::MAX_ALARM_MS,
            Self::DurableSockets => len_u64(durable::MAX_OBJECT_SOCKETS),
            Self::LedgerStorageMib => u64::from(ledger::MAX_MAX_MIB),
            Self::LedgerEntryKib => u64::from(ledger::MAX_ENTRY_KIB),
            Self::LedgerAppendRate => u64::from(ledger::MAX_APPEND_RATE),
            Self::LedgerSnapshotMib => u64::from(ledger::MAX_SNAPSHOT_MIB),
        }
    }

    // The smallest value an object of the kind may have, so a ceiling below it
    // would refuse every object.
    pub fn minimum(self) -> u64 {
        match self {
            Self::InstanceMemoryMib => u64::from(runtime::MIN_MEMORY_MIB),
            Self::InstanceWritableMib => u64::from(runtime::MIN_WRITABLE_MIB),
            Self::ScriptMemoryMib => u64::from(script::MIN_MEMORY_MIB),
            Self::JobTimeoutMs => job::MIN_TIMEOUT_MS,
            Self::FunctionTimeoutMs => function::MIN_TIMEOUT_MS,
            Self::FunctionSetupTimeoutMs => function::MIN_SETUP_TIMEOUT_MS,
            Self::FunctionIdleMs => function::MIN_IDLE_MS,
            Self::DurableAlarmMs => durable::MIN_ALARM_MS,
            Self::ScriptStreamMs => script::MIN_STREAM_MS,
            Self::InstanceGpus
            | Self::FunctionWarm
            | Self::InstancePriority
            | Self::ScriptSubrequests
            | Self::ScriptWaitUntilMs
            | Self::FunctionSleepMs
            | Self::DurableSockets => 0,
            Self::InstanceVcpus
            | Self::InstanceLifetimeMs
            | Self::ImageMib
            | Self::DatasetMib
            | Self::ObjectMib
            | Self::WorkloadReplicas
            | Self::FunctionSandboxes
            | Self::FunctionValueMib
            | Self::FunctionSteps
            | Self::JobAttempts
            | Self::ScriptCpuMs
            | Self::ScriptWallMs
            | Self::DurableShards
            | Self::DurableStorageMib
            | Self::DurableWaiting
            | Self::LedgerStorageMib
            | Self::LedgerEntryKib
            | Self::LedgerAppendRate
            | Self::LedgerSnapshotMib => 1,
        }
    }

    // Refuses a value that no object of the kind may have; `what` names the
    // value in the message.
    pub(crate) fn check_range(self, what: &str, value: u64) -> Result<()> {
        let (minimum, maximum) = (self.minimum(), self.maximum());
        if (minimum..=maximum).contains(&value) {
            return Ok(());
        }

        Err(Error::invalid(format!(
            "{what} must be between {minimum} and {maximum}"
        )))
    }

    // What an object that leaves the value out gets before a profile's
    // default; `None` where leaving it out means no bound.
    pub fn built_in_default(self) -> Option<u64> {
        let limits = script::Limits::default();
        match self {
            Self::ScriptCpuMs => Some(limits.cpu_ms),
            Self::ScriptMemoryMib => Some(u64::from(limits.memory_mib)),
            Self::ScriptWallMs => Some(limits.wall_ms),
            Self::ScriptSubrequests => Some(u64::from(limits.subrequests)),
            Self::ScriptStreamMs => Some(limits.stream_ms),
            Self::ScriptWaitUntilMs => Some(limits.wait_until_ms),
            Self::DurableShards => Some(u64::from(durable::DEFAULT_SHARDS)),
            Self::DurableStorageMib => Some(u64::from(durable::DEFAULT_STORAGE_MIB)),
            Self::LedgerStorageMib => Some(u64::from(ledger::DEFAULT_MAX_MIB)),
            Self::LedgerEntryKib => Some(u64::from(ledger::DEFAULT_ENTRY_KIB)),
            Self::LedgerAppendRate => Some(u64::from(ledger::DEFAULT_APPEND_RATE)),
            Self::LedgerSnapshotMib => Some(u64::from(ledger::DEFAULT_SNAPSHOT_MIB)),
            _ => None,
        }
    }

    // Whether a spec may leave the value out, so that a profile's default
    // fills it.
    fn has_default(self) -> bool {
        matches!(
            self,
            Self::InstanceLifetimeMs
                | Self::JobTimeoutMs
                | Self::ScriptCpuMs
                | Self::ScriptMemoryMib
                | Self::ScriptWallMs
                | Self::ScriptSubrequests
                | Self::ScriptStreamMs
                | Self::ScriptWaitUntilMs
                | Self::DurableShards
                | Self::DurableStorageMib
                | Self::LedgerStorageMib
        )
    }
}

// Values by ceiling; a ceiling left out is not bounded at this layer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct Ceilings(BTreeMap<Ceiling, u64>);

impl Ceilings {
    pub fn get(&self, ceiling: Ceiling) -> Option<u64> {
        self.0.get(&ceiling).copied()
    }

    pub fn set(&mut self, ceiling: Ceiling, value: Option<u64>) {
        match value {
            Some(value) => self.0.insert(ceiling, value),
            None => self.0.remove(&ceiling),
        };
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (Ceiling, u64)> + '_ {
        self.0.iter().map(|(ceiling, value)| (*ceiling, *value))
    }
}

impl Validate for Ceilings {
    fn validate(&self) -> Result<()> {
        for (ceiling, value) in self.iter() {
            ceiling.check_range(ceiling.as_str(), value)?;
        }
        Ok(())
    }
}

// A `CEILING=VALUE` pair, or `CEILING` alone to clear it.
pub fn parse_setting(value: &str) -> Result<(Ceiling, Option<u64>)> {
    match value.split_once('=') {
        Some((ceiling, value)) => {
            let value = value.parse().map_err(|error| {
                Error::invalid("a ceiling's value is a whole number").with_source(error)
            })?;
            Ok((ceiling.parse()?, Some(value)))
        }
        None => Ok((value.parse()?, None)),
    }
}

// What a provider sells in one plan, applied to every project that names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub name: Name,

    // The project whose children may name it; `None` for the cluster's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<ProjectId>,

    #[serde(default)]
    pub quota: Quota,

    #[serde(default)]
    pub policy: Policy,

    #[serde(default, skip_serializing_if = "Ceilings::is_empty")]
    pub ceilings: Ceilings,

    // Values for objects that leave them out, at most the ceiling.
    #[serde(default, skip_serializing_if = "Ceilings::is_empty")]
    pub defaults: Ceilings,

    #[serde(default, skip_serializing_if = "is_default")]
    pub built_in: bool,
}

impl Profile {
    // `default` as Capsid ships it, before a provider changes it. Its
    // projects cannot outrank the default priority, so only the projects a
    // provider chooses may preempt others.
    pub fn built_in_default() -> Self {
        let mut ceilings = Ceilings::default();
        ceilings.set(
            Ceiling::InstancePriority,
            Some(u64::from(Priority::default().get())),
        );
        Self {
            name: Name::built_in(DEFAULT),
            owner: None,
            quota: Quota::default(),
            policy: Policy::default(),
            ceilings,
            defaults: Ceilings::default(),
            built_in: true,
        }
    }

    pub fn unrestricted() -> Self {
        Self {
            name: Name::built_in(UNRESTRICTED),
            policy: Policy::unrestricted(),
            ceilings: Ceilings::default(),
            ..Self::built_in_default()
        }
    }

    // A new profile starts from `default` as Capsid ships it.
    pub fn named(name: Name) -> Self {
        Self {
            name,
            built_in: false,
            ..Self::built_in_default()
        }
    }
}

impl Validate for Profile {
    fn validate(&self) -> Result<()> {
        validate_destinations(&self.policy.destinations)?;
        range::check("network_mib", self.policy.network_mib, 1..=MAX_NETWORK_MIB)?;
        validate_every(self.policy.standby_every_ms)?;
        self.quota.validate_budgets()?;
        self.ceilings.validate()?;
        for (ceiling, value) in self.defaults.iter() {
            if !ceiling.has_default() {
                return Err(Error::invalid(format!(
                    "{ceiling} has no default; objects always set it"
                )));
            }

            ceiling.check_range(&format!("the default {ceiling}"), value)?;
            if let Some(limit) = self.ceilings.get(ceiling)
                && value > limit
            {
                return Err(Error::invalid(format!(
                    "the default {ceiling} {value} is above its ceiling {limit}"
                )));
            }
        }
        Ok(())
    }
}

// What a project's own admins set inside its profile; each value can only
// lower the profile's, and its budgets apply as well as the profile's.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Restriction {
    pub quota: Quota,

    #[serde(skip_serializing_if = "Ceilings::is_empty")]
    pub ceilings: Ceilings,
}

impl Restriction {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl Validate for Restriction {
    fn validate(&self) -> Result<()> {
        self.quota.validate_budgets()?;
        self.ceilings.validate()
    }
}

// Changes to quota totals, budgets, rates, and ceilings, for a profile or a
// restriction.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct LimitsUpdate {
    // Limits to set; `None` clears a limit.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub limits: Vec<(Limit, Option<u64>)>,

    // The same for one kind of GPU each.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub gpu_kinds: Vec<(Kind, Option<u32>)>,

    // Replaces every budget.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budgets: Option<Vec<Budget>>,

    // `Some(None)` removes the rate.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub requests_per_minute: Option<Option<u32>>,

    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub token_requests_per_minute: Option<Option<u32>>,

    // Ceilings to set; `None` clears one.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ceilings: Vec<(Ceiling, Option<u64>)>,
}

impl LimitsUpdate {
    pub fn apply(&self, quota: &mut Quota, ceilings: &mut Ceilings) -> Result<()> {
        for (limit, value) in &self.limits {
            quota.set(*limit, *value)?;
        }

        for (kind, count) in &self.gpu_kinds {
            match count {
                Some(count) => quota.gpu_kinds.insert(kind.clone(), *count),
                None => quota.gpu_kinds.remove(kind),
            };
        }

        if let Some(budgets) = &self.budgets {
            quota.budgets.clone_from(budgets);
        }

        if let Some(rate) = self.requests_per_minute {
            quota.requests_per_minute = rate;
        }

        if let Some(rate) = self.token_requests_per_minute {
            quota.token_requests_per_minute = rate;
        }

        for (ceiling, value) in &self.ceilings {
            ceilings.set(*ceiling, *value);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct PolicyUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtimes: Option<BTreeSet<Runtime>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_kinds: Option<Kinds>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_runtimes: Option<BTreeSet<Runtime>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_mib: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub standby: Option<Standby>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub standby_every_ms: Option<u64>,

    // `Some(None)` closes host ports.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub host_ports: Option<Option<PortRange>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_bind: Option<bool>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub hosts: Option<Hosts>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_routes: Option<bool>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressMode>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement: Option<Labels>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub tolerations: Option<Tolerations>,

    // Replaces every destination.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destinations: Option<BTreeSet<String>>,
}

impl PolicyUpdate {
    pub fn apply(&self, policy: &mut Policy) {
        if let Some(runtimes) = &self.runtimes {
            policy.runtimes.clone_from(runtimes);
        }

        if let Some(kinds) = &self.gpu_kinds {
            policy.gpu_kinds.clone_from(kinds);
        }

        if let Some(runtimes) = &self.gpu_runtimes {
            policy.gpu_runtimes.clone_from(runtimes);
        }

        if let Some(speed) = self.network_mib {
            policy.network_mib = speed;
        }

        if let Some(standby) = self.standby {
            policy.standby = standby;
        }

        if let Some(every) = self.standby_every_ms {
            policy.standby_every_ms = every;
        }

        if let Some(host_ports) = self.host_ports {
            policy.host_ports = host_ports;
        }

        if let Some(public_bind) = self.public_bind {
            policy.public_bind = public_bind;
        }

        if let Some(hosts) = &self.hosts {
            policy.hosts.clone_from(hosts);
        }

        if let Some(public_routes) = self.public_routes {
            policy.public_routes = public_routes;
        }

        if let Some(egress) = self.egress {
            policy.egress = egress;
        }

        if let Some(placement) = &self.placement {
            policy.placement.clone_from(placement);
        }

        if let Some(tolerations) = &self.tolerations {
            policy.tolerations.clone_from(tolerations);
        }

        if let Some(destinations) = &self.destinations {
            policy.destinations.clone_from(destinations);
        }
    }
}

// Creates a profile from `default` as Capsid ships it, or changes one.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ProfileUpdate {
    pub limits: LimitsUpdate,

    pub policy: PolicyUpdate,

    // Defaults to set; `None` clears one.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub defaults: Vec<(Ceiling, Option<u64>)>,
}

impl ProfileUpdate {
    pub fn apply(&self, profile: &mut Profile) -> Result<()> {
        self.limits
            .apply(&mut profile.quota, &mut profile.ceilings)?;
        self.policy.apply(&mut profile.policy);
        for (ceiling, value) in &self.defaults {
            profile.defaults.set(*ceiling, *value);
        }
        profile.validate()
    }
}

named_enum! {
    // Which layer decided an effective value.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Layer {
        BuiltIn = "built_in",
        // A top-level project other than `default`'s share of a cluster-wide
        // limit, for its whole subtree.
        Share = "share",
        Profile = "profile",
        Restriction = "restriction",
    }
}

// One project on the path down to the project the terms apply to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Level {
    pub project: ProjectId,

    // The project's path as the caller sees it; `None` above the caller's
    // own project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<Profile>,

    #[serde(default, skip_serializing_if = "Restriction::is_empty")]
    pub restriction: Restriction,
}

impl Level {
    // How a refusal names the level: by path, or as a parent above the
    // caller's own project.
    pub fn label(&self) -> String {
        match &self.path {
            Some(path) => format!("project {path}"),
            None => "a parent project".to_owned(),
        }
    }
}

// A value and who set it: a layer of one level, or Capsid itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bound {
    pub value: u64,

    pub layer: Layer,

    // `None` for Capsid's own bounds.
    pub level: Option<usize>,
}

impl Bound {
    fn at(value: u64, layer: Layer, level: usize) -> Self {
        Self {
            value,
            layer,
            level: Some(level),
        }
    }
}

// What applies to one project: every level from the top of the tree down to
// the project, each its profile then its restriction. A level can only narrow
// the levels above it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Terms {
    // The project's path as the caller sees it.
    pub project: String,

    pub levels: Vec<Level>,
}

// Whose API requests a rate counts: all of a project's, or one token's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestRate {
    Project,
    Token,
}

impl Terms {
    fn in_default(&self) -> bool {
        self.levels
            .first()
            .is_some_and(|level| level.project == ProjectId::DEFAULT)
    }

    fn profiles(&self) -> impl DoubleEndedIterator<Item = &Profile> {
        self.levels
            .iter()
            .filter_map(|level| level.profile.as_ref())
    }

    // What `level` itself sets for `limit`, which bounds its whole subtree.
    // A top-level project other than `default` that sets nothing gets a share
    // of the cluster's limit, so no tree takes all of it.
    pub fn level_limit(&self, level: usize, limit: Limit) -> Option<Bound> {
        let at = self.levels.get(level)?;
        let profile = at
            .profile
            .as_ref()
            .and_then(|profile| profile.quota.get(limit))
            .map(|value| Bound::at(value, Layer::Profile, level));
        let restriction = at
            .restriction
            .quota
            .get(limit)
            .map(|value| Bound::at(value, Layer::Restriction, level));
        lower(profile, restriction).or_else(|| {
            (level == 0 && !self.in_default())
                .then(|| limit.default_share())
                .flatten()
                .map(|value| Bound::at(value, Layer::Share, level))
        })
    }

    // The most the project may hold of `limit`: the lowest any level sets.
    pub fn limit_from(&self, limit: Limit) -> Option<Bound> {
        (0..self.levels.len())
            .filter_map(|level| self.level_limit(level, limit))
            .min_by_key(|bound| bound.value)
    }

    // What `level` itself sets for each kind of GPU, which bounds its subtree.
    pub fn level_gpu_kinds(&self, level: usize) -> BTreeMap<&Kind, Bound> {
        let mut bounds = BTreeMap::new();
        let Some(at) = self.levels.get(level) else {
            return bounds;
        };
        let profile = at
            .profile
            .iter()
            .flat_map(|profile| &profile.quota.gpu_kinds)
            .map(|limit| (Layer::Profile, limit));
        let restriction = at
            .restriction
            .quota
            .gpu_kinds
            .iter()
            .map(|limit| (Layer::Restriction, limit));
        for (layer, (kind, count)) in profile.chain(restriction) {
            let bound = Bound::at(u64::from(*count), layer, level);
            let lowest = bounds.entry(kind).or_insert(bound);
            if bound.value < lowest.value {
                *lowest = bound;
            }
        }
        bounds
    }

    fn gpu_kind_limits(&self) -> BTreeMap<Kind, Effective> {
        let mut limits: BTreeMap<Kind, Bound> = BTreeMap::new();
        for level in 0..self.levels.len() {
            for (kind, bound) in self.level_gpu_kinds(level) {
                let lowest = limits.entry(kind.clone()).or_insert(bound);
                if bound.value < lowest.value {
                    *lowest = bound;
                }
            }
        }
        limits
            .into_iter()
            .map(|(kind, bound)| (kind, self.effective(bound)))
            .collect()
    }

    // Why a project gets no more GPUs of a kind.
    pub fn describe_gpu_kind(&self, level: usize, kind: &Kind, used: u64, maximum: u64) -> String {
        match self.levels.get(level).and_then(|at| at.path.as_ref()) {
            Some(path) => format!("project {path} uses {used} of {maximum} {kind} GPUs"),
            None => format!("a parent project has no room for more {kind} GPUs"),
        }
    }

    pub fn limit(&self, limit: Limit) -> Option<u64> {
        self.limit_from(limit).map(|bound| bound.value)
    }

    pub fn policy(&self) -> Policy {
        self.profiles()
            .map(|profile| profile.policy.clone())
            .reduce(|parent, child| parent.narrow(&child))
            .unwrap_or_default()
    }

    // Every level's budgets, each counting that level's subtree.
    pub fn budgets(&self) -> impl Iterator<Item = (usize, Layer, &Budget)> {
        self.levels.iter().enumerate().flat_map(|(index, level)| {
            let profile = level
                .profile
                .iter()
                .flat_map(|profile| &profile.quota.budgets)
                .map(move |budget| (index, Layer::Profile, budget));
            let restriction = level
                .restriction
                .quota
                .budgets
                .iter()
                .map(move |budget| (index, Layer::Restriction, budget));
            profile.chain(restriction)
        })
    }

    // The request rate of each level that sets one, which every request in
    // its subtree takes from; `token` selects the rate for each token.
    pub fn rates(&self, rate: RequestRate) -> impl Iterator<Item = (usize, u32)> + '_ {
        let rate = move |quota: &Quota| match rate {
            RequestRate::Project => quota.requests_per_minute,
            RequestRate::Token => quota.token_requests_per_minute,
        };
        self.levels
            .iter()
            .enumerate()
            .filter_map(move |(index, level)| {
                let profile = level
                    .profile
                    .as_ref()
                    .and_then(|profile| rate(&profile.quota));
                let restriction = rate(&level.restriction.quota);
                profile
                    .into_iter()
                    .chain(restriction)
                    .min()
                    .map(|rate| (index, rate))
            })
    }

    pub fn lowest_rate(&self, rate: RequestRate) -> Option<u32> {
        self.rates(rate).map(|(_, rate)| rate).min()
    }

    // The lowest ceiling a level sets, or `None` when only the compiled bound
    // applies.
    fn set_ceiling(&self, ceiling: Ceiling) -> Option<Bound> {
        self.levels
            .iter()
            .enumerate()
            .flat_map(|(index, level)| {
                let profile = level
                    .profile
                    .as_ref()
                    .and_then(|profile| profile.ceilings.get(ceiling))
                    .map(|value| Bound::at(value, Layer::Profile, index));
                let restriction = level
                    .restriction
                    .ceilings
                    .get(ceiling)
                    .map(|value| Bound::at(value, Layer::Restriction, index));
                profile.into_iter().chain(restriction)
            })
            .min_by_key(|bound| bound.value)
    }

    // Ceilings that levels set are validated against the compiled bound, so
    // one that is set is never above it.
    fn ceiling_from(&self, ceiling: Ceiling) -> Bound {
        self.set_ceiling(ceiling).unwrap_or_else(|| Bound {
            value: ceiling.maximum(),
            layer: Layer::BuiltIn,
            level: None,
        })
    }

    pub fn ceiling(&self, ceiling: Ceiling) -> u64 {
        self.ceiling_from(ceiling).value
    }

    // What an object that leaves `ceiling` out gets: the nearest level's
    // default or Capsid's, lowered to the ceiling, or the ceiling a level sets
    // when neither has a default.
    pub fn default_value(&self, ceiling: Ceiling) -> Option<u64> {
        let limit = self.ceiling(ceiling);
        self.profiles()
            .rev()
            .find_map(|profile| profile.defaults.get(ceiling))
            .or_else(|| ceiling.built_in_default())
            .map(|value| value.min(limit))
            .or_else(|| self.set_ceiling(ceiling).map(|bound| bound.value))
    }

    // Who set `bound` on `what`, and how to change it with `flag`. A level
    // above the caller's own project is not named.
    fn source(&self, bound: Bound, what: &str, flag: &str) -> (String, Option<String>) {
        let value = bound.value;
        let Some(index) = bound.level else {
            return (format!("{what} is at most {value}"), None);
        };

        let level = &self.levels[index];
        let Some(path) = &level.path else {
            return (format!("a parent project limits {what} to {value}"), None);
        };

        if bound.layer == Layer::Restriction {
            return (
                format!("project {path} restricts {what} to {value}"),
                Some(format!(
                    "a project admin can change it with `capsid --project {path} project restrict {flag}`"
                )),
            );
        }

        let profile = level
            .profile
            .as_ref()
            .map_or(DEFAULT, |profile| profile.name.as_str());
        let change = match index.checked_sub(1) {
            None => format!("the provider can raise it with `capsid profile put {profile} {flag}`"),
            Some(parent) => match &self.levels[parent].path {
                Some(parent) => format!(
                    "an operator of project {parent} can raise it with `capsid --project {parent} profile put {profile} {flag}`"
                ),
                None => "its parent project can raise it".to_owned(),
            },
        };
        let statement = match bound.layer {
            Layer::Share => format!(
                "project {path} gets {value} {what}, its share of the cluster's, since its profile {profile} sets none"
            ),
            _ => format!("project {path}'s profile {profile} limits {what} to {value}"),
        };
        (
            statement,
            Some(format!("{change} or give the project another profile")),
        )
    }

    // Refuses `value` above the ceiling, naming who can raise it.
    pub fn check(&self, ceiling: Ceiling, value: u64) -> Result<()> {
        let bound = self.ceiling_from(ceiling);
        if value <= bound.value {
            return Ok(());
        }
        Err(self.exceeded(ceiling, bound, &value.to_string()))
    }

    fn exceeded(&self, ceiling: Ceiling, bound: Bound, asked: &str) -> Error {
        let (statement, remedy) =
            self.source(bound, ceiling.as_str(), &format!("--ceiling {ceiling}=N"));
        Error::denied(match remedy {
            Some(remedy) => format!("{statement}, and this asks for {asked}; {remedy}"),
            None => format!("{statement}, and this asks for {asked}"),
        })
    }

    // Refuses a run that lasts longer than the project's may, or without an end
    // where one is set.
    pub fn check_instance_lifetime(&self, ms: Option<u64>) -> Result<()> {
        let ceiling = Ceiling::InstanceLifetimeMs;
        match (ms, self.set_ceiling(ceiling)) {
            (Some(ms), _) => self.check(ceiling, ms),
            (None, Some(bound)) => Err(self.exceeded(ceiling, bound, "no end")),
            (None, None) => Ok(()),
        }
    }

    // The value an object gets: what it asks for, or the default, refused
    // above the ceiling.
    pub fn resolve(&self, ceiling: Ceiling, requested: Option<u64>) -> Result<Option<u64>> {
        let value = requested.or_else(|| self.default_value(ceiling));
        if let Some(value) = value {
            self.check(ceiling, value)?;
        }
        Ok(value)
    }

    // How long a job attempt may run: what it asks for or the default, cut to
    // the current ceiling, so a lower ceiling reaches jobs already deployed.
    pub fn job_timeout(&self, requested: Option<u64>) -> Option<u64> {
        requested
            .or_else(|| self.default_value(Ceiling::JobTimeoutMs))
            .map(|timeout| timeout.min(self.ceiling(Ceiling::JobTimeoutMs)))
    }

    // Refuses a workload spec past the replica, attempt, or timeout ceilings.
    pub fn check_workload(&self, spec: &workload::Spec) -> Result<()> {
        self.check(Ceiling::WorkloadReplicas, u64::from(spec.replicas))?;
        if let Some(autoscale) = &spec.autoscale {
            self.check(Ceiling::WorkloadReplicas, u64::from(autoscale.max_replicas))?;
        }

        if let Some(job) = &spec.template.job {
            self.check(Ceiling::JobAttempts, u64::from(job.max_attempts))?;
            if let Some(timeout) = job.timeout_ms {
                self.check(Ceiling::JobTimeoutMs, timeout)?;
            }
        }
        Ok(())
    }

    pub fn check_dataset(&self, mib: u64) -> Result<()> {
        self.check(Ceiling::DatasetMib, mib)
    }

    pub fn check_object(&self, mib: u64) -> Result<()> {
        self.check(Ceiling::ObjectMib, mib)
    }

    pub fn check_function(&self, spec: &function::Spec) -> Result<()> {
        self.check_function_scale(spec.warm, spec.max_sandboxes)?;
        self.check(Ceiling::FunctionTimeoutMs, spec.timeout_ms)?;
        self.check(Ceiling::FunctionSetupTimeoutMs, spec.setup_timeout_ms)?;
        self.check(Ceiling::FunctionIdleMs, spec.idle_ms)
    }

    // Small values have no parts and are always allowed.
    pub fn check_function_value(&self, parts: usize) -> Result<()> {
        self.check(Ceiling::FunctionValueMib, len_u64(parts))
    }

    // `steps` counts the one about to be recorded.
    pub fn check_function_steps(&self, steps: u64) -> Result<()> {
        self.check(Ceiling::FunctionSteps, steps)
    }

    pub fn check_function_sleep(&self, ms: u64) -> Result<()> {
        self.check(Ceiling::FunctionSleepMs, ms)
    }

    // Fills in what each shard of a ledger may store when its spec leaves it
    // out, and refuses more than the ceiling.
    pub fn admit_ledger(&self, spec: &mut ledger::Spec) -> Result<()> {
        spec.max_mib = self
            .resolve(Ceiling::LedgerStorageMib, spec.max_mib.map(u64::from))?
            .map(|mib| to_u32(mib, "ledger storage MiB"))
            .transpose()?;
        Ok(())
    }

    // A limit that a ledger's workers apply: the ceiling a level sets, or
    // Capsid's own value, which is below the highest a profile may set.
    pub fn ledger_limit(&self, ceiling: Ceiling) -> u64 {
        let bound = self.ceiling_from(ceiling);
        match (bound.layer, ceiling.built_in_default()) {
            (Layer::BuiltIn, Some(value)) => value,
            _ => bound.value,
        }
    }

    // Fills in the shards and the storage that a class with storage leaves
    // out, from the defaults, and refuses either above its ceiling. The
    // shards are fixed from then on, so a class keeps what it was created
    // with.
    pub fn admit_durable_class(&self, spec: &mut durable::ClassSpec) -> Result<()> {
        if spec.is_script() && spec.storage_mib.is_none() {
            spec.storage_mib = self
                .resolve(Ceiling::DurableStorageMib, None)?
                .map(|mib| to_u32(mib, "durable storage MiB"))
                .transpose()?;
        }

        if let Some(storage_mib) = spec.storage_mib {
            self.check(Ceiling::DurableStorageMib, u64::from(storage_mib))?;
        }

        if spec.has_shards() && spec.shards.is_none() {
            spec.shards = self
                .resolve(Ceiling::DurableShards, None)?
                .map(|shards| to_u16(shards, "durable shards"))
                .transpose()?;
        }

        if spec.has_shards() {
            self.check(Ceiling::DurableShards, u64::from(spec.shard_count()))?;
        }
        Ok(())
    }

    // What one durable of the project may do at a time, under the current
    // ceilings, so a lower ceiling reaches classes that exist.
    pub fn durable_limits(&self) -> durable::Limits {
        durable::Limits {
            waiting: self.ceiling(Ceiling::DurableWaiting),
            alarm_ms: self.ceiling(Ceiling::DurableAlarmMs),
            sockets: self.ceiling(Ceiling::DurableSockets),
        }
    }

    pub fn check_function_scale(&self, warm: u16, max_sandboxes: u16) -> Result<()> {
        self.check(Ceiling::FunctionSandboxes, u64::from(max_sandboxes))?;
        self.check(Ceiling::FunctionWarm, u64::from(warm))
    }

    // Why a change that needs `shortfall` more is refused, naming who can
    // raise the limit. A level above the caller's own project shows neither
    // its name nor its usage.
    pub fn describe(&self, shortfall: &Shortfall) -> String {
        let limit = shortfall.limit;
        let unit = limit.unit();
        let Some(bound) = self.level_limit(shortfall.level, limit) else {
            return format!("this needs {} more {unit}", shortfall.needed);
        };

        let Some(path) = self
            .levels
            .get(shortfall.level)
            .and_then(|level| level.path.as_ref())
        else {
            return format!(
                "a parent project has no room for {} more {unit}",
                shortfall.needed
            );
        };

        let (_, remedy) = self.source(bound, limit.as_str(), &format!("--{}", limit.flag()));
        let below = if shortfall.level + 1 < self.levels.len() {
            ", counting the projects below it"
        } else {
            ""
        };
        let usage = format!(
            "project {path} uses {} of {} {unit}{below}; this needs {}",
            shortfall.used, shortfall.maximum, shortfall.needed,
        );
        match remedy {
            Some(remedy) => format!("{usage}; {remedy}"),
            None => usage,
        }
    }

    // Why a used-up budget refuses, naming its level and layer.
    pub fn describe_budget(&self, level: usize, layer: Layer, budget: &Budget) -> String {
        let Some(path) = self.levels.get(level).and_then(|at| at.path.as_ref()) else {
            return format!(
                "a parent project used its budget of {} {} this {}",
                budget.amount, budget.measure, budget.period
            );
        };

        let owner = match (layer, &self.levels[level].profile) {
            (Layer::Restriction, _) => "its restriction".to_owned(),
            (_, Some(profile)) => format!("its profile {}", profile.name),
            (_, None) => "its profile".to_owned(),
        };
        format!("{} under {owner}", budget.describe(path))
    }

    fn effective(&self, bound: Bound) -> Effective {
        Effective {
            value: bound.value,
            from: bound.layer,
            project: bound
                .level
                .and_then(|level| self.levels.get(level)?.path.clone()),
        }
    }

    pub fn summary(&self) -> Summary {
        Summary {
            limits: Limit::ALL
                .iter()
                .copied()
                .filter_map(|limit| Some((limit, self.effective(self.limit_from(limit)?))))
                .collect(),
            gpu_kinds: self.policy().gpu_kinds,
            network_mib: self.policy().network_mib,
            standby: self.policy().standby,
            standby_every_ms: self.policy().standby_every_ms,
            gpu_limits: self.gpu_kind_limits(),
            ceilings: Ceiling::ALL
                .iter()
                .copied()
                .filter_map(|ceiling| Some((ceiling, self.effective(self.set_ceiling(ceiling)?))))
                .collect(),
            defaults: Ceiling::ALL
                .iter()
                .copied()
                .filter(|ceiling| ceiling.has_default())
                .filter_map(|ceiling| Some((ceiling, self.default_value(ceiling)?)))
                .collect(),
            budgets: self
                .budgets()
                .map(|(level, from, budget)| LayeredBudget {
                    budget: budget.to_string(),
                    from,
                    project: self.levels.get(level).and_then(|at| at.path.clone()),
                })
                .collect(),
            requests_per_minute: self.lowest_rate(RequestRate::Project),
            token_requests_per_minute: self.lowest_rate(RequestRate::Token),
        }
    }
}

// A value that applies, the layer that set it, and the project whose layer
// it is when the caller may see it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Effective {
    pub value: u64,

    pub from: Layer,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LayeredBudget {
    pub budget: String,

    pub from: Layer,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

// What applies in a project, each value with the layer that set it; limits
// and ceilings nothing sets are left out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Summary {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub limits: BTreeMap<Limit, Effective>,

    // MiB a second, each way, for one instance.
    pub network_mib: u32,

    pub standby: Standby,

    pub standby_every_ms: u64,

    // The kinds of GPU that the project may use, and how many of one kind.
    pub gpu_kinds: Kinds,

    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub gpu_limits: BTreeMap<Kind, Effective>,

    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub ceilings: BTreeMap<Ceiling, Effective>,

    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub defaults: BTreeMap<Ceiling, u64>,

    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub budgets: Vec<LayeredBudget>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_requests_per_minute: Option<u32>,
}

// The lower of two values; the first wins a tie.
fn lower(first: Option<Bound>, second: Option<Bound>) -> Option<Bound> {
    first
        .into_iter()
        .chain(second)
        .min_by_key(|bound| bound.value)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ProfileList {
    pub profiles: Vec<Profile>,

    // How many projects name each profile.
    pub projects: BTreeMap<String, u64>,
}

#[cfg(test)]
mod tests;
