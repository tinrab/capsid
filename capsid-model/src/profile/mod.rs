use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    cluster::Labels,
    error::{Error, Result},
    is_default, job,
    name::NameRule,
    project::{
        Budget, EgressMode, Limit, PortRange, Policy, Quota, RuntimeChoice, Shortfall, present,
    },
    runtime, script, workload,
};

// What a project gets when it names no other profile; providers change it to
// suit their smallest plan.
pub const DEFAULT: &str = "default";

// The `default` project's profile, which the provider may also give its own
// projects; it cannot change.
pub const UNRESTRICTED: &str = "unrestricted";

pub const MAX_PROFILES: u64 = 256;

pub const PROFILE_NAME: NameRule = NameRule::dns_label(
    "profile names require 1 to 63 lowercase letters, digits, or hyphens and start with a letter or digit",
);

named_enum! {
    // The largest single object of a kind that a project may create.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub enum Ceiling {
        InstanceVcpus = "instance_vcpus",
        InstanceMemoryMib = "instance_memory_mib",
        InstanceWritableMib = "instance_writable_mib",
        InstanceGpus = "instance_gpus",
        WorkloadReplicas = "workload_replicas",
        JobTimeoutMs = "job_timeout_ms",
        JobAttempts = "job_attempts",
        ScriptCpuMs = "script_cpu_ms",
        ScriptMemoryMib = "script_memory_mib",
        ScriptWallMs = "script_wall_ms",
        ScriptSubrequests = "script_subrequests",
        ScriptWaitUntilMs = "script_wait_until_ms",
    }
}

impl Ceiling {
    pub const ALL: [Self; 12] = [
        Self::InstanceVcpus,
        Self::InstanceMemoryMib,
        Self::InstanceWritableMib,
        Self::InstanceGpus,
        Self::WorkloadReplicas,
        Self::JobTimeoutMs,
        Self::JobAttempts,
        Self::ScriptCpuMs,
        Self::ScriptMemoryMib,
        Self::ScriptWallMs,
        Self::ScriptSubrequests,
        Self::ScriptWaitUntilMs,
    ];

    // The bound compiled into Capsid, which protects the host and the wire
    // whatever a profile says.
    pub fn maximum(self) -> u64 {
        match self {
            Self::InstanceVcpus => u64::from(runtime::MAX_VCPUS),
            Self::InstanceMemoryMib => u64::from(runtime::MAX_MEMORY_MIB),
            Self::InstanceWritableMib => u64::from(runtime::MAX_WRITABLE_MIB),
            Self::InstanceGpus => u64::from(u8::MAX),
            Self::WorkloadReplicas => u64::from(workload::MAX_REPLICAS),
            Self::JobTimeoutMs => job::MAX_TIMEOUT_MS,
            Self::JobAttempts => u64::from(job::MAX_ATTEMPTS),
            Self::ScriptCpuMs => script::MAX_CPU_MS,
            Self::ScriptMemoryMib => u64::from(script::MAX_MEMORY_MIB),
            Self::ScriptWallMs | Self::ScriptWaitUntilMs => script::MAX_WALL_MS,
            Self::ScriptSubrequests => u64::from(script::MAX_SUBREQUESTS),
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
            Self::InstanceGpus | Self::ScriptSubrequests | Self::ScriptWaitUntilMs => 0,
            Self::InstanceVcpus
            | Self::WorkloadReplicas
            | Self::JobAttempts
            | Self::ScriptCpuMs
            | Self::ScriptWallMs => 1,
        }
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
            Self::ScriptWaitUntilMs => Some(limits.wait_until_ms),
            _ => None,
        }
    }

    // Whether a spec may leave the value out, so that a profile's default
    // fills it.
    pub fn has_default(self) -> bool {
        matches!(
            self,
            Self::JobTimeoutMs
                | Self::ScriptCpuMs
                | Self::ScriptMemoryMib
                | Self::ScriptWallMs
                | Self::ScriptSubrequests
                | Self::ScriptWaitUntilMs
        )
    }
}

impl FromStr for Ceiling {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value).ok_or_else(|| {
            let names: Vec<&str> = Self::ALL.iter().map(|ceiling| ceiling.as_str()).collect();
            Error::invalid(format!("a ceiling is one of {}", names.join(", ")))
        })
    }
}

// Values by ceiling; a ceiling left out is not bounded at this layer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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

    fn validate(&self) -> Result<()> {
        for (ceiling, value) in self.iter() {
            if !(ceiling.minimum()..=ceiling.maximum()).contains(&value) {
                return Err(Error::invalid(format!(
                    "{ceiling} must be between {} and {}",
                    ceiling.minimum(),
                    ceiling.maximum()
                )));
            }
        }
        Ok(())
    }
}

// A `CEILING=VALUE` pair, or `CEILING` alone to clear it.
pub fn parse_setting(value: &str) -> Result<(Ceiling, Option<u64>)> {
    match value.split_once('=') {
        Some((ceiling, value)) => {
            let value = value
                .parse()
                .map_err(|_| Error::invalid("a ceiling value is a whole number"))?;
            Ok((ceiling.parse()?, Some(value)))
        }
        None => Ok((value.parse()?, None)),
    }
}

// What a provider sells in one plan, applied to every project that names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub name: String,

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
    // `default` as Capsid ships it, before a provider changes it.
    pub fn built_in_default() -> Self {
        Self {
            name: DEFAULT.to_owned(),
            quota: Quota::default(),
            policy: Policy::default(),
            ceilings: Ceilings::default(),
            defaults: Ceilings::default(),
            built_in: true,
        }
    }

    pub fn unrestricted() -> Self {
        Self {
            name: UNRESTRICTED.to_owned(),
            policy: Policy::unrestricted(),
            ..Self::built_in_default()
        }
    }

    // A new profile starts from `default` as Capsid ships it.
    pub fn named(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            built_in: false,
            ..Self::built_in_default()
        }
    }

    pub fn validate(&self) -> Result<()> {
        PROFILE_NAME.validate(&self.name)?;
        self.quota.validate_budgets()?;
        self.ceilings.validate()?;
        for (ceiling, value) in self.defaults.iter() {
            if !ceiling.has_default() {
                return Err(Error::invalid(format!(
                    "{ceiling} has no default; objects always set it"
                )));
            }

            if !(ceiling.minimum()..=ceiling.maximum()).contains(&value) {
                return Err(Error::invalid(format!(
                    "the default {ceiling} must be between {} and {}",
                    ceiling.minimum(),
                    ceiling.maximum()
                )));
            }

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

    pub fn validate(&self) -> Result<()> {
        self.quota.validate_budgets()?;
        self.ceilings.validate()
    }
}

// Changes to quota totals, budgets, rates, and ceilings, for a profile or a
// restriction.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LimitsUpdate {
    // Limits to set; `None` clears a limit.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub limits: Vec<(Limit, Option<u64>)>,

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
#[serde(default, deny_unknown_fields)]
pub struct PolicyUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtimes: Option<BTreeSet<RuntimeChoice>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<bool>,

    // `Some(None)` closes host ports.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub host_ports: Option<Option<PortRange>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_bind: Option<bool>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressMode>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement: Option<Labels>,
}

impl PolicyUpdate {
    pub fn apply(&self, policy: &mut Policy) {
        if let Some(runtimes) = &self.runtimes {
            policy.runtimes.clone_from(runtimes);
        }

        if let Some(gpus) = self.gpus {
            policy.gpus = gpus;
        }

        if let Some(host_ports) = self.host_ports {
            policy.host_ports = host_ports;
        }

        if let Some(public_bind) = self.public_bind {
            policy.public_bind = public_bind;
        }

        if let Some(egress) = self.egress {
            policy.egress = egress;
        }

        if let Some(placement) = &self.placement {
            policy.placement.clone_from(placement);
        }
    }
}

// Creates a profile from `default` as Capsid ships it, or changes one.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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
    pub enum Layer {
        BuiltIn = "built_in",
        // A project other than `default`'s share of a cluster-wide limit.
        Share = "share",
        Profile = "profile",
        Restriction = "restriction",
    }
}

// What applies to one project: its profile, then its restriction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Terms {
    pub project: String,

    // The `default` project leaves unset limits unbounded rather than taking
    // a share of the cluster's.
    #[serde(default, skip_serializing_if = "is_default")]
    pub default_project: bool,

    pub profile: Profile,

    #[serde(default, skip_serializing_if = "Restriction::is_empty")]
    pub restriction: Restriction,
}

fn lower(first: Option<(u64, Layer)>, second: Option<(u64, Layer)>) -> Option<(u64, Layer)> {
    match (first, second) {
        (Some(first), Some(second)) if second.0 < first.0 => Some(second),
        (Some(first), _) => Some(first),
        (None, second) => second,
    }
}

impl Terms {
    // The most the project may hold of `limit`, and the layer that set it.
    pub fn limit_from(&self, limit: Limit) -> Option<(u64, Layer)> {
        let profile = match self.profile.quota.get(limit) {
            Some(value) => Some((value, Layer::Profile)),
            None if self.default_project => None,
            None => limit.default_share().map(|value| (value, Layer::Share)),
        };
        let restriction = self
            .restriction
            .quota
            .get(limit)
            .map(|value| (value, Layer::Restriction));
        lower(profile, restriction)
    }

    pub fn limit(&self, limit: Limit) -> Option<u64> {
        self.limit_from(limit).map(|(value, _)| value)
    }

    pub fn policy(&self) -> &Policy {
        &self.profile.policy
    }

    pub fn budgets(&self) -> impl Iterator<Item = (Layer, &Budget)> {
        self.profile
            .quota
            .budgets
            .iter()
            .map(|budget| (Layer::Profile, budget))
            .chain(
                self.restriction
                    .quota
                    .budgets
                    .iter()
                    .map(|budget| (Layer::Restriction, budget)),
            )
    }

    pub fn requests_per_minute(&self) -> Option<u32> {
        min_set(
            self.profile.quota.requests_per_minute,
            self.restriction.quota.requests_per_minute,
        )
    }

    pub fn token_requests_per_minute(&self) -> Option<u32> {
        min_set(
            self.profile.quota.token_requests_per_minute,
            self.restriction.quota.token_requests_per_minute,
        )
    }

    // The lowest ceiling a profile or restriction sets, or `None` when only
    // the compiled bound applies.
    pub fn set_ceiling(&self, ceiling: Ceiling) -> Option<(u64, Layer)> {
        lower(
            self.profile
                .ceilings
                .get(ceiling)
                .map(|value| (value, Layer::Profile)),
            self.restriction
                .ceilings
                .get(ceiling)
                .map(|value| (value, Layer::Restriction)),
        )
    }

    pub fn ceiling_from(&self, ceiling: Ceiling) -> (u64, Layer) {
        lower(
            Some((ceiling.maximum(), Layer::BuiltIn)),
            self.set_ceiling(ceiling),
        )
        .unwrap_or((ceiling.maximum(), Layer::BuiltIn))
    }

    pub fn ceiling(&self, ceiling: Ceiling) -> u64 {
        self.ceiling_from(ceiling).0
    }

    // What an object that leaves `ceiling` out gets: the profile's default or
    // Capsid's, lowered to the ceiling, or the ceiling a profile or
    // restriction sets when neither has a default.
    pub fn default(&self, ceiling: Ceiling) -> Option<u64> {
        let limit = self.ceiling(ceiling);
        self.profile
            .defaults
            .get(ceiling)
            .or_else(|| ceiling.built_in_default())
            .map(|value| value.min(limit))
            .or_else(|| self.set_ceiling(ceiling).map(|(value, _)| value))
    }

    // Refuses `value` above the ceiling, naming who can raise it.
    pub fn check(&self, ceiling: Ceiling, value: u64) -> Result<()> {
        let (limit, layer) = self.ceiling_from(ceiling);
        if value <= limit {
            return Ok(());
        }

        let project = &self.project;
        let profile = &self.profile.name;
        Err(Error::denied(match layer {
            Layer::Restriction => format!(
                "project {project} restricts {ceiling} to {limit}, and this asks for {value}; a project admin can change it with `capsid project restrict --ceiling {ceiling}`"
            ),
            Layer::Profile | Layer::Share => format!(
                "project {project}'s profile {profile} limits {ceiling} to {limit}, and this asks for {value}; the provider can raise it with `capsid profile set {profile} --ceiling {ceiling}=N` or give the project another profile"
            ),
            Layer::BuiltIn => format!("{ceiling} is at most {limit}, and this asks for {value}"),
        }))
    }

    // The value an object gets: what it asks for, or the default, refused
    // above the ceiling.
    pub fn resolve(&self, ceiling: Ceiling, requested: Option<u64>) -> Result<Option<u64>> {
        let value = requested.or_else(|| self.default(ceiling));
        if let Some(value) = value {
            self.check(ceiling, value)?;
        }
        Ok(value)
    }

    // How long a job attempt may run: what it asks for or the default, cut to
    // the current ceiling, so a lower ceiling reaches jobs already deployed.
    pub fn job_timeout(&self, requested: Option<u64>) -> Option<u64> {
        requested
            .or_else(|| self.default(Ceiling::JobTimeoutMs))
            .map(|timeout| timeout.min(self.ceiling(Ceiling::JobTimeoutMs)))
    }

    // Refuses a workload spec past the replica, attempt, or timeout ceilings.
    pub fn check_workload(&self, spec: &workload::Spec) -> Result<()> {
        self.check(Ceiling::WorkloadReplicas, u64::from(spec.replicas))?;
        if let Some(autoscale) = &spec.autoscale {
            self.check(
                Ceiling::WorkloadReplicas,
                u64::from(autoscale.max_replicas),
            )?;
        }

        if let Some(job) = &spec.template.job {
            self.check(Ceiling::JobAttempts, u64::from(job.max_attempts))?;
            if let Some(timeout) = job.timeout_ms {
                self.check(Ceiling::JobTimeoutMs, timeout)?;
            }
        }
        Ok(())
    }

    // Why a change that needs `shortfall` more is refused, naming who can
    // raise the limit.
    pub fn describe(&self, shortfall: &Shortfall) -> String {
        let project = &self.project;
        let profile = &self.profile.name;
        let change = match self.limit_from(shortfall.limit).map(|(_, layer)| layer) {
            Some(Layer::Restriction) => format!(
                "a project admin can raise its restriction with `capsid project restrict --{}`",
                shortfall.limit.flag()
            ),
            _ => format!(
                "the provider can raise it with `capsid profile set {profile} --{}` or give the project another profile",
                shortfall.limit.flag()
            ),
        };
        format!(
            "project {project} uses {} of {} {}; this needs {}; {change}",
            shortfall.used,
            shortfall.maximum,
            shortfall.limit.unit(),
            shortfall.needed,
        )
    }

    // Why a used-up budget refuses, naming its layer.
    pub fn describe_budget(&self, layer: Layer, budget: &Budget) -> String {
        let owner = match layer {
            Layer::Restriction => "its restriction".to_owned(),
            _ => format!("its profile {}", self.profile.name),
        };
        format!("{} under {owner}", budget.describe(&self.project))
    }
}

fn min_set(first: Option<u32>, second: Option<u32>) -> Option<u32> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (first, second) => first.or(second),
    }
}

// A value that applies and the layer that set it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Effective {
    pub value: u64,

    pub from: Layer,
}

impl From<(u64, Layer)> for Effective {
    fn from((value, from): (u64, Layer)) -> Self {
        Self { value, from }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LayeredBudget {
    pub budget: String,

    pub from: Layer,
}

// What applies in a project, each value with the layer that set it; limits
// and ceilings nothing sets are left out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Summary {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub limits: BTreeMap<Limit, Effective>,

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

impl Terms {
    pub fn summary(&self) -> Summary {
        Summary {
            limits: Limit::ALL
                .into_iter()
                .filter_map(|limit| Some((limit, self.limit_from(limit)?.into())))
                .collect(),
            ceilings: Ceiling::ALL
                .into_iter()
                .filter_map(|ceiling| Some((ceiling, self.set_ceiling(ceiling)?.into())))
                .collect(),
            defaults: Ceiling::ALL
                .into_iter()
                .filter(|ceiling| ceiling.has_default())
                .filter_map(|ceiling| Some((ceiling, self.default(ceiling)?)))
                .collect(),
            budgets: self
                .budgets()
                .map(|(from, budget)| LayeredBudget {
                    budget: budget.to_string(),
                    from,
                })
                .collect(),
            requests_per_minute: self.requests_per_minute(),
            token_requests_per_minute: self.token_requests_per_minute(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileList {
    pub profiles: Vec<Profile>,

    // How many projects name each profile.
    pub projects: BTreeMap<String, u64>,
}

#[cfg(test)]
mod tests;
