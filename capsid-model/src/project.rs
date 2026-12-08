use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    ops::RangeInclusive,
    str::FromStr,
};

use capsid_protocol::{named_enum, session};
use jiff::{Timestamp, civil::Time, tz::Offset};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{
    EgressPolicy, InstanceId, Isolation, ProjectId, RequestId, Runtime, access,
    cluster::Labels,
    durable,
    error::{Error, Result},
    is_default,
    job::group,
    ledger,
    name::NameRule,
    pool, private_network,
    profile::{self, Restriction, Terms},
    script, template,
    time::UnixMillis,
    usage::Meter,
    workload, workspace,
};

pub const DEFAULT: &str = "default";

pub const MAX_PROJECTS: u64 = 16_384;

// The most projects on a path from the cluster down, the project included.
pub const MAX_DEPTH: usize = 5;

pub const PROJECT_NAME: NameRule = NameRule::dns_label(
    "project names require 1 to 63 lowercase letters, digits, or hyphens and start with a letter or digit",
);

pub const PROJECT_KIND: NameRule = NameRule::dns_label(
    "a project kind requires 1 to 63 lowercase letters, digits, or hyphens and starts with a letter or digit",
);

// The names of a project path, each checked, at most `MAX_DEPTH` of them.
pub fn path_names(path: &str) -> Result<Vec<&str>> {
    let names: Vec<&str> = path.split('/').collect();
    if names.len() > MAX_DEPTH {
        return Err(Error::invalid(format!(
            "a project path has at most {MAX_DEPTH} names"
        )));
    }

    for name in &names {
        PROJECT_NAME.validate(name)?;
    }
    Ok(names)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub id: ProjectId,

    // Unique among its siblings.
    pub name: String,

    // The names from the top down to this project, such as `x/acme/shop`.
    // A caller sees it from its own project down.
    pub path: String,

    // `None` for a project at the top of the tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ProjectId>,

    // What the platform above calls this level, such as `team` or `app`;
    // Capsid never reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,

    // A profile of its parent, or of the cluster at the top. A project below
    // the top without one takes its ancestors' terms unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,

    // What the project's own admins set inside the profile.
    #[serde(default, skip_serializing_if = "Restriction::is_empty")]
    pub restriction: Restriction,

    // The provider's own records, such as a customer or a plan.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspension: Option<Suspension>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal: Option<Removal>,

    pub created_at: UnixMillis,
}

impl Project {
    pub fn default_project(created_at: UnixMillis) -> Self {
        Self {
            id: ProjectId::DEFAULT,
            name: DEFAULT.to_owned(),
            path: DEFAULT.to_owned(),
            parent: None,
            kind: None,
            profile: Some(profile::UNRESTRICTED.to_owned()),
            restriction: Restriction::default(),
            labels: Labels::default(),
            suspension: None,
            removal: None,
            created_at,
        }
    }

    pub fn is_default(&self) -> bool {
        self.id == ProjectId::DEFAULT
    }

    // How deep the project is: 1 at the top.
    pub fn depth(&self) -> usize {
        self.path.split('/').count()
    }
}

// A suspended project admits no new compute; resume starts the instances
// that suspension stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Suspension {
    pub at: UnixMillis,

    // Why the controller suspended it; `None` when an operator did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    pub stopped: Vec<InstanceId>,
}

// A project being purged admits nothing new while the controller removes
// everything in it, then the project itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Removal {
    pub request_id: RequestId,

    pub started_at: UnixMillis,

    // Why the last pass could not remove something; it tries again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    // Removes everything in the project first, instead of refusing while it
    // holds anything.
    #[serde(default, skip_serializing_if = "is_default")]
    pub purge: bool,
}

// What suspend or resume did, with the instances it could not stop or start.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transition {
    pub project: Project,

    pub changed: Vec<String>,

    pub skipped: Vec<Skipped>,
}

impl Transition {
    // A project already in the state asked for.
    pub fn unchanged(project: Project) -> Self {
        Self {
            project,
            changed: Vec::new(),
            skipped: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Skipped {
    pub instance: String,

    pub reason: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ListQuery {
    // Labels a listed project carries, as `KEY=VALUE[,KEY=VALUE]`.
    pub selector: Option<String>,
}

// The limits a profile or a restriction sets; `Project::terms` says what an
// unset one means.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Quota {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vcpus: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub instances: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub sessions: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub networks: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledgers: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub pools: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub durable_classes: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub scripts: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub workloads: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_groups: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub templates: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspaces: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u32>,

    // Projects below, counted through every level.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projects: Option<u32>,

    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub budgets: Vec<Budget>,

    // API requests a minute each daemon serves the project, and each of its
    // tokens; every daemon counts its own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_requests_per_minute: Option<u32>,
}

pub const MAX_BUDGETS: usize = 16;

named_enum! {
    // Who else sees an image name or a template of a project.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Share {
        #[default]
        Private = "private",
        // Every project below the owner.
        Subtree = "subtree",
        // Every project; sharing with the cluster takes a write on it.
        Cluster = "cluster",
    }
}

impl FromStr for Share {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("a share is private, subtree, or cluster"))
    }
}

// A project and the projects above it, top first: what finds the image names
// and templates its ancestors share with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lineage(Vec<ProjectId>);

impl Lineage {
    // `path` runs from the top down to the project, which comes last.
    pub fn create(path: Vec<ProjectId>) -> Result<Self> {
        if path.is_empty() {
            return Err(Error::invalid("a lineage names its project"));
        }
        Ok(Self(path))
    }

    // A project at the top, with nothing above it.
    pub fn top(project: ProjectId) -> Self {
        Self(vec![project])
    }

    pub fn project(&self) -> ProjectId {
        self.0[self.0.len() - 1]
    }

    // The projects above, nearest first.
    pub fn ancestors(&self) -> impl Iterator<Item = ProjectId> + '_ {
        self.0[..self.0.len() - 1].iter().rev().copied()
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Period {
        Day = "day",
        Month = "month",
    }
}

impl Period {
    // When the period that holds `now` began, in UTC.
    pub fn start(self, now: UnixMillis) -> UnixMillis {
        let started = i64::try_from(now.as_ms())
            .ok()
            .and_then(|ms| Timestamp::from_millisecond(ms).ok())
            .map(|time| Offset::UTC.to_datetime(time).date())
            .map(|date| match self {
                Self::Day => date,
                Self::Month => date.first_of_month(),
            })
            .and_then(|date| {
                Offset::UTC
                    .to_timestamp(date.to_datetime(Time::midnight()))
                    .ok()
            })
            .and_then(|start| u64::try_from(start.as_millisecond()).ok());
        UnixMillis::from_ms(started.unwrap_or_default())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Overrun {
        // New work is refused; what runs keeps running.
        #[default]
        Refuse = "refuse",
        // The project is suspended too.
        Stop = "stop",
    }
}

// How much of a meter a project may use in each period, written
// `METER=AMOUNT/PERIOD[:stop]`, such as `vcpu_seconds=36000/day:stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub meter: Meter,

    pub amount: u64,

    pub period: Period,

    #[serde(default, skip_serializing_if = "is_default")]
    pub overrun: Overrun,
}

impl Budget {
    pub fn describe(&self, project: &str) -> String {
        format!(
            "project {project} used its budget of {} {} this {}",
            self.amount, self.meter, self.period
        )
    }
}

impl FromStr for Budget {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid("a budget is METER=AMOUNT/PERIOD[:stop], such as vcpu_seconds=3600/day")
        };
        let (meter, rest) = value.split_once('=').ok_or_else(invalid)?;
        let (amount, rest) = rest.split_once('/').ok_or_else(invalid)?;
        let (period, overrun) = match rest.split_once(':') {
            Some((period, overrun)) => (period, Some(overrun)),
            None => (rest, None),
        };
        Ok(Self {
            meter: meter.parse()?,
            amount: amount.parse().map_err(|_| invalid())?,
            period: Period::from_name(period).ok_or_else(invalid)?,
            overrun: overrun
                .map(|overrun| Overrun::from_name(overrun).ok_or_else(invalid))
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

impl fmt::Display for Budget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}={}/{}", self.meter, self.amount, self.period)?;
        if self.overrun == Overrun::Stop {
            formatter.write_str(":stop")?;
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum Limit {
        Vcpus = "vcpus",
        MemoryMib = "memory_mib",
        Gpus = "gpus",
        Instances = "instances",
        DiskMib = "disk_mib",
        SnapshotMib = "snapshot_mib",
        Sessions = "sessions",
        Networks = "networks",
        Ledgers = "ledgers",
        Pools = "pools",
        DurableClasses = "durable_classes",
        Scripts = "scripts",
        Workloads = "workloads",
        JobGroups = "job_groups",
        Templates = "templates",
        Workspaces = "workspaces",
        Tokens = "tokens",
        Projects = "projects",
    }
}

// A project other than `default` that leaves a cluster-wide limit unset gets
// this fraction of it.
pub const DEFAULT_SHARE: u64 = 8;

// A project other than `default` holds at most this fraction of a queue that
// every project shares, so a queue one project fills still admits others.
const QUEUE_SHARE: u64 = 4;

pub fn queue_share(capacity: u64) -> u64 {
    capacity.div_ceil(QUEUE_SHARE)
}

// Why a shared queue of `capacity` entries refuses one more from `project`,
// which holds `held` of the `queued` entries.
pub fn queue_refusal(
    queue: &str,
    capacity: u64,
    project: ProjectId,
    held: u64,
    queued: u64,
) -> Option<String> {
    let share = queue_share(capacity);
    if project != ProjectId::DEFAULT && held >= share {
        return Some(format!(
            "the project holds {share} entries of the {queue}, its share"
        ));
    }

    (queued >= capacity).then(|| format!("the {queue} is full"))
}

impl Limit {
    pub const ALL: [Self; 18] = [
        Self::Vcpus,
        Self::MemoryMib,
        Self::Gpus,
        Self::Instances,
        Self::DiskMib,
        Self::SnapshotMib,
        Self::Sessions,
        Self::Networks,
        Self::Ledgers,
        Self::Pools,
        Self::DurableClasses,
        Self::Scripts,
        Self::Workloads,
        Self::JobGroups,
        Self::Templates,
        Self::Workspaces,
        Self::Tokens,
        Self::Projects,
    ];

    pub fn unit(self) -> &'static str {
        match self {
            Self::Vcpus => "vCPUs",
            Self::MemoryMib | Self::DiskMib | Self::SnapshotMib => "MiB",
            Self::Gpus => "GPUs",
            Self::Instances => "instances",
            Self::Sessions => "sessions",
            Self::Networks => "private networks",
            Self::Ledgers => "ledgers",
            Self::Pools => "pools",
            Self::DurableClasses => "durable classes",
            Self::Scripts => "scripts",
            Self::Workloads => "workloads",
            Self::JobGroups => "job groups",
            Self::Templates => "templates",
            Self::Workspaces => "workspaces",
            Self::Tokens => "tokens",
            Self::Projects => "projects",
        }
    }

    // The `capsid project` option that sets the limit.
    pub fn flag(self) -> &'static str {
        match self {
            Self::Vcpus => "vcpus",
            Self::MemoryMib => "memory",
            Self::Gpus => "gpus",
            Self::Instances => "instances",
            Self::DiskMib => "disk",
            Self::SnapshotMib => "snapshots",
            Self::Sessions => "sessions",
            Self::Networks => "networks",
            Self::Ledgers => "ledgers",
            Self::Pools => "pools",
            Self::DurableClasses => "durable-classes",
            Self::Scripts => "scripts",
            Self::Workloads => "workloads",
            Self::JobGroups => "job-groups",
            Self::Templates => "templates",
            Self::Workspaces => "workspaces",
            Self::Tokens => "tokens",
            Self::Projects => "projects",
        }
    }

    // The most the cluster holds of a kind of record, across every project.
    pub fn cluster_cap(self) -> Option<u64> {
        match self {
            Self::Networks => Some(private_network::MAX_NETWORKS),
            Self::Ledgers => Some(ledger::MAX_LEDGERS as u64),
            Self::Pools => Some(u64::from(pool::MAX_POOLS)),
            Self::DurableClasses => Some(u64::from(durable::MAX_CLASSES)),
            Self::Scripts => Some(u64::from(script::MAX_SCRIPTS)),
            Self::Workloads => Some(workload::MAX_WORKLOADS as u64),
            Self::JobGroups => Some(group::MAX_GROUPS as u64),
            Self::Templates => Some(template::MAX_TEMPLATES as u64),
            Self::Workspaces => Some(workspace::MAX_WORKSPACES as u64),
            Self::Tokens => Some(access::MAX_TOKENS),
            Self::Projects => Some(MAX_PROJECTS),
            Self::Vcpus
            | Self::MemoryMib
            | Self::Gpus
            | Self::Instances
            | Self::DiskMib
            | Self::SnapshotMib
            | Self::Sessions => None,
        }
    }

    // What applies when a project other than `default` leaves this limit
    // unset. Sessions are counted per daemon.
    pub fn default_share(self) -> Option<u64> {
        match self {
            Self::Sessions => Some(session::MAX_ACTIVE as u64 / 2),
            limit => limit.cluster_cap().map(|cap| cap.div_ceil(DEFAULT_SHARE)),
        }
    }
}

impl FromStr for Limit {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value).ok_or_else(|| {
                Error::invalid(
                    "a quota limit is vcpus, memory_mib, gpus, instances, disk_mib, snapshot_mib, sessions, networks, ledgers, pools, durable_classes, scripts, workloads, job_groups, templates, workspaces, tokens, or projects",
                )
            })
    }
}

impl Quota {
    pub fn get(&self, limit: Limit) -> Option<u64> {
        match limit {
            Limit::Vcpus => self.vcpus.map(u64::from),
            Limit::MemoryMib => self.memory_mib,
            Limit::Gpus => self.gpus.map(u64::from),
            Limit::Instances => self.instances.map(u64::from),
            Limit::DiskMib => self.disk_mib,
            Limit::SnapshotMib => self.snapshot_mib,
            Limit::Sessions => self.sessions.map(u64::from),
            Limit::Networks => self.networks.map(u64::from),
            Limit::Ledgers => self.ledgers.map(u64::from),
            Limit::Pools => self.pools.map(u64::from),
            Limit::DurableClasses => self.durable_classes.map(u64::from),
            Limit::Scripts => self.scripts.map(u64::from),
            Limit::Workloads => self.workloads.map(u64::from),
            Limit::JobGroups => self.job_groups.map(u64::from),
            Limit::Templates => self.templates.map(u64::from),
            Limit::Workspaces => self.workspaces.map(u64::from),
            Limit::Tokens => self.tokens.map(u64::from),
            Limit::Projects => self.projects.map(u64::from),
        }
    }

    pub fn validate_budgets(&self) -> Result<()> {
        if self.budgets.len() > MAX_BUDGETS {
            return Err(Error::invalid(format!(
                "a profile or a restriction has at most {MAX_BUDGETS} budgets"
            )));
        }
        Ok(())
    }

    pub fn set(&mut self, limit: Limit, value: Option<u64>) -> Result<()> {
        let narrow = |value: Option<u64>| {
            value
                .map(u32::try_from)
                .transpose()
                .map_err(|_| Error::invalid("quota limit is too large"))
        };
        if let (Some(value), Some(cap)) = (value, limit.cluster_cap())
            && value > cap
        {
            return Err(Error::invalid(format!(
                "the cluster holds at most {cap} {}",
                limit.unit()
            )));
        }

        match limit {
            Limit::Vcpus => self.vcpus = narrow(value)?,
            Limit::MemoryMib => self.memory_mib = value,
            Limit::Gpus => self.gpus = narrow(value)?,
            Limit::Instances => self.instances = narrow(value)?,
            Limit::DiskMib => self.disk_mib = value,
            Limit::SnapshotMib => self.snapshot_mib = value,
            Limit::Sessions => self.sessions = narrow(value)?,
            Limit::Networks => self.networks = narrow(value)?,
            Limit::Ledgers => self.ledgers = narrow(value)?,
            Limit::Pools => self.pools = narrow(value)?,
            Limit::DurableClasses => self.durable_classes = narrow(value)?,
            Limit::Scripts => self.scripts = narrow(value)?,
            Limit::Workloads => self.workloads = narrow(value)?,
            Limit::JobGroups => self.job_groups = narrow(value)?,
            Limit::Templates => self.templates = narrow(value)?,
            Limit::Workspaces => self.workspaces = narrow(value)?,
            Limit::Tokens => self.tokens = narrow(value)?,
            Limit::Projects => self.projects = narrow(value)?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub vcpus: u64,

    pub memory_mib: u64,

    pub gpus: u64,

    pub instances: u64,

    pub disk_mib: u64,

    pub snapshot_mib: u64,

    pub sessions: u64,

    pub networks: u64,

    pub ledgers: u64,

    pub pools: u64,

    pub durable_classes: u64,

    pub scripts: u64,

    pub workloads: u64,

    pub job_groups: u64,

    pub templates: u64,

    pub workspaces: u64,

    pub tokens: u64,

    pub projects: u64,
}

impl Usage {
    fn slot(&mut self, limit: Limit) -> &mut u64 {
        match limit {
            Limit::Vcpus => &mut self.vcpus,
            Limit::MemoryMib => &mut self.memory_mib,
            Limit::Gpus => &mut self.gpus,
            Limit::Instances => &mut self.instances,
            Limit::DiskMib => &mut self.disk_mib,
            Limit::SnapshotMib => &mut self.snapshot_mib,
            Limit::Sessions => &mut self.sessions,
            Limit::Networks => &mut self.networks,
            Limit::Ledgers => &mut self.ledgers,
            Limit::Pools => &mut self.pools,
            Limit::DurableClasses => &mut self.durable_classes,
            Limit::Scripts => &mut self.scripts,
            Limit::Workloads => &mut self.workloads,
            Limit::JobGroups => &mut self.job_groups,
            Limit::Templates => &mut self.templates,
            Limit::Workspaces => &mut self.workspaces,
            Limit::Tokens => &mut self.tokens,
            Limit::Projects => &mut self.projects,
        }
    }

    pub fn set(&mut self, limit: Limit, value: u64) {
        *self.slot(limit) = value;
    }

    pub fn get(&self, limit: Limit) -> u64 {
        match limit {
            Limit::Vcpus => self.vcpus,
            Limit::MemoryMib => self.memory_mib,
            Limit::Gpus => self.gpus,
            Limit::Instances => self.instances,
            Limit::DiskMib => self.disk_mib,
            Limit::SnapshotMib => self.snapshot_mib,
            Limit::Sessions => self.sessions,
            Limit::Networks => self.networks,
            Limit::Ledgers => self.ledgers,
            Limit::Pools => self.pools,
            Limit::DurableClasses => self.durable_classes,
            Limit::Scripts => self.scripts,
            Limit::Workloads => self.workloads,
            Limit::JobGroups => self.job_groups,
            Limit::Templates => self.templates,
            Limit::Workspaces => self.workspaces,
            Limit::Tokens => self.tokens,
            Limit::Projects => self.projects,
        }
    }

    pub fn add(&mut self, other: &Self) {
        for limit in Limit::ALL {
            let slot = self.slot(limit);
            *slot = slot.saturating_add(other.get(limit));
        }
    }

    // The first limit that `level` of `terms` sets and that `needed` more
    // would pass, where `self` is what the level's subtree holds.
    pub fn exceeds(&self, needed: &Self, terms: &Terms, level: usize) -> Option<Shortfall> {
        Limit::ALL.into_iter().find_map(|limit| {
            let maximum = terms.level_limit(level, limit)?.value;
            let wanted = needed.get(limit);
            let used = self.get(limit);
            (wanted > 0 && used.saturating_add(wanted) > maximum).then_some(Shortfall {
                limit,
                level,
                used,
                needed: wanted,
                maximum,
            })
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shortfall {
    pub limit: Limit,

    // The level of the project's terms whose subtree is full.
    pub level: usize,

    pub used: u64,

    pub needed: u64,

    pub maximum: u64,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum EgressMode {
        None = "none",
        Policies = "policies",
        Public = "public",
    }
}

impl EgressMode {
    pub fn allows(self, egress: &EgressPolicy) -> bool {
        match egress {
            EgressPolicy::None => true,
            EgressPolicy::Restricted(_) | EgressPolicy::Brokered(_) => self != Self::None,
            EgressPolicy::Public => self == Self::Public,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeChoice {
    pub runtime: Runtime,

    pub isolation: Isolation,
}

// `RUNTIME` or `RUNTIME/ISOLATION`, such as `docker/gvisor`.
impl FromStr for RuntimeChoice {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (runtime, isolation) = value.split_once('/').unwrap_or((value, "standard"));
        Ok(Self {
            runtime: runtime.parse()?,
            isolation: isolation.parse()?,
        })
    }
}

impl fmt::Display for RuntimeChoice {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.runtime, self.isolation)
    }
}

impl FromStr for EgressMode {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("project egress is none, policies, or public"))
    }
}

// A quota size: a bare number of MiB, or a number with MiB, GiB, or TiB.
pub fn parse_mib(value: &str) -> Result<u64> {
    let invalid = || Error::invalid("a size is an integer with MiB, GiB, or TiB, such as 32GiB");
    let (number, multiplier) = [("MiB", 1), ("GiB", 1024), ("TiB", 1024 * 1024)]
        .into_iter()
        .find_map(|(unit, multiplier)| value.strip_suffix(unit).map(|number| (number, multiplier)))
        .unwrap_or((value, 1));
    number
        .parse::<u64>()
        .ok()
        .and_then(|number| number.checked_mul(multiplier))
        .ok_or_else(invalid)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortRange {
    pub first: u16,

    pub last: u16,
}

impl PortRange {
    pub fn range(self) -> RangeInclusive<u16> {
        self.first..=self.last
    }
}

impl FromStr for PortRange {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || Error::invalid("a host port range is FIRST-LAST, such as 20000-20999");
        let (first, last) = value.split_once('-').unwrap_or((value, value));
        let range = Self {
            first: first.parse().map_err(|_| invalid())?,
            last: last.parse().map_err(|_| invalid())?,
        };
        if range.first == 0 || range.first > range.last {
            return Err(invalid());
        }
        Ok(range)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub runtimes: BTreeSet<RuntimeChoice>,

    pub gpus: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_ports: Option<PortRange>,

    pub public_bind: bool,

    pub egress: EgressMode,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub placement: Labels,

    // Where the project's issuers may connect: `any`, `public` for any
    // address outside the blocked ranges, or an exact `HOST:PORT`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub issuer_destinations: BTreeSet<String>,
}

pub const ANY_DESTINATION: &str = "any";

pub const PUBLIC_DESTINATION: &str = "public";

const MAX_ISSUER_DESTINATIONS: usize = 16;

pub fn validate_issuer_destinations(destinations: &BTreeSet<String>) -> Result<()> {
    let valid = |entry: &str| {
        entry == ANY_DESTINATION
            || entry == PUBLIC_DESTINATION
            || entry.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty()
                    && host.len() <= 253
                    && !host.contains(|c: char| c.is_whitespace() || c.is_control() || c == '/')
                    && port.parse::<u16>().is_ok_and(|port| port > 0)
            })
    };
    if destinations.len() > MAX_ISSUER_DESTINATIONS
        || !destinations.iter().all(|entry| valid(entry))
    {
        return Err(Error::invalid(
            "issuer destinations are at most 16 of any, public, or HOST:PORT",
        ));
    }
    Ok(())
}

// Whether `destinations` allows an issuer `entry` too.
fn covers(destinations: &BTreeSet<String>, entry: &str) -> bool {
    destinations.contains(ANY_DESTINATION) || destinations.contains(entry)
}

impl Default for Policy {
    // New projects start closed on what tenants share: runc, host ports, and GPUs.
    fn default() -> Self {
        Self {
            runtimes: BTreeSet::from([
                RuntimeChoice {
                    runtime: Runtime::Firecracker,
                    isolation: Isolation::Standard,
                },
                RuntimeChoice {
                    runtime: Runtime::Docker,
                    isolation: Isolation::Gvisor,
                },
            ]),
            gpus: false,
            host_ports: None,
            public_bind: false,
            egress: EgressMode::Public,
            placement: Labels::default(),
            issuer_destinations: BTreeSet::new(),
        }
    }
}

impl Policy {
    // What both allow: a child level can only narrow its parent's policy.
    // Placement labels accumulate, and the parent's value wins a conflict.
    pub fn narrow(&self, child: &Self) -> Self {
        let host_ports = match (self.host_ports, child.host_ports) {
            (Some(parent), Some(child)) => {
                let first = parent.first.max(child.first);
                let last = parent.last.min(child.last);
                (first <= last).then_some(PortRange { first, last })
            }
            _ => None,
        };
        Self {
            runtimes: self
                .runtimes
                .intersection(&child.runtimes)
                .copied()
                .collect(),
            gpus: self.gpus && child.gpus,
            host_ports,
            public_bind: self.public_bind && child.public_bind,
            egress: self.egress.min(child.egress),
            placement: self.placement.under(&child.placement),
            issuer_destinations: child
                .issuer_destinations
                .iter()
                .filter(|entry| covers(&self.issuer_destinations, entry))
                .chain(
                    self.issuer_destinations
                        .iter()
                        .filter(|entry| covers(&child.issuer_destinations, entry)),
                )
                .cloned()
                .collect(),
        }
    }

    // Whether an issuer may connect to `host`:`port`, which resolved to
    // `public` when the address is outside the blocked ranges.
    pub fn allows_issuer(&self, host: &str, port: u16, public: bool) -> bool {
        let destinations = &self.issuer_destinations;
        destinations.contains(ANY_DESTINATION)
            || (public && destinations.contains(PUBLIC_DESTINATION))
            || destinations.contains(&format!("{host}:{port}"))
    }

    pub(crate) fn unrestricted() -> Self {
        Self {
            runtimes: [Runtime::Firecracker, Runtime::Docker]
                .into_iter()
                .flat_map(|runtime| {
                    [Isolation::Standard, Isolation::Gvisor]
                        .into_iter()
                        .map(move |isolation| RuntimeChoice { runtime, isolation })
                })
                .collect(),
            gpus: true,
            host_ports: Some(PortRange {
                first: 1,
                last: u16::MAX,
            }),
            public_bind: true,
            egress: EgressMode::Public,
            placement: Labels::default(),
            issuer_destinations: BTreeSet::from([ANY_DESTINATION.to_owned()]),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    // The new project's path from the caller's own project, such as
    // `x/acme`; its last name is the new project's, and the rest names the
    // parent.
    pub path: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,

    // A profile of the parent; at the top, `default` when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,

    #[serde(default)]
    pub labels: Labels,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateRequest {
    // `Some(None)` leaves a project below the top without a profile of its
    // own.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub profile: Option<Option<String>>,

    // `Some(None)` clears it.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub kind: Option<Option<String>>,

    // Labels to set; `None` removes one.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, Option<String>>,
}

// A field that is present, even as `null`, is a change; serde would otherwise
// read `null` as an absent field and drop the clear.
pub(crate) fn present<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

impl UpdateRequest {
    pub fn apply(&self, project: &mut Project) -> Result<()> {
        if let Some(profile) = &self.profile {
            project.profile.clone_from(profile);
        }

        if let Some(kind) = &self.kind {
            if let Some(kind) = kind {
                PROJECT_KIND.validate(kind)?;
            }

            project.kind.clone_from(kind);
        }

        if !self.labels.is_empty() {
            let mut labels: BTreeMap<String, String> = project.labels.clone().into();
            for (key, value) in &self.labels {
                match value {
                    Some(value) => labels.insert(key.clone(), value.clone()),
                    None => labels.remove(key),
                };
            }

            project.labels = Labels::try_from(labels)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub project: Project,

    pub terms: Terms,

    pub usage: Usage,
}

// What keeps a project from being removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Remaining {
    pub kind: String,

    pub names: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        profile::{Level, Profile},
        testing::Result,
    };

    #[test]
    fn test_project_names_are_dns_labels() {
        assert!(PROJECT_NAME.validate("team-a").is_ok());
        assert!(PROJECT_NAME.validate("Team").is_err());
        assert!(PROJECT_NAME.validate("a_b").is_err());
        assert!(PROJECT_NAME.validate("-a").is_err());
    }

    fn project(name: &str) -> Project {
        Project {
            id: ProjectId::new(),
            name: name.to_owned(),
            path: name.to_owned(),
            parent: None,
            kind: None,
            profile: Some(profile::DEFAULT.to_owned()),
            restriction: Restriction::default(),
            labels: Labels::default(),
            suspension: None,
            removal: None,
            created_at: UnixMillis::from_ms(1),
        }
    }

    fn level(project: ProjectId, path: &str, profile: Profile) -> Level {
        Level {
            project,
            path: Some(path.to_owned()),
            profile: Some(profile),
            restriction: Restriction::default(),
        }
    }

    fn terms(name: &str, quota: Quota) -> Terms {
        let profile = Profile {
            quota,
            ..Profile::named("plan")
        };
        Terms {
            project: name.to_owned(),
            levels: vec![level(ProjectId::new(), name, profile)],
        }
    }

    #[test]
    fn test_paths_have_at_most_the_maximum_depth_of_valid_names() {
        assert_eq!(path_names("x/acme").ok(), Some(vec!["x", "acme"]));
        assert!(path_names("x//acme").is_err());
        assert!(path_names("x/Acme").is_err());
        assert!(path_names("a/b/c/d/e/f").is_err());
    }

    #[test]
    fn test_a_shortfall_names_the_first_exceeded_limit() -> Result {
        let terms = terms(
            "ci",
            Quota {
                vcpus: Some(16),
                ..Quota::default()
            },
        );
        let used = Usage {
            vcpus: 14,
            memory_mib: 100_000,
            ..Usage::default()
        };
        let needed = Usage {
            vcpus: 4,
            memory_mib: 512,
            ..Usage::default()
        };
        let shortfall = used.exceeds(&needed, &terms, 0).ok_or("within the quota")?;
        assert_eq!(shortfall.limit, Limit::Vcpus);
        assert_eq!(
            terms.describe(&shortfall),
            "project ci uses 14 of 16 vCPUs; this needs 4; the provider can raise it with `capsid profile set plan --vcpus` or give the project another profile"
        );
        assert!(used.exceeds(&Usage::default(), &terms, 0).is_none());
        Ok(())
    }

    #[test]
    fn test_unset_cluster_limits_default_to_a_share_except_in_default() -> Result {
        let team = terms("team", Quota::default());
        assert_eq!(team.limit(Limit::Pools), Some(4));
        assert_eq!(team.limit(Limit::Networks), Some(16));
        assert_eq!(team.limit(Limit::Sessions), Some(8));
        assert_eq!(team.limit(Limit::Vcpus), None);
        let default = Terms {
            project: DEFAULT.to_owned(),
            levels: vec![level(ProjectId::DEFAULT, DEFAULT, Profile::unrestricted())],
        };
        assert_eq!(default.limit(Limit::Pools), None);
        assert_eq!(default.limit(Limit::Sessions), None);

        let mut quota = Quota::default();
        quota.set(Limit::Pools, Some(32))?;
        assert_eq!(terms("team", quota.clone()).limit(Limit::Pools), Some(32));
        assert!(quota.set(Limit::Pools, Some(33)).is_err());
        quota.set(Limit::Pools, None)?;
        assert_eq!(terms("team", quota).limit(Limit::Pools), Some(4));

        let used = Usage {
            pools: 4,
            ..Usage::default()
        };
        let needed = Usage {
            pools: 1,
            ..Usage::default()
        };
        let shortfall = used
            .exceeds(&needed, &team, 0)
            .ok_or("within the default share")?;
        assert_eq!((shortfall.limit, shortfall.maximum), (Limit::Pools, 4));
        Ok(())
    }

    #[test]
    fn test_a_project_other_than_default_holds_a_share_of_a_queue() {
        let team = ProjectId::new();
        assert_eq!(queue_share(128), 32);
        assert_eq!(queue_share(2), 1);
        assert!(queue_refusal("queue", 128, team, 31, 31).is_none());
        let share = queue_refusal("queue", 128, team, 32, 32);
        assert_eq!(
            share.as_deref(),
            Some("the project holds 32 entries of the queue, its share")
        );
        assert!(queue_refusal("queue", 128, ProjectId::DEFAULT, 32, 32).is_none());
        let full = queue_refusal("queue", 128, ProjectId::DEFAULT, 128, 128);
        assert_eq!(full.as_deref(), Some("the queue is full"));
    }

    #[test]
    fn test_egress_modes_and_port_ranges() {
        assert!(!EgressMode::Policies.allows(&EgressPolicy::Public));
        assert!(EgressMode::None.allows(&EgressPolicy::None));
        assert_eq!(
            "20000-20999".parse::<PortRange>().ok(),
            Some(PortRange {
                first: 20000,
                last: 20999
            })
        );
        assert!("9-8".parse::<PortRange>().is_err());
    }

    #[test]
    fn test_label_updates_set_and_remove_keys() -> Result {
        let mut team = project("team");
        let update = UpdateRequest {
            labels: BTreeMap::from([
                ("customer".into(), Some("acme".into())),
                ("plan".into(), Some("free".into())),
            ]),
            ..UpdateRequest::default()
        };
        update.apply(&mut team)?;
        let update = UpdateRequest {
            labels: BTreeMap::from([("plan".into(), None)]),
            ..UpdateRequest::default()
        };
        update.apply(&mut team)?;
        assert_eq!(team.labels, "customer=acme".parse()?);
        assert!(team.labels.contains(&"customer=acme".parse()?));
        assert!(!team.labels.contains(&"customer=other".parse()?));
        Ok(())
    }

    #[test]
    fn test_budgets_parse_and_periods_start_at_utc_boundaries() -> Result {
        let budget: Budget = "vcpu_seconds=3600/day:stop".parse()?;
        assert_eq!(budget.meter, Meter::VcpuSeconds);
        assert_eq!(budget.amount, 3600);
        assert_eq!(budget.overrun, Overrun::Stop);
        assert_eq!(budget.to_string(), "vcpu_seconds=3600/day:stop");
        assert_eq!(
            "memory_mib_seconds=10/month".parse::<Budget>()?.overrun,
            Overrun::Refuse
        );
        assert!("vcpu_seconds=many/day".parse::<Budget>().is_err());
        assert!("vcpu_seconds=1/week".parse::<Budget>().is_err());
        // 2026-03-15T13:20:00Z
        let now = UnixMillis::from_ms(1_773_580_800_000);
        assert_eq!(Period::Day.start(now).timestamp(), "2026-03-15T00:00:00Z");
        assert_eq!(Period::Month.start(now).timestamp(), "2026-03-01T00:00:00Z");
        Ok(())
    }
}
