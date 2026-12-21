use std::{collections::BTreeMap, fmt, str::FromStr};

use capsid_core::{is_default, len_u64, named_enum, units::DAY_MS};
use capsid_protocol::{session, workspace};
use jiff::{civil::Time, tz::Offset};
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId, access, bucket, dataset, durable, edge,
    error::{Error, Result},
    function,
    gpu::Kind,
    job::group,
    ledger, logs, pool, private_network,
    profile::Terms,
    script,
    time::UnixMillis,
    usage::{Item, Meter},
    workload,
};

use super::MAX_PROJECTS;

// The limits a profile or a restriction sets; `Project::terms` says what an
// unset one means.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Quota {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vcpus: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,

    // The most GPUs of one kind.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub gpu_kinds: BTreeMap<Kind, u32>,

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
    pub routes: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_keys: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledgers: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub buckets: Option<u32>,

    // What buckets hold together, equal objects of one project once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub datasets: Option<u32>,

    // What datasets hold together, equal files of one project once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset_mib: Option<u64>,

    // What the logs of ended instances hold together; the oldest go first.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub pools: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub functions: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub durable_classes: Option<u32>,

    // What the durables of its classes store together, as their shards'
    // workers report it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub durable_mib: Option<u64>,

    // What its ledgers store, snapshots included, as their sequencers'
    // workers report it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger_mib: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub scripts: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub workloads: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_groups: Option<u32>,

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
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Period {
        Day = "day",
        Month = "month",
    }
}

impl Period {
    // When the period after the one that holds `now` begins, in UTC.
    pub fn end(self, now: UnixMillis) -> UnixMillis {
        // Longer than any period and shorter than any two.
        let into_next = match self {
            Self::Day => DAY_MS,
            Self::Month => 31 * DAY_MS,
        };
        self.start(self.start(now).after(into_next))
    }

    // When the period that holds `now` began, in UTC.
    pub fn start(self, now: UnixMillis) -> UnixMillis {
        let started = now
            .to_jiff()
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
            .and_then(UnixMillis::from_jiff);
        started.unwrap_or_default()
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Overrun {
        // New work is refused; what runs keeps running.
        #[default]
        Refuse = "refuse",
        // The project is suspended too.
        Stop = "stop",
    }
}

// What a budget counts: one item, or what everything costs at the prices that
// apply to the project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub enum Measure {
    Cost,

    Item(Item),
}

const COST: &str = "cost";

impl Measure {
    // Whether work that needs this much adds to what the budget counts. The
    // kind of a GPU is known only once a worker is chosen.
    pub fn drawn_by(&self, needed: &Usage) -> bool {
        let compute = needed.vcpus > 0 || needed.memory_mib > 0;
        match self {
            Self::Cost => {
                compute
                    || needed.gpus > 0
                    || needed.disk_mib > 0
                    || needed.snapshot_mib > 0
                    || needed.dataset_mib > 0
                    || needed.durable_mib > 0
                    || needed.ledger_mib > 0
                    || needed.bucket_mib > 0
            }
            Self::Item(Item { gpu: Some(_), .. }) => false,
            Self::Item(Item { meter, gpu: None }) => match meter {
                Meter::VcpuSeconds => needed.vcpus > 0,
                Meter::MemoryMibSeconds => needed.memory_mib > 0,
                Meter::GpuSeconds => needed.gpus > 0,
                Meter::InstanceSeconds => compute,
                Meter::DiskMibSeconds => needed.disk_mib > 0,
                Meter::SnapshotMibSeconds => needed.snapshot_mib > 0,
                Meter::DatasetMibSeconds => needed.dataset_mib > 0,
                Meter::ScriptInvocations
                | Meter::ScriptCpuMs
                | Meter::FunctionCalls
                | Meter::RouteRequests
                | Meter::RouteMib
                | Meter::DurableRequests
                | Meter::LedgerAppendMib
                | Meter::LedgerAppends
                | Meter::BucketWrites => false,
                Meter::DurableMibSeconds => needed.durable_mib > 0,
                Meter::LedgerMibSeconds => needed.ledger_mib > 0,
                Meter::BucketMibSeconds => needed.bucket_mib > 0,
            },
        }
    }

    pub fn drawn_by_scripts(&self) -> bool {
        match self {
            Self::Cost => true,
            Self::Item(item) => item.meter.is_script(),
        }
    }

    // Requests to durables; those of script durables are also script
    // invocations.
    pub fn drawn_by_durables(&self, scripts: bool) -> bool {
        match self {
            Self::Cost => true,
            Self::Item(item) => item.meter.is_durable() || scripts && item.meter.is_script(),
        }
    }

    pub fn drawn_by_calls(&self) -> bool {
        match self {
            Self::Cost => true,
            Self::Item(item) => item.meter == Meter::FunctionCalls,
        }
    }

    // Appends and what ledgers store have a price only if the operator sets
    // one.
    pub fn drawn_by_ledgers(&self, priced: bool) -> bool {
        match self {
            Self::Cost => priced,
            Self::Item(item) => matches!(
                item.meter,
                Meter::LedgerMibSeconds | Meter::LedgerAppendMib | Meter::LedgerAppends
            ),
        }
    }

    // Requests have a price only if the operator sets one.
    pub fn drawn_by_routes(&self, priced: bool) -> bool {
        match self {
            Self::Cost => priced,
            Self::Item(item) => matches!(item.meter, Meter::RouteRequests | Meter::RouteMib),
        }
    }
}

impl FromStr for Measure {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == COST {
            return Ok(Self::Cost);
        }
        value.parse().map(Self::Item)
    }
}

impl TryFrom<String> for Measure {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Measure> for String {
    fn from(value: Measure) -> Self {
        value.to_string()
    }
}

impl fmt::Display for Measure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cost => formatter.write_str(COST),
            Self::Item(item) => item.fmt(formatter),
        }
    }
}

// How much a project may use in each period, written
// `MEASURE=AMOUNT/PERIOD[:stop]`, such as `vcpu_seconds=36000/day:stop` or
// `cost=500/month`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub measure: Measure,

    pub amount: u64,

    pub period: Period,

    #[serde(default, skip_serializing_if = "is_default")]
    pub overrun: Overrun,
}

impl Budget {
    pub fn describe(&self, project: &str) -> String {
        format!(
            "project {project} used its budget of {} {} this {}",
            self.amount, self.measure, self.period
        )
    }
}

impl FromStr for Budget {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid(
                "a budget is MEASURE=AMOUNT/PERIOD[:stop], such as vcpu_seconds=3600/day or cost=500/month",
            )
        };
        let (measure, rest) = value.split_once('=').ok_or_else(invalid)?;
        let (amount, rest) = rest.split_once('/').ok_or_else(invalid)?;
        let (period, overrun) = match rest.split_once(':') {
            Some((period, overrun)) => (period, Some(overrun)),
            None => (rest, None),
        };
        Ok(Self {
            measure: measure.parse()?,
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
        write!(
            formatter,
            "{}={}/{}",
            self.measure, self.amount, self.period
        )?;
        if self.overrun == Overrun::Stop {
            formatter.write_str(":stop")?;
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Limit {
        Vcpus = "vcpus",
        MemoryMib = "memory_mib",
        Gpus = "gpus",
        Instances = "instances",
        DiskMib = "disk_mib",
        SnapshotMib = "snapshot_mib",
        Sessions = "sessions",
        Networks = "networks",
        Routes = "routes",
        ApiKeys = "api_keys",
        Ledgers = "ledgers",
        Buckets = "buckets",
        BucketMib = "bucket_mib",
        Datasets = "datasets",
        DatasetMib = "dataset_mib",
        LogMib = "log_mib",
        Pools = "pools",
        Functions = "functions",
        DurableClasses = "durable_classes",
        DurableMib = "durable_mib",
        LedgerMib = "ledger_mib",
        Scripts = "scripts",
        Workloads = "workloads",
        JobGroups = "job_groups",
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
    pub fn unit(self) -> &'static str {
        match self {
            Self::Vcpus => "vCPUs",
            Self::MemoryMib
            | Self::DiskMib
            | Self::SnapshotMib
            | Self::DatasetMib
            | Self::LogMib
            | Self::DurableMib
            | Self::LedgerMib
            | Self::BucketMib => "MiB",
            Self::Gpus => "GPUs",
            Self::Instances => "instances",
            Self::Sessions => "sessions",
            Self::Networks => "private networks",
            Self::Routes => "routes",
            Self::ApiKeys => "API keys",
            Self::Ledgers => "ledgers",
            Self::Buckets => "buckets",
            Self::Datasets => "datasets",
            Self::Pools => "pools",
            Self::Functions => "functions",
            Self::DurableClasses => "durable classes",
            Self::Scripts => "scripts",
            Self::Workloads => "workloads",
            Self::JobGroups => "job groups",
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
            Self::Routes => "routes",
            Self::ApiKeys => "api-keys",
            Self::Ledgers => "ledgers",
            Self::Buckets => "buckets",
            Self::BucketMib => "bucket-size",
            Self::Datasets => "datasets",
            Self::DatasetMib => "dataset-size",
            Self::LogMib => "logs",
            Self::Pools => "pools",
            Self::Functions => "functions",
            Self::DurableClasses => "durable-classes",
            Self::DurableMib => "durable-size",
            Self::LedgerMib => "ledger-size",
            Self::Scripts => "scripts",
            Self::Workloads => "workloads",
            Self::JobGroups => "job-groups",
            Self::Workspaces => "workspaces",
            Self::Tokens => "tokens",
            Self::Projects => "projects",
        }
    }

    // The most the cluster holds of a kind of record, across every project.
    pub fn cluster_cap(self) -> Option<u64> {
        match self {
            Self::Networks => Some(private_network::MAX_NETWORKS),
            Self::Routes => Some(edge::MAX_ROUTES),
            Self::ApiKeys => Some(edge::MAX_API_KEYS),
            Self::Ledgers => Some(ledger::MAX_LEDGERS),
            Self::Buckets => Some(bucket::MAX_BUCKETS),
            Self::Datasets => Some(dataset::MAX_DATASETS),
            Self::LogMib => Some(logs::MAX_KEPT_MIB),
            Self::Pools => Some(pool::MAX_POOLS),
            Self::Functions => Some(function::MAX_FUNCTIONS),
            Self::DurableClasses => Some(durable::MAX_CLASSES),
            Self::Scripts => Some(script::MAX_SCRIPTS),
            Self::Workloads => Some(workload::MAX_WORKLOADS),
            Self::JobGroups => Some(group::MAX_GROUPS),
            Self::Workspaces => Some(len_u64(workspace::MAX_WORKSPACES)),
            Self::Tokens => Some(access::MAX_TOKENS),
            Self::Projects => Some(MAX_PROJECTS),
            Self::Vcpus
            | Self::MemoryMib
            | Self::Gpus
            | Self::Instances
            | Self::DiskMib
            | Self::SnapshotMib
            | Self::DatasetMib
            | Self::DurableMib
            | Self::LedgerMib
            | Self::BucketMib
            | Self::Sessions => None,
        }
    }

    // What applies when a project other than `default` leaves this limit
    // unset. Sessions are counted per daemon.
    pub fn default_share(self) -> Option<u64> {
        match self {
            Self::Sessions => Some(len_u64(session::MAX_ACTIVE) / 2),
            limit => limit.cluster_cap().map(|cap| cap.div_ceil(DEFAULT_SHARE)),
        }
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
            Limit::Routes => self.routes.map(u64::from),
            Limit::ApiKeys => self.api_keys.map(u64::from),
            Limit::Ledgers => self.ledgers.map(u64::from),
            Limit::Buckets => self.buckets.map(u64::from),
            Limit::BucketMib => self.bucket_mib,
            Limit::Datasets => self.datasets.map(u64::from),
            Limit::DatasetMib => self.dataset_mib,
            Limit::LogMib => self.log_mib,
            Limit::Pools => self.pools.map(u64::from),
            Limit::Functions => self.functions.map(u64::from),
            Limit::DurableClasses => self.durable_classes.map(u64::from),
            Limit::DurableMib => self.durable_mib,
            Limit::LedgerMib => self.ledger_mib,
            Limit::Scripts => self.scripts.map(u64::from),
            Limit::Workloads => self.workloads.map(u64::from),
            Limit::JobGroups => self.job_groups.map(u64::from),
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
            Limit::Routes => self.routes = narrow(value)?,
            Limit::ApiKeys => self.api_keys = narrow(value)?,
            Limit::Ledgers => self.ledgers = narrow(value)?,
            Limit::Buckets => self.buckets = narrow(value)?,
            Limit::BucketMib => self.bucket_mib = value,
            Limit::Datasets => self.datasets = narrow(value)?,
            Limit::DatasetMib => self.dataset_mib = value,
            Limit::LogMib => self.log_mib = value,
            Limit::Pools => self.pools = narrow(value)?,
            Limit::Functions => self.functions = narrow(value)?,
            Limit::DurableClasses => self.durable_classes = narrow(value)?,
            Limit::DurableMib => self.durable_mib = value,
            Limit::LedgerMib => self.ledger_mib = value,
            Limit::Scripts => self.scripts = narrow(value)?,
            Limit::Workloads => self.workloads = narrow(value)?,
            Limit::JobGroups => self.job_groups = narrow(value)?,
            Limit::Workspaces => self.workspaces = narrow(value)?,
            Limit::Tokens => self.tokens = narrow(value)?,
            Limit::Projects => self.projects = narrow(value)?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

    pub routes: u64,

    pub api_keys: u64,

    pub ledgers: u64,

    pub buckets: u64,

    pub bucket_mib: u64,

    pub datasets: u64,

    pub dataset_mib: u64,

    pub log_mib: u64,

    pub pools: u64,

    pub functions: u64,

    pub durable_classes: u64,

    pub durable_mib: u64,

    pub ledger_mib: u64,

    pub scripts: u64,

    pub workloads: u64,

    pub job_groups: u64,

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
            Limit::Routes => &mut self.routes,
            Limit::ApiKeys => &mut self.api_keys,
            Limit::Ledgers => &mut self.ledgers,
            Limit::Buckets => &mut self.buckets,
            Limit::BucketMib => &mut self.bucket_mib,
            Limit::Datasets => &mut self.datasets,
            Limit::DatasetMib => &mut self.dataset_mib,
            Limit::LogMib => &mut self.log_mib,
            Limit::Pools => &mut self.pools,
            Limit::Functions => &mut self.functions,
            Limit::DurableClasses => &mut self.durable_classes,
            Limit::DurableMib => &mut self.durable_mib,
            Limit::LedgerMib => &mut self.ledger_mib,
            Limit::Scripts => &mut self.scripts,
            Limit::Workloads => &mut self.workloads,
            Limit::JobGroups => &mut self.job_groups,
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
            Limit::Routes => self.routes,
            Limit::ApiKeys => self.api_keys,
            Limit::Ledgers => self.ledgers,
            Limit::Buckets => self.buckets,
            Limit::BucketMib => self.bucket_mib,
            Limit::Datasets => self.datasets,
            Limit::DatasetMib => self.dataset_mib,
            Limit::LogMib => self.log_mib,
            Limit::Pools => self.pools,
            Limit::Functions => self.functions,
            Limit::DurableClasses => self.durable_classes,
            Limit::DurableMib => self.durable_mib,
            Limit::LedgerMib => self.ledger_mib,
            Limit::Scripts => self.scripts,
            Limit::Workloads => self.workloads,
            Limit::JobGroups => self.job_groups,
            Limit::Workspaces => self.workspaces,
            Limit::Tokens => self.tokens,
            Limit::Projects => self.projects,
        }
    }

    pub fn add(&mut self, other: &Self) {
        for &limit in Limit::ALL {
            let slot = self.slot(limit);
            *slot = slot.saturating_add(other.get(limit));
        }
    }

    // The first limit that `level` of `terms` sets and that `needed` more
    // would pass, where `self` is what the level's subtree holds.
    pub fn exceeds(&self, needed: &Self, terms: &Terms, level: usize) -> Option<Shortfall> {
        Limit::ALL.iter().copied().find_map(|limit| {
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Shortfall {
    pub limit: Limit,

    // The level of the project's terms whose subtree is full.
    pub level: usize,

    pub used: u64,

    pub needed: u64,

    pub maximum: u64,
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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;
    use crate::{
        profile::{Level, Profile, Restriction},
        project::DEFAULT,
    };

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
            functions: 4,
            ..Usage::default()
        };
        let needed = Usage {
            pools: 1,
            functions: 1,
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
    fn test_budgets_parse_and_periods_start_at_utc_boundaries() -> Result {
        let budget: Budget = "vcpu_seconds=3600/day:stop".parse()?;
        assert_eq!(budget.measure, Measure::Item(Meter::VcpuSeconds.into()));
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
