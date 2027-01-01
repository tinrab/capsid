use std::{collections::BTreeMap, fmt, str::FromStr};

use capsid_core::{
    is_default, len_u64, named_enum,
    units::{DAY_MS, GIB, MIB, TIB},
};
use capsid_protocol::workspace;
use jiff::{civil::Time, tz::Offset};
use serde::{Deserialize, Serialize};

use super::MAX_PROJECTS;
use crate::{
    ProjectId, access, bucket, dataset, durable, edge,
    error::{Error, Result},
    function,
    gpu::Kind,
    job::group,
    ledger, logs, pool, private_network,
    profile::Terms,
    script,
    secrets::MAX_SECRETS,
    time::UnixMillis,
    usage::{Item, Meter},
    workload,
};

// The limits a profile or a restriction sets; `Project::terms` says what an
// unset one means.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Quota {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    limits: BTreeMap<Limit, u64>,

    // The most GPUs of one kind.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub gpu_kinds: BTreeMap<Kind, u32>,

    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub budgets: Vec<Budget>,

    // API requests a minute each daemon serves the project, and each of its
    // tokens; every daemon counts its own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_requests_per_minute: Option<u32>,
}

const MAX_BUDGETS: usize = 16;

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Measure {
    Cost,

    Item(Item),
}

capsid_core::text_serde!(Measure);

const COST: &str = "cost";

impl Measure {
    // Whether work that needs this much adds to what the budget counts. The
    // kind of a GPU is known only once a worker is chosen.
    pub fn drawn_by(&self, needed: &Usage) -> bool {
        let needs = |limit| needed.get(limit) > 0;
        let compute = needs(Limit::Vcpus) || needs(Limit::MemoryMib);
        match self {
            Self::Cost => {
                compute
                    || needs(Limit::Gpus)
                    || needs(Limit::DiskMib)
                    || needs(Limit::SnapshotMib)
                    || needs(Limit::ImageMib)
                    || needs(Limit::DatasetMib)
                    || needs(Limit::DurableMib)
                    || needs(Limit::LedgerMib)
                    || needs(Limit::BucketMib)
            }
            Self::Item(Item { gpu: Some(_), .. }) => false,
            Self::Item(Item { meter, gpu: None }) => match meter {
                Meter::VcpuSeconds => needs(Limit::Vcpus),
                Meter::MemoryMibSeconds => needs(Limit::MemoryMib),
                Meter::GpuSeconds => needs(Limit::Gpus),
                Meter::InstanceSeconds => compute,
                Meter::DiskMibSeconds => needs(Limit::DiskMib),
                Meter::SnapshotMibSeconds => needs(Limit::SnapshotMib),
                Meter::ImageMibSeconds => needs(Limit::ImageMib),
                Meter::DatasetMibSeconds => needs(Limit::DatasetMib),
                Meter::DurableMibSeconds => needs(Limit::DurableMib),
                Meter::LedgerMibSeconds => needs(Limit::LedgerMib),
                Meter::BucketMibSeconds => needs(Limit::BucketMib),
                Meter::ScriptInvocations
                | Meter::ScriptCpuMs
                | Meter::FunctionCalls
                | Meter::RouteRequests
                | Meter::RouteMib
                | Meter::DurableRequests
                | Meter::LedgerAppendMib
                | Meter::LedgerAppends
                | Meter::BucketWrites => false,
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
#[cfg_attr(feature = "schema", schemars(rename = "QuotaBudget"))]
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
            amount: amount
                .parse()
                .map_err(|error| invalid().with_source(error))?,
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
        LedgerShards = "ledger_shards",
        Buckets = "buckets",
        // What buckets hold together, equal objects of one project once.
        BucketMib = "bucket_mib",
        Secrets = "secrets",
        // What the images of names and steps hold together, equal layers of one
        // project once.
        ImageMib = "image_mib",
        Datasets = "datasets",
        // What datasets hold together, equal files of one project once.
        DatasetMib = "dataset_mib",
        // What the logs of ended instances hold together; the oldest go first.
        LogMib = "log_mib",
        Pools = "pools",
        Functions = "functions",
        DurableClasses = "durable_classes",
        // What the durables of its classes store together, as their shards'
        // workers report it.
        DurableMib = "durable_mib",
        // What its ledgers store, snapshots included, as their sequencers'
        // workers report it.
        LedgerMib = "ledger_mib",
        Scripts = "scripts",
        Workloads = "workloads",
        JobGroups = "job_groups",
        Workspaces = "workspaces",
        Tokens = "tokens",
        // Projects below, counted through every level.
        Projects = "projects",
    }
}

// A project other than `default` that leaves a cluster-wide limit unset gets
// this fraction of it.
const DEFAULT_SHARE: u64 = 8;

// The commands, terminals, and connections that one daemon carries at once.
pub const MAX_SESSIONS: usize = 4096;

// The copies of files that one daemon carries at once.
pub const MAX_COPIES: usize = 64;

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
            | Self::ImageMib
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
            Self::LedgerShards => "ledger shards",
            Self::Buckets => "buckets",
            Self::Secrets => "secrets",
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
            Self::LedgerShards => "ledger-shards",
            Self::Buckets => "buckets",
            Self::BucketMib => "bucket-size",
            Self::Secrets => "secrets",
            Self::ImageMib => "image-size",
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
            Self::LedgerShards => Some(ledger::MAX_CLUSTER_SHARDS),
            Self::Buckets => Some(bucket::MAX_BUCKETS),
            Self::Secrets => Some(MAX_SECRETS),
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
            | Self::ImageMib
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
            Self::Sessions => Some(len_u64(MAX_SESSIONS).div_ceil(DEFAULT_SHARE)),
            limit => limit.cluster_cap().map(|cap| cap.div_ceil(DEFAULT_SHARE)),
        }
    }
}

impl Quota {
    pub fn get(&self, limit: Limit) -> Option<u64> {
        self.limits.get(&limit).copied()
    }

    pub fn set(&mut self, limit: Limit, value: Option<u64>) -> Result<()> {
        let Some(value) = value else {
            self.limits.remove(&limit);
            return Ok(());
        };
        if let Some(cap) = limit.cluster_cap()
            && value > cap
        {
            return Err(Error::invalid(format!(
                "the cluster holds at most {cap} {}",
                limit.unit()
            )));
        }

        self.limits.insert(limit, value);
        Ok(())
    }

    pub(crate) fn validate_budgets(&self) -> Result<()> {
        if self.budgets.len() > MAX_BUDGETS {
            return Err(Error::invalid(format!(
                "a profile or a restriction has at most {MAX_BUDGETS} budgets"
            )));
        }
        Ok(())
    }
}

// How much of every limit a project holds, or a change needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct Usage(BTreeMap<Limit, u64>);

impl Default for Usage {
    fn default() -> Self {
        Self(Limit::ALL.iter().map(|&limit| (limit, 0)).collect())
    }
}

impl<const N: usize> From<[(Limit, u64); N]> for Usage {
    fn from(amounts: [(Limit, u64); N]) -> Self {
        let mut usage = Self::default();
        usage.0.extend(amounts);
        usage
    }
}

impl Usage {
    pub fn get(&self, limit: Limit) -> u64 {
        self.0.get(&limit).copied().unwrap_or_default()
    }

    pub fn set(&mut self, limit: Limit, amount: u64) {
        self.0.insert(limit, amount);
    }

    pub fn raise(&mut self, limit: Limit, amount: u64) {
        self.set(limit, self.get(limit).saturating_add(amount));
    }

    pub fn add(&mut self, other: &Self) {
        for (&limit, &amount) in &other.0 {
            self.raise(limit, amount);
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
#[serde(deny_unknown_fields)]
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
    let (number, multiplier) = [("MiB", 1), ("GiB", GIB / MIB), ("TiB", TIB / MIB)]
        .into_iter()
        .find_map(|(unit, multiplier)| value.strip_suffix(unit).map(|number| (number, multiplier)))
        .unwrap_or((value, 1));
    number
        .parse::<u64>()
        .map_err(|error| invalid().with_source(error))?
        .checked_mul(multiplier)
        .ok_or_else(invalid)
}
