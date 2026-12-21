use std::{fmt, str::FromStr};

use capsid_core::{named_enum, units::HOUR_MS};
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId,
    cluster::Labels,
    error::{Error, Result},
    gpu::Kind,
    price::Money,
    time::UnixMillis,
};

// Buckets older than this are deleted.
pub const RETENTION_MS: u64 = 35 * 24 * HOUR_MS;

// The most hours one export returns.
pub const MAX_EXPORT_HOURS: u64 = 24;

// Amounts are kept in thousandths of a meter's unit.
pub const MILLI: u64 = 1000;

named_enum! {
    // What the controller measures, in thousandths of the unit, since a sample
    // covers each resource for a whole number of milliseconds.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Meter {
        // Allocated vCPUs while an attempt holds them on its worker, with its
        // children's budget.
        VcpuSeconds = "vcpu_seconds",
        MemoryMibSeconds = "memory_mib_seconds",
        GpuSeconds = "gpu_seconds",
        InstanceSeconds = "instance_seconds",
        // Volumes and instance writable disks, whether or not anything runs.
        DiskMibSeconds = "disk_mib_seconds",
        // Backups and checkpoints.
        SnapshotMibSeconds = "snapshot_mib_seconds",
        // Versions of datasets, equal files of one project once, however many
        // hosts have them.
        DatasetMibSeconds = "dataset_mib_seconds",
        // Invocations of a project's scripts and the CPU time they used, as
        // the script hosts report them.
        ScriptInvocations = "script_invocations",
        ScriptCpuMs = "script_cpu_ms",
        // Calls that a function accepted.
        FunctionCalls = "function_calls",
        // Requests through routes that a replica or a function took, and the
        // bodies of both directions.
        RouteRequests = "route_requests",
        RouteMib = "route_mib",
        // What durables store, from the sizes their shards' workers report.
        DurableMibSeconds = "durable_mib_seconds",
        // Requests, alarms, and socket messages that reached durables of
        // either backing.
        DurableRequests = "durable_requests",
        // What ledgers store, snapshots included, from the sizes their
        // sequencers' workers report.
        LedgerMibSeconds = "ledger_mib_seconds",
        // The bytes and the batches appended to ledgers.
        LedgerAppendMib = "ledger_append_mib",
        LedgerAppends = "ledger_appends",
        // What buckets store, equal objects of one project once, and the
        // objects written to them.
        BucketMibSeconds = "bucket_mib_seconds",
        BucketWrites = "bucket_writes",
    }
}

impl Meter {
    pub fn is_script(self) -> bool {
        matches!(self, Self::ScriptInvocations | Self::ScriptCpuMs)
    }

    pub fn is_durable(self) -> bool {
        matches!(self, Self::DurableMibSeconds | Self::DurableRequests)
    }
}

// The hour a time falls in, as the time the hour starts.
pub fn hour_of(at: UnixMillis) -> UnixMillis {
    UnixMillis::from_ms(at.as_ms() - at.as_ms() % HOUR_MS)
}

// What has a price or a budget of its own: a meter, or the seconds of one kind
// of GPU, written `gpu_seconds.h100-80gb`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub struct Item {
    pub meter: Meter,

    pub gpu: Option<Kind>,
}

impl From<Meter> for Item {
    fn from(meter: Meter) -> Self {
        Self { meter, gpu: None }
    }
}

impl FromStr for Item {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let Some((meter, gpu)) = value.split_once('.') else {
            return Ok(Self::from(value.parse::<Meter>()?));
        };
        let meter: Meter = meter.parse()?;
        if meter != Meter::GpuSeconds {
            return Err(Error::invalid(format!(
                "only gpu_seconds are counted by GPU kind, not {meter}"
            )));
        }
        Ok(Self {
            meter,
            gpu: Some(gpu.parse()?),
        })
    }
}

impl TryFrom<String> for Item {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Item> for String {
    fn from(value: Item) -> Self {
        value.to_string()
    }
}

impl fmt::Display for Item {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.meter)?;
        match &self.gpu {
            Some(gpu) => write!(formatter, ".{gpu}"),
            None => Ok(()),
        }
    }
}

// When an attempt held its worker's resources, by the worker's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Span {
    pub from: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<UnixMillis>,
}

// What one owner used of one item in one hour. `owner` is `kind/id` and stays
// fixed; `name` is `kind/name` as the owner was last called.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Bucket {
    // The hour it is billed in.
    pub hour: UnixMillis,

    // The hour it was used in, which is earlier when the controller heard of it
    // only after that hour closed.
    pub used: UnixMillis,

    pub project: ProjectId,

    pub item: Item,

    pub owner: String,

    pub name: String,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub tags: Labels,

    pub milli: u64,

    // At the prices of the project the export is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<Money>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Grouping {
        #[default]
        Meter = "meter",
        // The function, service, job, pool, sandbox, volume, or other record
        // that used it.
        Owner = "owner",
        // Functions only.
        Function = "function",
        // GPU kinds only.
        Gpu = "gpu",
        // The values of the query's tag.
        Tag = "tag",
        Hour = "hour",
        // The project's children, with its own usage under its own name.
        Child = "child",
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Query {
    pub from: Option<UnixMillis>,

    pub to: Option<UnixMillis>,

    pub by: Grouping,

    // The key of the tag that `by=tag` groups by.
    pub tag: Option<String>,
}

// A meter's total over the queried hours, for one group when the query groups
// by something else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Total {
    pub project: ProjectId,

    pub meter: Meter,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hour: Option<UnixMillis>,

    pub milli: u64,

    // At the prices of the queried project; absent when the item has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<Money>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ExportQuery {
    // The last hour a previous export returned.
    pub after: Option<UnixMillis>,
}

// Closed hours after the cursor, oldest first. A closed hour never changes, so
// an exporter that stores `next` and passes it as `after` reads each bucket
// once.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Export {
    pub buckets: Vec<Bucket>,

    // Hours up to this one are closed.
    pub closed_before: UnixMillis,

    pub next: Option<UnixMillis>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Result;

    #[test]
    fn test_times_fall_in_the_hour_that_starts_before_them() {
        assert_eq!(hour_of(UnixMillis::from_ms(HOUR_MS)).as_ms(), HOUR_MS);
        assert_eq!(
            hour_of(UnixMillis::from_ms(2 * HOUR_MS - 1)).as_ms(),
            HOUR_MS
        );
        assert_eq!(hour_of(UnixMillis::from_ms(5)).as_ms(), 0);
    }

    #[test]
    fn test_meters_and_groupings_parse_their_names() -> Result<()> {
        assert_eq!("vcpu_seconds".parse::<Meter>()?, Meter::VcpuSeconds);
        assert!("cpu_seconds".parse::<Meter>().is_err());
        assert_eq!("owner".parse::<Grouping>()?, Grouping::Owner);
        assert!("project".parse::<Grouping>().is_err());
        Ok(())
    }
}
