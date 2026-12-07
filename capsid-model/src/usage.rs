use std::str::FromStr;

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId,
    error::{Error, Result},
    time::UnixMillis,
};

pub const HOUR_MS: u64 = 60 * 60 * 1000;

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
    pub enum Meter {
        // Allocated vCPUs while an instance runs, with its children's budget.
        VcpuSeconds = "vcpu_seconds",
        MemoryMibSeconds = "memory_mib_seconds",
        GpuSeconds = "gpu_seconds",
        InstanceSeconds = "instance_seconds",
        // Volumes and instance writable disks, whether or not anything runs.
        DiskMibSeconds = "disk_mib_seconds",
        // Backups, checkpoints, and templates.
        SnapshotMibSeconds = "snapshot_mib_seconds",
        // Invocations of a project's scripts and the CPU time they used, as
        // the script hosts report them.
        ScriptInvocations = "script_invocations",
        ScriptCpuMs = "script_cpu_ms",
    }
}

impl Meter {
    pub fn is_script(self) -> bool {
        matches!(self, Self::ScriptInvocations | Self::ScriptCpuMs)
    }
}

impl FromStr for Meter {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value).ok_or_else(|| Error::invalid(format!("unknown meter: {value}")))
    }
}

// The hour a time falls in, as the time the hour starts.
pub fn hour_of(at: UnixMillis) -> UnixMillis {
    UnixMillis::from_ms(at.as_ms() - at.as_ms() % HOUR_MS)
}

// One resource's use of one meter in one hour. `resource` is `kind/id` and
// stays fixed; `name` is `kind/name` as the resource was last called.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bucket {
    pub hour: UnixMillis,

    pub project: ProjectId,

    pub meter: Meter,

    pub resource: String,

    pub name: String,

    pub milli: u64,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Grouping {
        #[default]
        Meter = "meter",
        Resource = "resource",
        Hour = "hour",
        // The project's children, with its own usage under its own name.
        Child = "child",
    }
}

impl FromStr for Grouping {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("usage is grouped by meter, resource, hour, or child"))
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Query {
    pub from: Option<UnixMillis>,

    pub to: Option<UnixMillis>,

    pub by: Grouping,
}

// A meter's total over the queried hours, for one resource or hour when the
// query groups by it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Total {
    pub project: ProjectId,

    pub meter: Meter,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hour: Option<UnixMillis>,

    pub milli: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExportQuery {
    // The last hour a previous export returned.
    pub after: Option<UnixMillis>,
}

// Closed hours after the cursor, oldest first. A closed hour never changes, so
// an exporter that stores `next` and passes it as `after` reads each bucket
// once.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
        assert_eq!("resource".parse::<Grouping>()?, Grouping::Resource);
        assert!("project".parse::<Grouping>().is_err());
        Ok(())
    }
}
