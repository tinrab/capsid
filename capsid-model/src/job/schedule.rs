use capsid_core::{is_default, named_enum};
use croner::{
    Cron,
    parser::{CronParser, Seconds},
};
use jiff::tz::{self, TimeZone};
use serde::{Deserialize, Serialize};

use crate::{error::Result, time::UnixMillis};

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Concurrency {
        #[default]
        Skip = "skip",
        Queue = "queue",
        Replace = "replace",
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "ScheduleState"))]
#[serde(deny_unknown_fields)]
pub struct State {
    pub last_slot: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_slot: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub pending: bool,

    #[serde(default)]
    pub started: u64,

    #[serde(default)]
    pub skipped: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Schedule {
    cron: Cron,

    zone: TimeZone,
}

impl Schedule {
    pub fn create(pattern: &str, timezone: Option<&str>) -> Result<Self> {
        let cron = CronParser::builder()
            .seconds(Seconds::Optional)
            .build()
            .parse(pattern)?;
        let zone = match timezone {
            Some(name) => tz::db().get(name)?,
            None => TimeZone::UTC,
        };
        Ok(Self { cron, zone })
    }

    pub fn next_after(&self, after: UnixMillis) -> Option<UnixMillis> {
        let start = after.to_jiff()?;
        let next = self
            .cron
            .find_next_occurrence(&start.to_zoned_datetime(self.zone.clone()), false)
            .ok()?;
        UnixMillis::from_jiff(next.timestamp())
    }

    // The latest slot after `last` that is not after `now`; missed slots
    // collapse into it, so an outage starts one run, not one per slot.
    pub fn due(&self, last: UnixMillis, now: UnixMillis) -> Option<UnixMillis> {
        let start = now.to_jiff()?;
        let previous = self
            .cron
            .find_previous_occurrence(&start.to_zoned_datetime(self.zone.clone()), true)
            .ok()?;
        let slot = UnixMillis::from_jiff(previous.timestamp())?;
        (slot > last).then_some(slot)
    }
}
