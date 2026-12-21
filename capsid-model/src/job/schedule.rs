use capsid_core::is_default;
use croner::{
    Cron,
    parser::{CronParser, Seconds},
};
use jiff::tz::{self, TimeZone};
use serde::{Deserialize, Serialize};

use crate::{error::Result, time::UnixMillis};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Concurrency {
    #[default]
    Skip,

    Queue,

    Replace,
}

impl Concurrency {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's `skip_serializing_if` passes the field by reference"
    )]
    pub(crate) fn is_skip(&self) -> bool {
        *self == Self::Skip
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    const MINUTE: u64 = 60_000;

    #[test]
    fn test_schedules_parse_seconds_and_time_zones_and_reject_bad_input() -> Result {
        Schedule::create("*/5 * * * *", None)?;
        Schedule::create("*/10 * * * * *", Some("Europe/Ljubljana"))?;
        assert!(Schedule::create("not a schedule", None).is_err());
        assert!(Schedule::create("* * * * *", Some("Mars/Olympus")).is_err());
        Ok(())
    }

    #[test]
    fn test_missed_slots_collapse_into_the_latest() -> Result {
        let schedule = Schedule::create("* * * * *", None)?;
        let base = UnixMillis::from_ms(1_800_000_000_000 - 1_800_000_000_000 % MINUTE);
        assert_eq!(schedule.due(base, base.after(30_000)), None);
        assert_eq!(
            schedule.due(base, base.after(5 * MINUTE + 1)),
            Some(base.after(5 * MINUTE))
        );
        assert_eq!(schedule.next_after(base.after(1)), Some(base.after(MINUTE)));
        assert_eq!(schedule.due(base, base), None);
        Ok(())
    }

    #[test]
    fn test_time_zones_move_daily_slots() -> Result {
        let utc = Schedule::create("0 9 * * *", None)?;
        let zoned = Schedule::create("0 9 * * *", Some("America/New_York"))?;
        let start = UnixMillis::from_ms(1_800_000_000_000);
        let difference = zoned
            .next_after(start)
            .ok_or("no slot")?
            .as_ms()
            .abs_diff(utc.next_after(start).ok_or("no slot")?.as_ms());
        assert!(difference % (60 * MINUTE) == 0 && difference != 0);
        Ok(())
    }
}
