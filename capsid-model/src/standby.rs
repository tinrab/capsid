use capsid_core::{
    is_default, named_enum,
    units::{DAY_MS, MINUTE_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    CheckpointId, NodeId,
    error::{Error, Result},
    failure::GRACE_MS,
    time::{RetryPolicy, UnixMillis},
};

// How long a sandbox sleeps before it gets its standby. One that pauses for
// seconds between calls would otherwise have all of its memory copied each time.
pub const STANDBY_AFTER_MS: u64 = MINUTE_MS;

// How long an attempt that another worker may take over runs on after its
// worker last sent a heartbeat that the leader answered. Its supervisor pauses
// it then.
pub const LEASE_MS: u64 = 20_000;

// What can be late between the end of a lease and the take-over: clocks that
// run at different speeds, and a supervisor that gets no CPU.
const LEASE_MARGIN_MS: u64 = 10_000;

// No worker is found unavailable sooner than this after the last heartbeat
// that renewed a lease.
const _: () = assert!(LEASE_MS + LEASE_MARGIN_MS <= GRACE_MS);

pub const DEFAULT_EVERY_MS: u64 = 5 * MINUTE_MS;

pub const MIN_EVERY_MS: u64 = MINUTE_MS;

const MAX_EVERY_MS: u64 = DAY_MS;

// The longest wait after saves that failed.
const MAX_RETRY_MS: u64 = 60 * MINUTE_MS;

named_enum! {
    // When a second worker keeps a copy of a sandbox, from which it goes on if
    // its own worker is gone.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Standby {
        #[default]
        None = "none",
        Asleep = "asleep",
        // And while it runs, which saves it again and again.
        Always = "always",
    }
}

impl Standby {
    pub fn validate(self, every_ms: Option<u64>) -> Result<()> {
        let Some(every) = every_ms else {
            return Ok(());
        };
        if self != Self::Always {
            return Err(Error::invalid(
                "standby_every_ms is for a sandbox with standby = \"always\"",
            ));
        }
        validate_every(every)
    }
}

// How long after one save a sandbox gets the next.
pub fn every_ms(asked: Option<u64>, shortest: u64) -> u64 {
    asked.unwrap_or(DEFAULT_EVERY_MS).max(shortest)
}

pub fn validate_every(every_ms: u64) -> Result<()> {
    if (MIN_EVERY_MS..=MAX_EVERY_MS).contains(&every_ms) {
        Ok(())
    } else {
        Err(Error::invalid(format!(
            "a sandbox is saved every {} minute to {} day",
            MIN_EVERY_MS / MINUTE_MS,
            MAX_EVERY_MS / DAY_MS
        )))
    }
}

// The saves of a sandbox that has a standby while it runs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Saves {
    // The newest one that a second worker has all of, from which the sandbox
    // goes on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<Save>,

    // The one that is taken or copied now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<Save>,

    // Why the last try came to nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,

    // Tries that failed since the last save.
    #[serde(default, skip_serializing_if = "is_default")]
    pub failures: u32,

    // The sandbox ended without its doing, and goes on from `latest` once its
    // worker has stopped what was left of it.
    #[serde(default, skip_serializing_if = "is_default")]
    pub resuming: bool,

    // No save is taken sooner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due: Option<UnixMillis>,

    // The save that the sandbox went on from last. It isn't tried again, since
    // it may be what brings the sandbox down.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored: Option<CheckpointId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Save {
    pub checkpoint: CheckpointId,

    // The second worker.
    pub node: NodeId,

    pub taken_at: UnixMillis,
}

impl Saves {
    // Puts the next try off after one that failed.
    pub fn failed(&mut self, error: String, every_ms: u64, now: UnixMillis) {
        self.next = None;
        self.failures = self.failures.saturating_add(1);
        self.error = Some(error);
        let wait = RetryPolicy {
            initial_ms: every_ms,
            max_ms: MAX_RETRY_MS.max(every_ms),
        };
        self.due = Some(now.after(wait.delay_ms(self.failures)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_a_standby_that_is_always_there_takes_an_interval() {
        assert!(Standby::Asleep.validate(None).is_ok());
        assert!(Standby::Asleep.validate(Some(MINUTE_MS)).is_err());
        assert!(Standby::Always.validate(Some(MINUTE_MS)).is_ok());
        assert!(Standby::Always.validate(Some(MINUTE_MS - 1)).is_err());
        assert!(Standby::Always.validate(Some(DAY_MS + 1)).is_err());
        assert_eq!(every_ms(None, MINUTE_MS), DEFAULT_EVERY_MS);
        assert_eq!(every_ms(Some(MINUTE_MS), DAY_MS), DAY_MS);
    }

    #[test]
    fn test_saves_that_fail_wait_longer_each_time() {
        let mut saves = Saves::default();
        let now = UnixMillis::from_ms(0);
        let mut waits = Vec::new();
        for _ in 0..8 {
            saves.failed("no room".to_owned(), MINUTE_MS, now);
            waits.push(saves.due.map_or(0, UnixMillis::as_ms));
        }
        assert!(waits.is_sorted(), "{waits:?}");
        assert_eq!(waits.first(), Some(&MINUTE_MS));
        assert_eq!(waits.last(), Some(&MAX_RETRY_MS));
    }
}
