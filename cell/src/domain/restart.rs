use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, ObservedState, RequestId},
    error::{Error, Result},
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    #[default]
    Never,

    OnFailure,

    UnlessStopped,
}

impl Policy {
    pub fn is_never(&self) -> bool {
        *self == Self::Never
    }

    pub fn validate(self, auto_remove: bool) -> Result<()> {
        if auto_remove && !self.is_never() {
            return Err(Error::invalid(
                "automatic restart cannot be combined with automatic removal",
            ));
        }
        Ok(())
    }
}

impl fmt::Display for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Never => "never",
            Self::OnFailure => "on_failure",
            Self::UnlessStopped => "unless_stopped",
        })
    }
}

impl FromStr for Policy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "never" => Ok(Self::Never),
            "on_failure" => Ok(Self::OnFailure),
            "unless_stopped" => Ok(Self::UnlessStopped),
            _ => Err(Error::invalid(
                "restart policy requires never, on_failure, or unless_stopped",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootTime {
    pub boot_id: String,

    pub millis: u64,
}

impl BootTime {
    pub fn after(&self, delay_ms: u64) -> Self {
        Self {
            boot_id: self.boot_id.clone(),
            millis: self.millis.saturating_add(delay_ms),
        }
    }

    pub fn reached_by(&self, now: &Self) -> bool {
        self.boot_id == now.boot_id && self.millis <= now.millis
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub attempt: AttemptId,

    pub previous: ObservedState,

    pub stop_request: RequestId,

    pub start_request: RequestId,

    pub delay_ms: u64,

    pub not_before: BootTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Waiting {
    History,

    Termination,

    Management,

    Capacity { reason: String },
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Phase {
    #[default]
    Disabled,

    Watching {
        running_since: Option<BootTime>,
    },

    Backoff {
        plan: Box<Plan>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        waiting: Option<Waiting>,
    },

    Suspended,

    Finished,

    Blocked {
        reason: String,
    },
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Control {
    pub restarts: u64,

    pub consecutive: u32,

    pub phase: Phase,
}

impl Control {
    pub fn new(policy: Policy) -> Self {
        Self {
            phase: if policy.is_never() {
                Phase::Disabled
            } else {
                Phase::Watching {
                    running_since: None,
                }
            },
            ..Self::default()
        }
    }

    pub fn is_disabled(&self) -> bool {
        self == &Self::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_boot_relative_deadlines_never_compare_different_host_boots() {
        let now = BootTime {
            boot_id: "one".into(),
            millis: 1000,
        };
        let due = now.after(1000);
        assert!(!due.reached_by(&now));
        assert!(due.reached_by(&now.after(1000)));
        assert!(!due.reached_by(&BootTime {
            boot_id: "two".into(),
            millis: 9999
        }));
    }
}
