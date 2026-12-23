use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ExitOutcome;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CheckResult {
    Success,

    FileMissing,

    ConnectionFailed,

    Timeout,

    InvalidResponse,

    HttpStatus { code: u16 },

    CommandFailed { outcome: ExitOutcome },

    CommandUnavailable,

    Stale,

    WorkerStopped,
}

impl fmt::Display for CheckResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Success => formatter.write_str("check succeeded"),
            Self::FileMissing => {
                formatter.write_str("check file is missing or is not a regular file")
            }
            Self::ConnectionFailed => formatter.write_str("check port could not be reached"),
            Self::Timeout => formatter.write_str("check timed out"),
            Self::InvalidResponse => {
                formatter.write_str("check endpoint returned an invalid HTTP response")
            }
            Self::HttpStatus { code } => write!(formatter, "check returned HTTP {code}"),
            Self::CommandFailed { outcome } => {
                write!(formatter, "check command ended with {outcome}")
            }
            Self::CommandUnavailable => formatter.write_str("check command could not be started"),
            Self::Stale => formatter.write_str("no recent check result is available"),
            Self::WorkerStopped => formatter.write_str("check monitor stopped"),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "CheckStatus"))]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub ready: bool,

    pub successes: u16,

    pub failures: u16,

    pub last_result: Option<CheckResult>,
}

impl Status {
    pub fn observe(&mut self, result: CheckResult, success_threshold: u16, failure_threshold: u16) {
        if result == CheckResult::Success {
            self.failures = 0;
            self.successes = self.successes.saturating_add(1).min(success_threshold);
            if self.successes >= success_threshold {
                self.ready = true;
            }
        } else {
            self.successes = 0;
            self.failures = self.failures.saturating_add(1).min(failure_threshold);
            if self.failures >= failure_threshold {
                self.ready = false;
            }
        }

        self.last_result = Some(result);
    }

    // Failed as many checks in a row as the threshold allows.
    pub fn failed(&self, failure_threshold: u16) -> bool {
        self.failures >= failure_threshold
    }

    pub fn file(present: bool) -> Self {
        let mut status = Self::default();
        status.observe(
            if present {
                CheckResult::Success
            } else {
                CheckResult::FileMissing
            },
            1,
            1,
        );
        status
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_readiness_requires_success_and_withdraws_only_at_the_failure_threshold() {
        let mut status = Status::default();
        status.observe(CheckResult::Success, 2, 3);
        assert!(!status.ready);
        status.observe(CheckResult::Success, 2, 3);
        assert!(status.ready);
        for _ in 0..2 {
            status.observe(CheckResult::Timeout, 2, 3);
            assert!(status.ready);
        }
        status.observe(CheckResult::Timeout, 2, 3);
        assert!(!status.ready);
        for _ in 0..100 {
            status.observe(CheckResult::Timeout, 2, 3);
        }
        assert_eq!(status.failures, 3);
        status.observe(CheckResult::Success, 2, 3);
        assert!(!status.ready);
        status.observe(CheckResult::Success, 2, 3);
        assert!(status.ready);
    }
}
