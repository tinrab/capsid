use std::fmt::{Display, Formatter, Result};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CheckResult {
    Success,

    FileMissing,

    ConnectionFailed,

    Timeout,

    InvalidResponse,

    HttpStatus { code: u16 },

    Stale,

    WorkerStopped,
}

impl Display for CheckResult {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            Self::Success => f.write_str("readiness check succeeded"),
            Self::FileMissing => f.write_str("readiness file is missing or is not a regular file"),
            Self::ConnectionFailed => f.write_str("readiness endpoint could not be reached"),
            Self::Timeout => f.write_str("readiness check timed out"),
            Self::InvalidResponse => {
                f.write_str("readiness endpoint returned an invalid HTTP response")
            }
            Self::HttpStatus { code } => write!(f, "readiness check returned HTTP {code}"),
            Self::Stale => f.write_str("no recent readiness observation is available"),
            Self::WorkerStopped => f.write_str("readiness monitor stopped"),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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
